"""A fake Datadog API. Every call is local and deterministic per case.

Failure injection (read at call time, so set these on the *worker*):

    DATADOG_MODE=ok         (default) every call succeeds
    DATADOG_MODE=flaky      the first DATADOG_FAIL_TIMES attempts of the
                            enrichment step get HTTP 503, then it succeeds
    DATADOG_MODE=down       every call gets HTTP 403 (bad API key), a
                            permanent error that is not worth retrying
    DATADOG_FAIL_TIMES=2    used by "flaky"
"""

from __future__ import annotations

import asyncio
import os
import random
from datetime import datetime, timedelta
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

# ---------------------------------------------------------------------------
# Scenario catalog: three realistic incidents with different root causes.
# ---------------------------------------------------------------------------

INCIDENTS: dict[str, dict[str, Any]] = {
    "checkout": {
        "title": "checkout-api: 5xx error rate above 5%",
        "service": "checkout-api",
        "severity": "SEV-2",
        "error_rate": (0.2, 14.0),  # baseline %, peak %
        "p99_ms": (180, 2400),
        "deploy_offset_min": -12,  # deploy 12 min before the case opened
        "deploy_version": "v2.31.0",
        "db_pool_pct": (35, 41),
        "upstream_status": "ok",
        "logs": [
            "ERROR PromoCodeValidator.validate NullPointerException: promo.rules is null",
            "ERROR POST /v1/checkout 500 in 2381ms trace_id=7f3a...",
            "WARN  feature flag 'promo-engine-v2' evaluated true for 100% of traffic",
        ],
    },
    "payments": {
        "title": "payments-svc: p99 latency above 2s",
        "service": "payments-svc",
        "severity": "SEV-2",
        "error_rate": (0.1, 3.5),
        "p99_ms": (220, 4100),
        "deploy_offset_min": None,  # no recent deploy
        "deploy_version": None,
        "db_pool_pct": (55, 100),
        "upstream_status": "ok",
        "logs": [
            "ERROR HikariPool-1 - Connection is not available, request timed out after 3000ms",
            "WARN  payments-batch-reconcile job started (scheduled 14:00 UTC), 48 workers",
            "ERROR POST /v1/charge 503 in 4012ms trace_id=c1d0...",
        ],
    },
    "auth": {
        "title": "auth-gateway: login failure rate spiking",
        "service": "auth-gateway",
        "severity": "SEV-1",
        "error_rate": (0.5, 38.0),
        "p99_ms": (90, 8000),
        "deploy_offset_min": -240,  # a deploy, but four hours earlier
        "deploy_version": "v5.2.4",
        "db_pool_pct": (20, 22),
        "upstream_status": "degraded",
        "logs": [
            "ERROR OIDC token exchange failed: upstream idp.example-sso.com returned 503",
            "ERROR circuit breaker 'idp-client' OPEN after 50 consecutive failures",
            "WARN  retrying token exchange (attempt 3/3) backoff=800ms",
        ],
    },
}


def _attempt() -> int:
    return activity.info().attempt if activity.in_activity() else 1


def _maybe_fail(endpoint: str) -> None:
    mode = os.environ.get("DATADOG_MODE", "ok")
    if mode == "down":
        # Permanent: retrying a bad API key just burns time. non_retryable=True
        # tells Temporal to stop immediately, whatever the retry policy says.
        raise ApplicationError(
            f"Datadog {endpoint} -> 403 Forbidden (invalid API key)",
            type="DatadogAuthError",
            non_retryable=True,
        )
    if mode == "flaky" and _attempt() <= int(os.environ.get("DATADOG_FAIL_TIMES", "2")):
        # Transient: a normal exception (or retryable ApplicationError) is
        # retried by Temporal according to the node's RetryPolicy.
        raise ApplicationError(
            f"Datadog {endpoint} -> 503 Service Unavailable", type="DatadogUnavailable"
        )


async def _call(endpoint: str, log) -> None:
    log(f"GET {endpoint}")
    await asyncio.sleep(0.3)  # pretend network latency
    try:
        _maybe_fail(endpoint)
    except ApplicationError as e:
        retry = "NOT retryable, giving up" if e.non_retryable else "Temporal will retry"
        log(f"  -> {e.message} ({retry})")
        raise


def _series(
    rng: random.Random, opened: datetime, baseline: float, peak: float
) -> list[dict[str, Any]]:
    """30 one-minute points: 20 quiet, then the incident ramps in."""
    points = []
    for i in range(30):
        ts = opened - timedelta(minutes=29 - i)
        if i < 20:
            v = baseline * rng.uniform(0.85, 1.15)
        else:
            v = baseline + (peak - baseline) * min(1.0, (i - 19) / 4) * rng.uniform(0.9, 1.05)
        points.append({"ts": ts.isoformat(), "value": round(v, 2)})
    return points


def _incident(work_item: dict[str, Any]) -> tuple[dict[str, Any], random.Random, datetime]:
    spec = INCIDENTS[work_item["incident"]]
    rng = random.Random(work_item["case_id"])  # same case -> same data
    opened = datetime.fromisoformat(work_item["opened_at"])
    return spec, rng, opened


# ---------------------------------------------------------------------------
# "API" calls used by the agents' investigation steps.
# ---------------------------------------------------------------------------


async def core_signals(work_item: dict[str, Any], log) -> dict[str, Any]:
    """What the compliance agent's enrichment step pulls from Datadog."""
    spec, rng, opened = _incident(work_item)
    svc = spec["service"]

    await _call(f"/api/v2/cases/{work_item['case_id']}", log)
    await _call(f"/api/v1/query?q=sum:trace.http.errors{{service:{svc}}}", log)
    await _call(f"/api/v1/query?q=p99:trace.http.duration{{service:{svc}}}", log)
    await _call(f"/api/v2/logs/events/search?query=service:{svc} status:error", log)
    await _call(f"/api/v1/events?tags=service:{svc},source:deploy", log)

    deploys = []
    if spec["deploy_offset_min"] is not None:
        deploys.append(
            {
                "service": svc,
                "version": spec["deploy_version"],
                "at": (opened + timedelta(minutes=spec["deploy_offset_min"])).isoformat(),
            }
        )
    return {
        "metrics": {
            "error_rate_pct": _series(rng, opened, *spec["error_rate"]),
            "p99_latency_ms": _series(rng, opened, *spec["p99_ms"]),
        },
        "logs": spec["logs"],
        "deploys": deploys,
    }


async def change_events(work_item: dict[str, Any], log) -> dict[str, Any]:
    """What the change-correlation agent looks at: deploys, flags, config."""
    spec, rng, opened = _incident(work_item)
    svc = spec["service"]
    await _call(f"/api/v1/events?tags=service:{svc},source:deploy&window=6h", log)
    await _call(f"/api/v2/feature-flags/changes?service:{svc}&window=6h", log)
    await _call(f"/api/v1/events?tags=service:{svc},source:config&window=6h", log)

    changes = []
    if spec["deploy_offset_min"] is not None:
        changes.append(
            {
                "kind": "deploy",
                "detail": f"{svc} {spec['deploy_version']}",
                "at": (opened + timedelta(minutes=spec["deploy_offset_min"])).isoformat(),
            }
        )
    if work_item["incident"] == "checkout":
        changes.append(
            {
                "kind": "feature_flag",
                "detail": "promo-engine-v2 rolled 10% -> 100%",
                "at": (opened - timedelta(minutes=9)).isoformat(),
            }
        )
    return {"changes": changes, "metrics": {}}


async def saturation(work_item: dict[str, Any], log) -> dict[str, Any]:
    """What the capacity agent looks at: pools, CPU, upstream health."""
    spec, rng, opened = _incident(work_item)
    svc = spec["service"]
    await _call(f"/api/v1/query?q=avg:db.pool.utilization{{service:{svc}}}", log)
    await _call(f"/api/v1/query?q=avg:container.cpu.usage{{service:{svc}}}", log)
    await _call(f"/api/v1/synthetics/tests?tag=upstream-of:{svc}", log)
    return {
        "metrics": {
            "db_pool_utilization_pct": _series(rng, opened, *spec["db_pool_pct"]),
            "cpu_pct": _series(rng, opened, 40, 48),
        },
        "upstream_status": spec["upstream_status"],
    }
