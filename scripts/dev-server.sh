#!/usr/bin/env bash
# Run the Temporal dev server in the background. Used by the Makefile.
#
#   scripts/dev-server.sh start|stop|status|wipe
#
# State (PID, log, SQLite history) lives in .temporal/ at the repo root.
set -uo pipefail

cd "$(dirname "$0")/.."
state=.temporal
pidfile=$state/server.pid
logfile=$state/server.log
sqlfile=$state/acme-triage.sql

running() { [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; }

start() {
    mkdir -p "$state"
    if running; then
        echo "Temporal dev server already running (pid $(cat "$pidfile")). UI: http://localhost:8233"
        return 0
    fi
    if lsof -nP -iTCP:7233 -sTCP:LISTEN >/dev/null 2>&1; then
        echo "Port 7233 is in use by a server this script didn't start:"
        lsof -nP -iTCP:7233 -sTCP:LISTEN
        return 1
    fi
    nohup temporal server start-dev --db-filename "$sqlfile" >"$logfile" 2>&1 &
    echo $! >"$pidfile"
    for _ in $(seq 1 30); do
        if temporal operator cluster health >/dev/null 2>&1; then
            echo "Temporal dev server up (pid $(cat "$pidfile")). UI: http://localhost:8233  Log: $logfile"
            return 0
        fi
        sleep 1
    done
    echo "Server not healthy after 30s. See $logfile"
    return 1
}

stop() {
    if ! running; then
        echo "Temporal dev server not running"
        rm -f "$pidfile"
        return 0
    fi
    local pid
    pid=$(cat "$pidfile")
    kill "$pid"
    for _ in $(seq 1 20); do
        if ! kill -0 "$pid" 2>/dev/null; then
            rm -f "$pidfile"
            echo "Temporal dev server stopped"
            return 0
        fi
        sleep 0.5
    done
    echo "Server didn't exit after 10s; sending SIGKILL"
    kill -9 "$pid" 2>/dev/null
    rm -f "$pidfile"
}

status() {
    if running; then
        echo "running (pid $(cat "$pidfile"))"
        temporal operator cluster health
    else
        echo "not running"
    fi
}

# Delete workflow history. Only safe while the server is stopped.
wipe() {
    if running; then
        echo "Stop the server before wiping its history"
        return 1
    fi
    rm -f "$sqlfile" "$sqlfile"-*
    echo "Workflow history deleted"
}

case "${1:-}" in
    start | stop | status | wipe) "$1" ;;
    *)
        echo "usage: $0 start|stop|status|wipe" >&2
        exit 2
        ;;
esac
