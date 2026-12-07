#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
COMPOSE_FILE="$PROJECT_DIR/airflow/docker-compose.yaml"
COMPOSE_OVERRIDE="$PROJECT_DIR/docs/airflow-compose.override.example.yml"
COMPOSE_PROJECT="airflow"
APP_URL="http://127.0.0.1:8501"
APP_HEALTH_URL="$APP_URL/_stcore/health"
RUNTIME_DIR="${XDG_RUNTIME_DIR:-${TMPDIR:-/tmp}}/dataforge-${UID}"
APP_PID_FILE="$RUNTIME_DIR/streamlit.pid"
START_LOG="$RUNTIME_DIR/compose-start.log"
MODE="${1:---services-only}"

case "$MODE" in
    --services-only|--dashboard-only|--status-json) ;;
    *) printf 'Usage: %s [--services-only|--dashboard-only|--status-json]\n' "$0" >&2; exit 2 ;;
esac

compose() {
    docker compose --project-name "$COMPOSE_PROJECT" --project-directory "$PROJECT_DIR/airflow" \
        -f "$COMPOSE_FILE" -f "$COMPOSE_OVERRIDE" "$@"
}

status_json() {
    local rows error=""
    if ! command -v docker >/dev/null 2>&1; then
        error="Docker was not found. Install Docker Engine and Compose."
        rows="[]"
    elif ! docker info >/dev/null 2>&1; then
        error="Docker is unavailable or this user cannot access the Docker socket."
        rows="[]"
    elif ! rows="$(compose ps --all --format json 2>&1)"; then
        error="$rows"
        rows="[]"
    fi
    DATAFORGE_ROWS="$rows" DATAFORGE_ERROR="$error" DATAFORGE_APP_HEALTH_URL="$APP_HEALTH_URL" \
        python3 - <<'PY'
import json
import os
from urllib.request import urlopen

expected = {
    "postgres", "airflow-webserver", "airflow-scheduler", "airflow-init",
    "kafka", "kafka-simulator", "kafka-consumer",
}
raw = os.environ.get("DATAFORGE_ROWS", "[]")
try:
    decoded = json.loads(raw)
    rows = decoded if isinstance(decoded, list) else [decoded]
except json.JSONDecodeError:
    rows = []
    for line in raw.splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            pass

by_service = {
    row.get("Service") or row.get("service"): row
    for row in rows
    if (row.get("Service") or row.get("service")) in expected
}
active_states = {"running", "restarting", "created", "paused"}
running = [row for row in by_service.values()
           if str(row.get("State", row.get("state", ""))).lower() in active_states]
if not rows:
    state = "Stopped"
elif not running:
    state = "Stopped"
elif len(by_service) != len(expected):
    state = "Starting"
else:
    ready = True
    for service in expected - {"airflow-init"}:
        row = by_service[service]
        if (str(row.get("State", row.get("state", ""))).lower() != "running"
                or str(row.get("Health", row.get("health", ""))).lower() != "healthy"):
            ready = False
    init = by_service["airflow-init"]
    init_state = str(init.get("State", init.get("state", ""))).lower()
    try:
        init_code = int(init.get("ExitCode", init.get("exitCode", 0)))
    except (TypeError, ValueError):
        init_code = -1
    state = "Running" if ready and init_state == "exited" and init_code == 0 else "Starting"

try:
    with urlopen(os.environ["DATAFORGE_APP_HEALTH_URL"], timeout=0.8):
        dashboard_running = True
except Exception:
    dashboard_running = False

print(json.dumps({
    "status": state,
    "error": os.environ.get("DATAFORGE_ERROR") or None,
    "dashboard_running": dashboard_running,
    "active_services": sorted(by_service),
    "containers": len(rows),
}, separators=(",", ":")))
PY
}

if [[ "$MODE" == "--status-json" ]]; then
    status_json
    exit 0
fi

umask 077
mkdir -p "$RUNTIME_DIR"

fail() { printf 'ERROR: %s\n' "$1" >&2; exit 1; }

require_compose() {
    command -v docker >/dev/null 2>&1 || fail "Docker was not found. Install Docker Engine and Compose."
    docker info >/dev/null 2>&1 || fail "Docker is unavailable or this user cannot access the Docker socket."
    [[ -f "$COMPOSE_FILE" ]] || fail "Compose configuration was not found at $COMPOSE_FILE."
    [[ -f "$COMPOSE_OVERRIDE" ]] || fail "The Compose environment override was not found at $COMPOSE_OVERRIDE."
}

start_services() {
    require_compose
    printf 'PROGRESS: Starting the DataForge Compose project…\n'
    set +e
    compose up -d 2>&1 | tee "$START_LOG"
    local compose_rc="${PIPESTATUS[0]}"
    set -e
    if [[ "$compose_rc" -ne 0 ]]; then
        printf 'ERROR: Compose startup failed. See %s.\n' "$START_LOG" >&2
        return "$compose_rc"
    fi

    printf 'PROGRESS: Waiting for all required health checks…\n'
    local deadline=$((SECONDS + 360)) state payload
    while (( SECONDS < deadline )); do
        payload="$(status_json)"
        state="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("status", "Stopped"))' <<<"$payload")"
        if [[ "$state" == "Running" ]]; then
            printf 'PROGRESS: All required Compose services are healthy.\n'
            return 0
        fi
        sleep 3
    done
    printf 'ERROR: Services did not become healthy within 360 seconds. See %s.\n' "$START_LOG" >&2
    return 1
}

start_dashboard() {
    require_compose
    local state
    state="$(status_json | python3 -c 'import json,sys; print(json.load(sys.stdin).get("status", "Stopped"))')"
    [[ "$state" == "Running" ]] || fail "Compose services are not healthy yet. Start Services first."
    [[ -x "$PROJECT_DIR/.venv/bin/streamlit" ]] || fail "The project virtual environment is missing Streamlit. Run uv sync from the project directory."
    command -v curl >/dev/null 2>&1 || fail "curl is required to check dashboard readiness."

    if curl --silent --fail --max-time 2 "$APP_HEALTH_URL" >/dev/null 2>&1; then
        printf 'PROGRESS: The Streamlit dashboard is already ready.\n'
        return 0
    fi
    if (echo >/dev/tcp/127.0.0.1/8501) >/dev/null 2>&1; then
        fail "Port 8501 is occupied by an application that is not the DataForge dashboard."
    fi

    printf 'PROGRESS: Starting the local Streamlit dashboard…\n'
    if command -v setsid >/dev/null 2>&1; then
        setsid -f /bin/bash -c 'pid_file="$1"; shift; printf "%s\n" "$$" > "$pid_file"; exec "$@"' \
            dataforge-streamlit "$APP_PID_FILE" "$PROJECT_DIR/.venv/bin/streamlit" run "$PROJECT_DIR/streamlit_app/app.py" \
            --server.address 127.0.0.1 --server.port 8501 --server.headless true \
            >"$RUNTIME_DIR/streamlit.log" 2>&1 < /dev/null 9>&- &
    else
        nohup "$PROJECT_DIR/.venv/bin/streamlit" run "$PROJECT_DIR/streamlit_app/app.py" \
            --server.address 127.0.0.1 --server.port 8501 --server.headless true \
            >"$RUNTIME_DIR/streamlit.log" 2>&1 < /dev/null 9>&- &
        printf '%s\n' "$!" > "$APP_PID_FILE"
    fi
    for _ in $(seq 1 90); do
        if curl --silent --fail --max-time 2 "$APP_HEALTH_URL" >/dev/null 2>&1; then
            printf 'PROGRESS: Streamlit is ready for the embedded view.\n'
            return 0
        fi
        sleep 1
    done
    local detail
    detail="$(tail -n 16 "$RUNTIME_DIR/streamlit.log" 2>/dev/null || true)"
    printf 'ERROR: Streamlit did not become ready. %s\n%s\n' "$RUNTIME_DIR/streamlit.log" "$detail" >&2
    return 1
}

case "$MODE" in
    --services-only) start_services ;;
    --dashboard-only) start_dashboard ;;
esac
