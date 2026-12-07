#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
COMPOSE_FILE="$PROJECT_DIR/airflow/docker-compose.yaml"
COMPOSE_OVERRIDE="$PROJECT_DIR/docs/airflow-compose.override.example.yml"
COMPOSE_PROJECT="airflow"
RUNTIME_DIR="${XDG_RUNTIME_DIR:-${TMPDIR:-/tmp}}/dataforge-${UID}"
APP_PID_FILE="$RUNTIME_DIR/streamlit.pid"
LOG_FILE="$RUNTIME_DIR/compose-stop.log"

compose() {
    docker compose --project-name "$COMPOSE_PROJECT" --project-directory "$PROJECT_DIR/airflow" \
        -f "$COMPOSE_FILE" -f "$COMPOSE_OVERRIDE" "$@"
}

mkdir -p "$RUNTIME_DIR"

if [[ -f "$APP_PID_FILE" ]]; then
    read -r app_pid < "$APP_PID_FILE" || app_pid=""
    if [[ "$app_pid" =~ ^[0-9]+$ ]] && kill -0 "$app_pid" 2>/dev/null &&
       [[ "$(ps -p "$app_pid" -o args= 2>/dev/null || true)" == *"streamlit_app/app.py"* ]]; then
        printf 'PROGRESS: Stopping the local Streamlit dashboard…\n'
        kill "$app_pid" 2>/dev/null || true
        for _ in $(seq 1 20); do
            kill -0 "$app_pid" 2>/dev/null || break
            sleep 0.25
        done
    fi
    rm -f "$APP_PID_FILE"
fi

command -v docker >/dev/null 2>&1 || { printf 'ERROR: Docker was not found. Compose services remain unchanged.\n' >&2; exit 1; }
docker info >/dev/null 2>&1 || { printf 'ERROR: Docker is unavailable. Compose services remain unchanged.\n' >&2; exit 1; }
[[ -f "$COMPOSE_FILE" && -f "$COMPOSE_OVERRIDE" ]] || { printf 'ERROR: The DataForge Compose configuration is missing.\n' >&2; exit 1; }

printf 'PROGRESS: Stopping the DataForge Compose project and removing its containers/network…\n'
set +e
compose down 2>&1 | tee "$LOG_FILE"
compose_rc="${PIPESTATUS[0]}"
set -e
if [[ "$compose_rc" -ne 0 ]]; then
    printf 'ERROR: Compose shutdown failed. See %s.\n' "$LOG_FILE" >&2
    exit "$compose_rc"
fi

remaining="$(compose ps --all --format json 2>&1)" || {
    printf 'ERROR: Could not verify Compose shutdown: %s\n' "$remaining" >&2
    exit 1
}
if [[ -n "${remaining//[[:space:]]/}" && "$remaining" != "[]" ]]; then
    printf 'ERROR: Compose shutdown completed but containers remain: %s\n' "$remaining" >&2
    exit 1
fi
remaining_networks="$(docker network ls --filter "label=com.docker.compose.project=$COMPOSE_PROJECT" --format '{{.Name}}')"
if [[ -n "$remaining_networks" ]]; then
    printf 'ERROR: Compose shutdown completed but project networks remain: %s\n' "$remaining_networks" >&2
    exit 1
fi

printf 'PROGRESS: DataForge containers and network are stopped. Compose volumes and PostgreSQL data were preserved.\n'
