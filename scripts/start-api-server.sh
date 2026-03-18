#!/usr/bin/env bash
set -e

export API_ADDR="${API_ADDR:-:8080}"
export API_READ_TIMEOUT="${API_READ_TIMEOUT:-10s}"
export API_WRITE_TIMEOUT="${API_WRITE_TIMEOUT:-30s}"
export API_IDLE_TIMEOUT="${API_IDLE_TIMEOUT:-60s}"
export API_SHUTDOWN_TIMEOUT="${API_SHUTDOWN_TIMEOUT:-10s}"
export API_MAX_BODY_MB="${API_MAX_BODY_MB:-20}"

export MYSQL_DSN="${MYSQL_DSN:-root:123456@tcp(127.0.0.1:3306)/scheduler?parseTime=true&charset=utf8mb4&loc=Local}"
export MYSQL_MAX_OPEN_CONNS="${MYSQL_MAX_OPEN_CONNS:-100}"
export MYSQL_MAX_IDLE_CONNS="${MYSQL_MAX_IDLE_CONNS:-20}"
export MYSQL_CONN_MAX_LIFETIME="${MYSQL_CONN_MAX_LIFETIME:-30m}"

export REDIS_ADDR="${REDIS_ADDR:-127.0.0.1:6379}"
export REDIS_PASSWORD="${REDIS_PASSWORD:-}"
export REDIS_DB="${REDIS_DB:-0}"
export REDIS_PREFIX="${REDIS_PREFIX:-cts}"

cd /data/apps/comfy-temporal-scheduler
exec /data/apps/comfy-temporal-scheduler/bin/scheduler-api