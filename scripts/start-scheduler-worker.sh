#!/usr/bin/env bash
set -e

export TEMPORAL_ADDRESS="${TEMPORAL_ADDRESS:-76.13.218.196:7233}"
export TEMPORAL_NAMESPACE="${TEMPORAL_NAMESPACE:-comfy-temporal-scheduler}"
export SCHEDULER_TASK_QUEUE="${SCHEDULER_TASK_QUEUE:-comfy.scheduler}"

export DSN="${DSN:-root:123456@tcp(127.0.0.1:3306)/scheduler?parseTime=true&charset=utf8mb4&loc=Local}"
export MAX_OPEN_CONNS="${MAX_OPEN_CONNS:-100}"
export MAX_IDLE_CONNS="${MAX_IDLE_CONNS:-20}"
export CONN_MAX_LIFETIME="${CONN_MAX_LIFETIME:-30m}"
export DB_DRIVER="${DB_DRIVER:-mysql}"

export REDIS_ADDR="${REDIS_ADDR:-127.0.0.1:6379}"
export REDIS_PASSWORD="${REDIS_PASSWORD:-}"
export REDIS_DB="${REDIS_DB:-0}"
export REDIS_PREFIX="${REDIS_PREFIX:-cts}"

export INTERNAL_S3_ENDPOINT="${INTERNAL_S3_ENDPOINT:-http://116.50.46.150:9000/}"
export INTERNAL_S3_ACCESS_KEY="${INTERNAL_S3_ACCESS_KEY:-rustfsadmin}"
export INTERNAL_S3_SECRET_KEY="${INTERNAL_S3_SECRET_KEY:-rustfsadmin}"
export INTERNAL_S3_BUCKET="${INTERNAL_S3_BUCKET:-scheduler}"
export INTERNAL_S3_PUBLIC_BASE_URL="${INTERNAL_S3_PUBLIC_BASE_URL:-}"
export INTERNAL_S3_HEARTBEAT_EVERY="${INTERNAL_S3_HEARTBEAT_EVERY:-5s}"

cd /data/apps/comfy-temporal-scheduler
exec /data/apps/comfy-temporal-scheduler/bin/scheduler-worker