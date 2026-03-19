#!/usr/bin/env bash
set -e

export TEMPORAL_ADDRESS="${TEMPORAL_ADDRESS:-127.0.0.1:7233}"
export TEMPORAL_NAMESPACE="${TEMPORAL_NAMESPACE:-default}"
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

export DISPATCHER_BATCH_SIZE="${DISPATCHER_BATCH_SIZE:-100}"
export DISPATCHER_INTERVAL="${DISPATCHER_INTERVAL:-1s}"

cd /data/apps/comfy-temporal-scheduler
exec /data/apps/comfy-temporal-scheduler/bin/scheduler-dispatcher