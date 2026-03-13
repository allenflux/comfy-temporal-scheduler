#!/usr/bin/env bash
set -e

export API_ADDR=:8080
export API_READ_TIMEOUT=10s
export API_WRITE_TIMEOUT=30s
export API_IDLE_TIMEOUT=60s
export API_SHUTDOWN_TIMEOUT=10s
export API_MAX_BODY_MB=20
export API_DISPATCHER_BATCH_SIZE=100
export API_DISPATCHER_INTERVAL=1s

export MYSQL_DSN='root:password@tcp(127.0.0.1:3306)/scheduler?parseTime=true&charset=utf8mb4&loc=Local'
export MYSQL_MAX_OPEN_CONNS=100
export MYSQL_MAX_IDLE_CONNS=20
export MYSQL_CONN_MAX_LIFETIME=30m

export TEMPORAL_ADDRESS=127.0.0.1:7233
export TEMPORAL_NAMESPACE=default
export SCHEDULER_TASK_QUEUE=comfy.scheduler

export REDIS_ADDR=127.0.0.1:6379
export REDIS_DB=0
export REDIS_PREFIX=cts

cd /data/apps/comfy-temporal-scheduler
exec /data/apps/comfy-temporal-scheduler/bin/scheduler-api