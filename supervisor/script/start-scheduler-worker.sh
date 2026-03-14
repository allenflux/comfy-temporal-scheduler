#!/usr/bin/env bash
set -e

export TEMPORAL_ADDRESS=76.13.218.196:7233
export TEMPORAL_NAMESPACE=comfy-temporal-scheduler
export SCHEDULER_TASK_QUEUE=comfy.scheduler

export MYSQL_DSN='root:password@tcp(127.0.0.1:3306)/scheduler?parseTime=true&charset=utf8mb4&loc=Local'
export MYSQL_MAX_OPEN_CONNS=100
export MYSQL_MAX_IDLE_CONNS=20
export MYSQL_CONN_MAX_LIFETIME=30m

export REDIS_ADDR=127.0.0.1:6379
export REDIS_DB=0
export REDIS_PREFIX=cts

export INTERNAL_S3_ENDPOINT=http://116.50.46.150:9000/
export INTERNAL_S3_ACCESS_KEY=rustfsadmin
export INTERNAL_S3_SECRET_KEY=rustfsadmin
export INTERNAL_S3_BUCKET=scheduler
export INTERNAL_S3_PUBLIC_BASE_URL=
export INTERNAL_S3_HEARTBEAT_EVERY=5s

cd /data/apps/comfy-temporal-scheduler
exec /data/apps/comfy-temporal-scheduler/bin/scheduler-worker