#!/usr/bin/env bash
set -e

export MYSQL_DSN='root:password@tcp(127.0.0.1:3306)/scheduler?parseTime=true&charset=utf8mb4&loc=Local'
export MYSQL_MAX_OPEN_CONNS=100
export MYSQL_MAX_IDLE_CONNS=20
export MYSQL_CONN_MAX_LIFETIME=30m

export TEMPORAL_ADDRESS=76.13.218.196:7233
export TEMPORAL_NAMESPACE=comfy-temporal-scheduler
export SCHEDULER_TASK_QUEUE=comfy.scheduler

export DISPATCHER_BATCH_SIZE=2
export DISPATCHER_INTERVAL=1s

export REDIS_ADDR=127.0.0.1:6379
export REDIS_DB=0
export REDIS_PREFIX=cts

cd /data/apps/comfy-temporal-scheduler
exec /data/apps/comfy-temporal-scheduler/bin/scheduler-dispatcher