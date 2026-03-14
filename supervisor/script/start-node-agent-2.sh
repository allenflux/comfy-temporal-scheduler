#!/usr/bin/env bash
set -e

export TEMPORAL_ADDRESS=76.13.218.196:7233
export TEMPORAL_NAMESPACE=comfy-temporal-scheduler

export REDIS_ADDR=127.0.0.1:6379
export REDIS_DB=0
export REDIS_PREFIX=cts

export NODE_ID=node-2
export NODE_TASK_QUEUE=comfy.node.node-2
export COMFY_BASE_URL=http://10.200.0.11:8288

export NODE_MODELS=all
export NODE_CUSTOM_NODES=all
export NODE_GPU_TYPE=H200
export NODE_MAX_CONCURRENCY=1
export NODE_TOTAL_VRAM_MB=141312
export NODE_VRAM_SAFETY_RATIO=1.30
export NODE_HEARTBEAT_EVERY=1s
export COMFY_POLL_INTERVAL=3s
export COMFY_HISTORY_TIMEOUT=2h

cd /data/apps/comfy-temporal-scheduler
exec /data/apps/comfy-temporal-scheduler/bin/node-agent