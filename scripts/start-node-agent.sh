#!/usr/bin/env bash
set -e

export TEMPORAL_ADDRESS="${TEMPORAL_ADDRESS:-127.0.0.1:7233}"
export TEMPORAL_NAMESPACE="${TEMPORAL_NAMESPACE:-default}"

export REDIS_ADDR="${REDIS_ADDR:-127.0.0.1:6379}"
export REDIS_PASSWORD="${REDIS_PASSWORD:-}"
export REDIS_DB="${REDIS_DB:-0}"
export REDIS_PREFIX="${REDIS_PREFIX:-cts}"

export NODE_ID="${NODE_ID:-node-1}"
export NODE_TASK_QUEUE="${NODE_TASK_QUEUE:-comfy.node.${NODE_ID}}"
export COMFY_BASE_URL="${COMFY_BASE_URL:-http://127.0.0.1:8188}"

export NODE_MODELS="${NODE_MODELS:-wan2.2_t2v_high,flux_pulid}"
export NODE_CUSTOM_NODES="${NODE_CUSTOM_NODES:-ComfyUI-Manager,ComfyUI_IPAdapter_plus}"
export NODE_GPU_TYPE="${NODE_GPU_TYPE:-H200}"
export NODE_MAX_CONCURRENCY="${NODE_MAX_CONCURRENCY:-1}"
export NODE_TOTAL_VRAM_MB="${NODE_TOTAL_VRAM_MB:-141312}"
export NODE_VRAM_SAFETY_RATIO="${NODE_VRAM_SAFETY_RATIO:-1.30}"
export NODE_HEARTBEAT_EVERY="${NODE_HEARTBEAT_EVERY:-5s}"
export COMFY_POLL_INTERVAL="${COMFY_POLL_INTERVAL:-3s}"
export COMFY_HISTORY_TIMEOUT="${COMFY_HISTORY_TIMEOUT:-2h}"



cd /data/apps/comfy-temporal-scheduler
exec /data/apps/comfy-temporal-scheduler/bin/node-agent