# comfy-temporal-scheduler

A production-oriented Go skeleton for dispatching heterogeneous ComfyUI jobs with Temporal.

## What this solves

- routes each job only to nodes that advertise the required models and custom nodes
- avoids naive round-robin that causes OOM on mixed workloads
- keeps ComfyUI on the official image: the `node-agent` is deployed separately
- retries on a different node for OOM, timeout, and node-down failures
- uses Temporal to keep workflow state, retries, and result persistence reliable

## Components

- `cmd/scheduler-worker`: Temporal worker that validates jobs, estimates resources, picks a node, and handles retries
- `cmd/node-agent`: Temporal worker deployed beside each ComfyUI instance; it polls a node-specific task queue and calls the local ComfyUI HTTP/WebSocket API
- `cmd/mq-bridge`: simple bridge that reads one task JSON per line from stdin and starts a Temporal workflow for each line
- `internal/registry`: Redis-backed node registry and result store
- `internal/comfy`: ComfyUI client using `/prompt`, WebSocket `/ws`, and `/history/{prompt_id}`

## Architecture

```text
existing API / MQ
      |
      v
   mq-bridge --------------------------> Temporal Workflow (scheduler queue)
                                              |
                                              | PickNodeActivity
                                              v
                              task queue: comfy.node.<node-id>
                                              |
                                              v
                                      node-agent (same host as ComfyUI)
                                              |
                                              v
                                   official ComfyUI container/image
```

## Quick start

### 1) Start Temporal and Redis

You need a reachable Temporal service and Redis.

Local Temporal dev server example:

```bash
temporal server start-dev
```

Local Redis example:

```bash
docker run --rm -p 6379:6379 redis:7
```

### 2) Build

```bash
go build ./...
```

### 3) Start the scheduler worker

```bash
export TEMPORAL_ADDRESS=127.0.0.1:7233
export REDIS_ADDR=127.0.0.1:6379
export SCHEDULER_TASK_QUEUE=comfy.scheduler

go run ./cmd/scheduler-worker
```

### 4) Start one node-agent per ComfyUI instance

```bash
export TEMPORAL_ADDRESS=127.0.0.1:7233
export REDIS_ADDR=127.0.0.1:6379
export NODE_ID=node-a
export NODE_TASK_QUEUE=comfy.node.node-a
export COMFY_BASE_URL=http://127.0.0.1:8188
export NODE_MODELS=flux,sdxl,wan2.2
export NODE_CUSTOM_NODES=impact-pack,videohelpersuite
export NODE_GPU_TYPE=h200
export NODE_MAX_CONCURRENCY=1
export NODE_TOTAL_VRAM_MB=81920
export NODE_VRAM_SAFETY_RATIO=1.30

go run ./cmd/node-agent
```

Run a second agent on another machine or shell with a different `NODE_ID`, queue, model list, and memory.

### 5) Submit a task through the bridge

```bash
cat examples/task.jsonl | go run ./cmd/mq-bridge
```

## Input task format

One JSON object per line.

```json
{
  "task_id": "demo-001",
  "workflow_type": "txt2img_flux",
  "workflow_json": {
    "3": {"inputs": {"seed": 123, "steps": 20}, "class_type": "KSampler"}
  },
  "required_models": ["flux"],
  "required_nodes": ["impact-pack"],
  "estimated_vram_mb": 12000,
  "estimated_seconds": 300,
  "max_node_attempts": 3
}
```

## OOM-avoidance strategy in this codebase

This project reduces OOM risk, but it cannot make an absolute guarantee. You still need sane estimates and node capacity settings.

The implemented safeguards are:

1. **capability filter first**: a job is sent only to nodes that advertise the required models and custom nodes
2. **VRAM safety margin**: free VRAM must be at least `estimated_vram_mb * NODE_VRAM_SAFETY_RATIO`
3. **node-specific task queues**: a chosen node gets the task on its own queue instead of every node competing on one shared queue
4. **single-node retry disabled**: the node activity uses `MaximumAttempts: 1`; retries happen at workflow level on another node
5. **failure cooling**: OOM and node failures mark the node with a cooldown in Redis so it is avoided for a while
6. **heartbeat + timeout**: long-running tasks emit Temporal heartbeats and are bounded by schedule/start-to-close timeouts

## Integration notes

- Keep the official ComfyUI image unchanged.
- Deploy `node-agent` separately, ideally on the same host or pod as the ComfyUI instance.
- If `nvidia-smi` is unavailable in the `node-agent` container, it falls back to `NODE_TOTAL_VRAM_MB`; for production, mount `nvidia-smi` access or replace the metrics collector with DCGM/NVML.
- Replace `CallbackActivity` with your real HTTP callback or MQ publish.
- Replace the simple estimator in `EstimateResourcesActivity` with your historical workload table.

## Files worth editing first

- `internal/activities/scheduler.go`
- `internal/selector/selector.go`
- `internal/comfy/client.go`
- `internal/workflows/dispatch.go`

## Recommended deployment pattern

- one ComfyUI instance + one node-agent per GPU node or pod
- one shared scheduler worker deployment
- one shared Redis for node registry and result snapshots
- existing MQ stays as ingress only; Temporal owns scheduling/retries
