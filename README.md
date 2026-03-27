# Comfy Temporal Scheduler

一个基于 **Temporal + Redis + ComfyUI + Loop Retry** 的分布式调度系统。
部署在 temporal 平台 ，https://github.com/temporalio/helm-charts?tab=readme-ov-file 

helm install temporal temporal   --repo https://go.temporal.io/helm-charts   --version '>=1.0.0-0'   -n temporal   -f mysql.values.yaml   --timeout 900s

kubectl exec -it -n temporal temporal-admintools-775fdd59b7-tz2bz -- bash


temporal workflow terminate \
--namespace comfy-temporal-scheduler \
--query 'ExecutionStatus="Running"' \
--reason "force cleanup old workflows" \
--yes


kubectl logs comfy-stack-5 -n comfy --previous

它的目标是把 AI 工作流任务稳定地分发到多个 ComfyUI 节点执行，并且支持：

- API 接入任务
- 按 `workflow_type` 分类调度
- Temporal 编排调度流程
- Node Agent 执行具体 ComfyUI 任务
- 数据库存储任务状态
- Loop 服务扫描失败任务并重试
- Redis 注册节点状态
- 多节点、多模型、多队列扩展

---

## 1. 系统目标

本系统解决的问题：

1. 上游请求进入后，能够快速创建任务并进入调度链路
2. 调度逻辑与节点执行逻辑解耦
3. 支持多个 ComfyUI 实例，每个实例由独立 Node Agent 代理
4. 调度失败时，不依赖实时阻塞等待，而是通过 DB 状态 + Loop 服务做失败补偿
5. 支持按 `workflow_type` 做分批调度，降低不同任务形状混发带来的抖动

---

## 2. 核心组件

### 2.1 API Server
负责：

- 接收外部任务请求
- 校验 `workflow_type`
- 创建任务记录
- 启动 Temporal Workflow
- 更新任务初始状态

### 2.2 Scheduler Worker
一个 Temporal Worker，监听 `Scheduler.TaskQueue`。

负责执行：

- `DispatchComfyTaskWorkflow`
- `SchedulerActivities`

职责包括：

- 校验任务
- 估算资源
- 选择节点
- 标记任务运行状态
- 标记节点成功 / 失败
- 持久化结果
- 回调上游

### 2.3 Node Agent
每个 ComfyUI 实例对应一个 Node Agent。

负责：

- 监听自己的 node task queue
- 调用本地/远程 ComfyUI API
- 提交 prompt
- 轮询 history
- 返回执行结果给 Temporal

### 2.4 Loop Retry Service
独立服务，周期性扫描 DB 中失败且可重试的任务，并重新发起调度。

它的职责：

- 读取 `failed_retryable` 任务
- 按 `workflow_type` 分桶
- 每轮只选一种 `workflow_type`
- 批量重新启动 workflow
- 更新任务状态

### 2.5 Redis Registry
负责维护节点注册和心跳信息，例如：

- 节点健康状态
- 支持的模型
- 显存信息
- 并发限制
- 最近错误 / OOM 状态

### 2.6 MySQL / DB
负责保存：

- 任务基本信息
- workflow_type
- 状态流转
- workflow_id / run_id
- 错误码与错误信息
- 重试时间
- 调度尝试次数
- 最终结果

### 2.7 Temporal
负责：

- 承载调度工作流
- 将调度逻辑和节点执行拆成不同 task queue
- 自动处理 activity retry、workflow state persistence、worker crash recovery

---

## 3. 总体架构图

```text
+------------------+        +--------------------+        +----------------------+
|  External Client | -----> |     API Server     | -----> |       Temporal       |
+------------------+        +--------------------+        +----------------------+
                                      |                               |
                                      |                               |
                                      v                               v
                             +----------------+             +----------------------+
                             |       DB       |             |  Scheduler Worker    |
                             | task/status    |             | Dispatch Workflow    |
                             +----------------+             +----------------------+
                                      ^                               |
                                      |                               |
                                      |                               v
                             +----------------+             +----------------------+
                             |  Loop Service   | <--------- |  SchedulerActivities |
                             | retry failed    |            +----------------------+
                             +----------------+                        |
                                                                       |
                                                                       v
                                                           +----------------------+
                                                           |     Redis Registry   |
                                                           | node state/heartbeat |
                                                           +----------------------+
                                                                       |
                                                                       v
                                                          +-----------------------+
                                                          |      Node Agent       |
                                                          |  RunPromptOnNode      |
                                                          +-----------------------+
                                                                       |
                                                                       v
                                                          +-----------------------+
                                                          |       ComfyUI         |
                                                          +-----------------------+
```

---

## 4. 任务主链路

```text
Client
  |
  | POST /api/tasks
  v
API Server
  |
  | validate workflow_type
  | create task record
  | ExecuteWorkflow(...)
  v
Temporal Workflow: DispatchComfyTaskWorkflow
  |
  | ValidateTaskActivity
  | EstimateResourcesActivity
  | PickNodeActivity
  | MarkTaskRunningActivity
  v
Node Agent (via node task queue)
  |
  | RunPromptOnNodeActivity
  v
ComfyUI
  |
  | result / history
  v
Scheduler Workflow
  |
  | PersistResultActivity
  | CallbackActivity
  | MarkTaskSuccessActivity
  v
DB
```

---

## 5. Temporal 内部执行结构

### 5.1 调度层与节点层分离

```text
+---------------------------------------------------------------+
|               DispatchComfyTaskWorkflow(task)                 |
+---------------------------------------------------------------+
         |
         +--> ValidateTaskActivity
         |
         +--> EstimateResourcesActivity
         |
         +--> PickNodeActivity
         |
         +--> MarkTaskRunningActivity
         |
         +--> ExecuteActivity on node.TaskQueue
         |      RunPromptOnNodeActivity
         |
         +--> MarkNodeSuccessActivity / MarkNodeFailureActivity
         |
         +--> PersistResultActivity
         |
         +--> CallbackActivity
         |
         +--> MarkTaskSuccessActivity / MarkTaskFailedActivity
```

### 5.2 为什么这样拆

- 调度逻辑统一在 Scheduler Worker
- 节点执行逻辑下沉到 Node Agent
- 不同 Node Agent 监听不同 `node.TaskQueue`
- 一个任务可以在 workflow 内部尝试多个节点，而不是 API 层手写复杂重试

---

## 6. 按 workflow_type 分批调度

系统支持 `workflow_type` 字段，用来标识任务形状。

例如：

- `wan_t2v`
- `wan_i2v`
- `flux_pulid`
- `ponyxl`
- `face_swap`
- `generic`

### 6.1 作用

`workflow_type` 主要用于：

- Loop Retry Service 分桶取任务
- 降低不同类型任务混发
- 提高模型缓存命中率
- 为后续“按类型限流/路由”打基础

### 6.2 Loop 处理策略

每次 `DispatchBatch` 不再把所有类型都混发，而是：

1. 从 DB 中选一个当前待重试的 `workflow_type`
2. 只抓这一种类型的任务
3. 批量重新启动 workflow
4. 下个 tick 再选下一种类型

### 6.3 Loop 调度图

```text
+----------------------+
|   Loop Retry Tick    |
+----------------------+
           |
           v
+-------------------------------+
| PickNextRetryableWorkflowType |
+-------------------------------+
           |
           v
+-------------------------------------------+
| FetchAndMarkDispatchingByWorkflowType(type)|
+-------------------------------------------+
           |
           v
+---------------------------+
| Start Dispatch Workflow   |
| for all tasks in batch    |
+---------------------------+
```

---

## 7. 失败补偿机制

### 7.1 可重试失败
例如：

- 暂时没有可用节点
- Temporal 启动失败
- 节点瞬时不可用
- ComfyUI 暂时异常

这类错误会更新为：

- `status = failed_retryable`
- 设置 `next_retry_at`
- 等待 Loop 服务重新调度

### 7.2 不可重试失败
例如：

- 参数错误
- workflow 非法
- 模型不支持
- bad workflow

这类错误会更新为：

- `status = failed_final`

### 7.3 失败补偿图

```text
                +----------------------+
                | workflow execution   |
                +----------------------+
                           |
                 +---------+---------+
                 |                   |
                 v                   v
        +----------------+   +-------------------+
        | retryable err  |   | non-retryable err |
        +----------------+   +-------------------+
                 |                   |
                 v                   v
   +---------------------------+   +----------------------+
   | failed_retryable          |   | failed_final         |
   | set next_retry_at         |   | no more retry        |
   +---------------------------+   +----------------------+
                 |
                 v
      +----------------------+
      |  Loop Retry Service  |
      +----------------------+
                 |
                 v
      +----------------------+
      | re-dispatch workflow |
      +----------------------+
```

---

## 8. 任务状态流转

推荐状态：

- `pending`
- `dispatching`
- `scheduled`
- `running`
- `success`
- `failed_retryable`
- `failed_final`

### 状态流转图

```text
pending
  |
  v
dispatching
  |
  v
scheduled
  |
  v
running
  +--------------------+
  |                    |
  v                    v
success        failed_retryable ----> loop retry ----> dispatching
                       |
                       v
                 failed_final
```

---

## 9. 组件部署建议

### 9.1 推荐服务划分

- 1 x API Server
- 1..N x Scheduler Worker
- 1..N x Node Agent
- 1 x Loop Retry Service
- 1 x Temporal Server / Cluster
- 1 x Redis
- 1 x MySQL

### 9.2 多个 Node Agent 连接不同 ComfyUI

```text
+---------------------+       +---------------------+
|  comfy-node-agent-1 | ----> | ComfyUI :8188       |
+---------------------+       +---------------------+

+---------------------+       +---------------------+
|  comfy-node-agent-2 | ----> | ComfyUI :8189       |
+---------------------+       +---------------------+

+---------------------+       +---------------------+
|  comfy-node-agent-3 | ----> | ComfyUI :8190       |
+---------------------+       +---------------------+
```

每个 Node Agent 拥有：

- 唯一 `NODE_ID`
- 唯一 `NODE_TASK_QUEUE`
- 唯一 `COMFY_BASE_URL`

---

## 10. 目录建议

```text
cmd/
  api-server/
  scheduler-worker/
  node-agent/

internal/
  activities/
  config/
  errs/
  model/
  registry/
  repo/
  service/
  temporalx/
  types/
  workflows/
```

---

## 11. 开发建议

### 11.1 Activity 负责副作用
建议把：

- DB 更新
- Redis 更新
- HTTP callback
- 节点状态标记

都放到 Activity 里，不要直接写在 workflow 中。

### 11.2 Workflow 只负责编排
Workflow 负责：

- 顺序
- 分支
- 重试路径
- 节点切换策略

### 11.3 Error Code 统一
建议统一为：

- `SYSTEM_*`
- `TASK_*`
- `DISPATCH_*`
- `NODE_*`
- `REGISTRY_*`

例如：

- `TASK_INVALID_PAYLOAD`
- `DISPATCH_NO_NODE_LEFT`
- `NODE_COMFY_UNAVAILABLE`

---

## 12. 后续可扩展方向

1. `workflow_type` 级别限流
2. `workflow_type` 级别优先级
3. 按 GPU 类型做路由
4. Node 热缓存调度
5. 任务 attempt 明细表
6. Metrics / tracing / structured logs
7. callback 重试机制
8. 节点冷却策略与 OOM 记分

---

## 13. 一句话总结

这个系统的核心设计是：

- **API 负责接任务**
- **Temporal 负责编排调度**
- **Scheduler Worker 负责编排逻辑**
- **Node Agent 负责执行 ComfyUI**
- **DB 负责任务状态**
- **Loop 服务负责失败补偿**
- **workflow_type 负责把同类任务分桶调度**

这样可以在保持扩展性的同时，尽量降低不同任务形状混发带来的不稳定性。
