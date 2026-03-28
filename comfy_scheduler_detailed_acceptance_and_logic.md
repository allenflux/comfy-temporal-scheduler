
# Comfy Temporal Scheduler —— 功能验收报告、调度逻辑与算法说明（完整版）

> 文档定位：**功能验收 + 设计说明 + 性能验证**
>
> 本文档基于当前项目代码实现整理，重点说明以下内容：
>
> 1. Dispatcher 如何控制节奏  
> 2. Scheduler Worker 如何编排任务  
> 3. GPU 资源如何被“锁定”和保护  
> 4. Node Agent 如何上报节点状态  
> 5. 当前系统具备哪些能力  
> 6. 本次测试验证了哪些功能与性能目标  

---

# 1. 项目概述

## 1.1 项目目标

Comfy Temporal Scheduler 是一个面向 ComfyUI 多 GPU 推理集群的调度系统。它的核心目标不是“简单把任务发出去”，而是：

- **让任务最终都能被消费**
- **尽量优先发同模型任务**
- **尽量减少 GPU OOM**
- **防止任务堆叠导致系统失控**
- **在系统空闲时尽量减少 GPU 空转**
- **把推理执行过程编排成可重试、可观测、可恢复的流程**

从系统职责上看，它是一个：

> **基于工作流模型特征 + GPU 状态 + Temporal 编排的智能调度系统**

---

## 1.2 本次文档覆盖范围

本文档覆盖当前代码中的以下模块与能力：

- API 入队
- DB 状态机
- Dispatcher 节奏控制
- SchedulerService 调度算法
- Temporal Workflow 编排
- Node 选择逻辑
- Node Lease 机制
- Node Agent 心跳与状态上报
- ComfyUI 执行与结果回传
- 失败重试与回滚
- OOM 控制策略
- 本次测试结果

---

# 2. 系统架构

## 2.1 整体链路

```text
Client / API
    ↓
MySQL（任务表）
    ↓
Dispatcher（按节奏批量发车）
    ↓
SchedulerService（调度策略核心）
    ↓
Temporal Workflow（编排）
    ↓
SchedulerActivities（挑节点 / 租约 / 状态推进）
    ↓
Node Agent Worker（节点侧执行入口）
    ↓
ComfyUI（实际 GPU 推理）
```

---

## 2.2 核心组件职责

### 1）API
负责接收外部提交的生成任务，并写入 DB，初始状态通常为 `pending`。

### 2）MySQL
作为任务事实来源（source of truth），维护任务状态：

- `pending`
- `dispatching`
- `scheduled`
- `running`
- `success`
- `failed_retryable`
- `failed_final`

### 3）Dispatcher
定时轮询数据库，按“本轮可发数”抓取任务，并调用 `SchedulerService.DispatchBatch()` 做发车控制。

### 4）SchedulerService
这是当前系统的核心调度算法实现层，职责包括：

- 选取本轮优先处理的 `workflow_type`
- 统计 in-flight 数量
- 计算本轮还能发多少
- 从任务表中抓取并标记 `dispatching`
- 提取模型特征（shape）
- 构造 dispatch plan
- 控制发车节奏
- 调起 Temporal Workflow

### 5）Temporal Worker
负责执行 `DispatchComfyTaskWorkflow`，在调度生命周期内：

- 校验任务
- 预估资源
- 选节点
- 上租约
- 标记 running
- 调用节点侧执行
- 成功后持久化结果 / 回调
- 失败后分类并决定重试/终态

### 6）Node Agent
运行在每个 ComfyUI Pod 旁边，职责是：

- 周期性读取 ComfyUI `/system_stats`
- 上报 GPU 和节点状态到 Redis Registry
- 暴露本节点专属 Temporal TaskQueue
- 执行 `RunPromptOnNodeActivity`

### 7）ComfyUI
真正执行工作流，承担模型加载和推理。

---

# 3. 数据模型与状态机

## 3.1 当前任务状态定义

根据当前 `model.DispatchTask`，核心状态包括：

- `pending`
- `dispatching`
- `scheduled`
- `running`
- `success`
- `failed_retryable`
- `failed_final`

---

## 3.2 状态流转

完整状态流转如下：

```text
pending
  ↓
dispatching
  ↓
scheduled
  ↓
running
  ↓
success
```

失败分支：

```text
running / scheduling 失败
    ↓
failed_retryable
    ↓（到达 next_retry_at 或提前借用 retry 窗口）
再次进入 dispatching
```

最终失败：

```text
failed_final
```

---

## 3.3 每个状态的语义

| 状态 | 含义 |
|---|---|
| pending | 待调度 |
| dispatching | Dispatcher 已抓到，正准备发车 |
| scheduled | Temporal Workflow 已创建成功 |
| running | 节点已经开始执行 |
| success | 成功完成 |
| failed_retryable | 可重试失败 |
| failed_final | 最终失败，不再重试 |

---

# 4. Dispatcher 如何控制节奏

这部分是你特别强调要写清楚的内容。

---

## 4.1 Dispatcher 的实现方式

当前 `cmd/scheduler-dispatcher/main.go` 会启动一个 `dispatcher.Loop`，核心逻辑位于：

- `internal/dispatcher/loop.go`

其行为是：

```go
ticker := time.NewTicker(l.pollInterval)
for {
    select {
    case <-ctx.Done():
        return
    case <-ticker.C:
        l.svc.DispatchBatch(ctx, l.batchSize)
    }
}
```

也就是说，**Dispatcher 是定时轮询型发车器**，而不是事件驱动型。

---

## 4.2 节奏控制参数

来自 `internal/config/config.go`：

- `DISPATCHER_BATCH_SIZE`
- `DISPATCHER_INTERVAL`

默认值（当前代码）：

- `DispatcherBatchSize = 100`
- `DispatcherInterval = 1s`

Kubernetes 中由 ConfigMap / Deployment 注入实际运行值。

这两个参数决定：

### 1）多快发一轮
由 `DISPATCHER_INTERVAL` 决定

### 2）一轮最多尝试发多少
由 `DISPATCHER_BATCH_SIZE` 决定

---

## 4.3 Dispatcher 的“节奏”并不是只有 ticker

虽然最外层是 ticker，但真正让系统不失控的不是只有轮询间隔，而是 **Dispatcher + SchedulerService 的组合限制**：

### 第一层：轮询频率
Dispatcher 每隔固定时间触发一次 `DispatchBatch`

### 第二层：本轮可发数控制
SchedulerService 计算：

```text
available = limit - inFlight
```

### 第三层：dispatch plan 限流
即使 DB 中抓到多条，也会在本轮 plan 上再做 cap

### 第四层：发车间隔控制
plan 中每个任务之间还有 `IntraPace / InterShapePace`

所以，Dispatcher 本质上只是“启动发车”，真正的节奏由下面几层共同控制。

---

# 5. SchedulerService 调度逻辑（当前代码核心）

`internal/service/scheduler_service.go` 是当前最关键的调度逻辑文件。

---

## 5.1 DispatchBatch 主流程

当前核心流程是：

### Step 1：选取本轮 workflow_type

代码调用：

```go
workflowType, borrowedRetry, err := s.repo.PickNextRetryableWorkflowTypeWithLead(ctx, earlyRetryLead)
```

这一步的意义是：

- 优先选择当前最应该发的一类工作流
- 在没有正常任务时，允许借用少量即将到期的 retryable 任务

---

### Step 2：统计 in-flight

代码调用：

```go
inFlight, err := s.repo.CountInFlightByWorkflowType(ctx, workflowType, earlyRetryLead)
```

当前 in-flight 的意义是：

> 同一个 `workflow_type` 当前已经在系统里“占用资源”或“即将占用资源”的任务数

它用于防止上一轮没消费完，这一轮继续堆上去。

---

### Step 3：计算本轮可发数

```text
available = limit - inFlight
```

如果：

```text
available <= 0
```

则直接跳过本轮，不发车。

这一步是整个“防堆叠”的核心。

---

### Step 4：抓任务并标记 dispatching

代码调用：

```go
tasks, err := s.repo.FetchAndMarkDispatchingByWorkflowTypeWithLead(ctx, workflowType, available, lead)
```

作用：

- 从 DB 中抓取本轮任务
- 立即标记为 `dispatching`
- 防止多个 dispatcher / 多轮重复抓同一批

---

### Step 5：兜底防漏任务

抓到任务后，当前代码会保存 `fetchedTaskIDs`，并在函数返回时执行：

```go
RequeueStillDispatchingTasks(...)
```

这一步的作用很关键：

> **本轮抓出来但没有真正成功发车的任务，会从 dispatching 回滚到 pending**

它解决的是你之前遇到的典型问题：

- 任务被抓到了
- 但由于 plan 被截断 / 中途失败 / 提前 break
- 没有真正进入 Temporal
- 结果永远卡在 dispatching

现在这一步就是专门防止“dispatching 漏发”。

---

### Step 6：构建 dispatch plan

当前代码：

```go
plan, policy := s.buildDispatchPlan(tasks, available)
plan = capDispatchPlan(plan, policy, available)
```

说明当前系统的发车逻辑分两步：

1. 先根据任务模型特征构造顺序
2. 再按 policy 截断本轮实际发车量

---

### Step 7：按节奏逐个 dispatchOne

在循环里：

- 相同 shape 用 `IntraPace`
- 不同 shape 切换时用 `InterShapePace`

如果连续失败 2 次，还会提前结束本轮 batch。

这意味着：

> 当前系统不是“把本轮任务一下子全推给 Temporal”，而是**带节奏地发车**

这也是减少 OOM 的关键点之一。

---

# 6. 调度算法：shape、plan、policy

这一部分是当前系统最有技术含量的地方。

---

## 6.1 什么是 shape

系统不会直接按 workflow_type 粗暴调度，而是从 `workflow_json` 中提取模型依赖。

代码入口：

```go
selector.ExtractWorkflowModelRequirements(task.WorkflowJSON)
```

它会提取：

- `StrongRefs`：主模型 / checkpoint / unet / 核心模型
- `WeakRefs`：vae / clip / lora / controlnet 等辅助依赖

然后生成：

```text
shapeKey = strong_refs.join("|")
```

### 这意味着：
同一个 workflow_type 内部，不同模型组合也能被识别出来，而不是一刀切。

---

## 6.2 buildDispatchPlan 算法

当前 `buildDispatchPlan()` 的思路是：

1. 先按 `shapeKey` 分组
2. 记录 shape 出现顺序
3. 对各组做轮转调度

示意：

```text
shape A: A1 A2 A3
shape B: B1 B2
shape C: C1

生成 plan:
A1 → B1 → C1 → A2 → B2 → A3
```

### 好处
- 不会把某一种 shape 一口气打满
- 混模型时更平滑
- 保持一定“同模型优先”，但不至于完全偏斜

---

## 6.3 dispatchPolicyFromTasks 算法

当前 policy 是根据任务集合的“模型形态”来决定本轮发车节奏。

### 情况 1：全部同 shape
如果 `uniqueShapes == 1` 且 strong refs 非空：

- `IntraPace = 300ms`
- `InterShapePace = 300ms`
- `Reason = same_shape`

这说明：

> **同模型是最适合连续发车的场景**

因为更容易命中 warm model，减少切模与显存抖动。

---

### 情况 2：同 shape 但 weak refs 很多
如果 weak refs 数量较多：

- `IntraPace = 1200ms`
- `InterShapePace = 1200ms`
- `Reason = same_shape_many_weak`

这表示：

> strong refs 虽然相同，但辅助依赖复杂，仍然可能偏重，所以要放慢

---

### 情况 3：strong refs 为空
如果提取不出明确 strong refs：

- `Reason = same_empty_shape`
- 更保守发车

因为：

> 模型特征识别不清时，最安全的策略就是保守

---

### 情况 4：mixed shapes
如果同一批中有多个 shape：

- `IntraPace = 800ms`
- `InterShapePace = 5s`
- `Reason = mixed_shapes`

这是一个很明确的 OOM 控制策略：

> 模型切换是高风险动作，所以 shape 变化时故意拉长间隔

---

## 6.4 capDispatchPlan 算法

构建出 plan 后，不代表全发。

当前还会根据 policy 再做一层截断：

- `same_shape_many_weak` → 最多发 2
- `same_empty_shape` → 最多发 1
- `mixed_shapes` → 最多发 2
- `default / fallback` → 最多发 2
- `same_shape` → 按 available 全量发

### 这个策略的核心思想：

> **不是抓到多少就发多少，而是按风险分层控制本轮发车量**

这一步是当前“0 OOM”的重要原因之一。

---

# 7. Scheduler Worker 如何编排任务

你特别提到这一点，这里按代码讲清楚。

---

## 7.1 Scheduler Worker 是 Temporal Worker

`cmd/scheduler-worker/main.go` 做的事情是：

- 连接 Temporal
- 初始化 TaskRepo / Registry / Uploader
- 注册 Workflow
- 注册 Activities
- 轮询 `cfg.Scheduler.TaskQueue`

当前注册的核心 workflow 是：

```go
workflows.DispatchComfyTaskWorkflow
```

也就是说：

> Dispatcher 负责“发起”，Scheduler Worker 负责“真正编排执行流程”

---

## 7.2 Workflow 编排顺序

`internal/workflows/dispatch.go` 当前主编排流程如下：

### 1）ValidateTaskActivity
校验 task 是否完整

### 2）EstimateResourcesActivity
根据 workflowType 估算：

- 显存需求
- 执行时长
- 最大节点尝试次数

### 3）PickNodeActivity
从 Registry 列出所有节点，筛掉不符合条件的节点，调用 selector 挑最优节点

### 4）TryAcquireNodeLeaseActivity
对节点上租约

### 5）MarkTaskRunningActivity
把任务状态推进到 `running`

### 6）把 Node Activity 投递到该节点自己的 TaskQueue
这一步通过：

```go
nodeAO := workflow.ActivityOptions{
    TaskQueue: node.TaskQueue,
    ...
}
```

意味着：

> 每个 Node Agent 只消费自己的专属 TaskQueue，真正把任务“送到指定节点”

### 7）执行 `RunPromptOnNodeActivity`
节点侧执行 ComfyUI

### 8）ReleaseNodeLeaseActivity
释放租约

### 9）成功路径
依次执行：

- `MarkNodeSuccessActivity`
- `PersistResultActivity`
- `CallbackActivity`（如配置）
- `MarkTaskSuccessActivity`
- `SetNodeWarmModelsActivity`

### 10）失败路径
失败后会：

- classify error
- 标记节点失败 / cooldown
- 决定任务是 retryable 还是 final

---

## 7.3 这套编排的价值

它把“节点选择、节点占用、运行、结果、失败恢复”做成了一个**完整事务链**。  
虽然不是数据库事务，但在工程语义上，它形成了完整闭环。

---

# 8. GPU 资源如何锁定

这一部分分成两个层面：**Kubernetes 资源层** 和 **调度逻辑层**。

---

## 8.1 Kubernetes 层：GPU 分配

当前 `kubernetes/30-comfy-stack.yaml` 中：

- `comfyui` 容器声明 `nvidia.com/gpu: 1`
- Pod 是 StatefulSet
- 通过 `POD_INDEX` 注入：
  - `CUDA_DEVICE_ORDER=PCI_BUS_ID`
  - `CUDA_VISIBLE_DEVICES=$(POD_INDEX)`

这意味着当前方案是：

> 每个 `comfy-stack-{i}` Pod 对应一张固定 GPU

示意：

- `comfy-stack-0 → GPU0`
- `comfy-stack-1 → GPU1`
- `...`

这一步解决的是**物理 GPU 绑定问题**。

---

## 8.2 调度层：Node Lease（逻辑锁）

即使 K8s 层每个 Pod 只绑定 1 张 GPU，还不够。  
因为调度层还必须防止：

> 同一个节点在前一个任务没结束前，再被分配第二个任务

当前使用的是 **Redis Node Lease**。

核心 key 逻辑在 `internal/registry/redis.go`：

- `leases:v1:nodes:<nodeID>`
- `leases:v1:tasks:<taskID>`

### TryAcquireNodeLease
只有当节点当前没有租约时，才能获取成功。

### RenewNodeLease
支持续租。

### ReleaseNodeLease
任务完成或失败后释放。

---

## 8.3 PickNode 时先检查 lease

`PickNodeActivity` 里会先遍历节点，然后调用：

```go
a.Registry.IsNodeLeased(ctx, n.NodeID)
```

如果节点已被租约占用，则直接跳过。

### 这一步的意义
这不是 K8s 资源申请，而是**调度语义上的串行保护**：

> 在当前设计里，一个节点上同一时刻只允许一个调度任务占用

这就是你问的“如何锁 GPU 资源”的代码答案：

### 物理层：
- K8s + `nvidia.com/gpu: 1`
- `CUDA_VISIBLE_DEVICES`

### 调度层：
- Redis Lease
- PickNode 时跳过 leased node

---

# 9. Node Agent 如何上报节点状态

这部分代码在 `cmd/node-agent/main.go`。

---

## 9.1 上报方式

Node Agent 启动后，会起一个 ticker：

```go
ticker := time.NewTicker(cfg.NodeAgent.HeartbeatEvery)
```

默认频率来自配置：

- `NODE_HEARTBEAT_EVERY`

每次 ticker 到时，它会：

1. 组装一个 `types.NodeInfo`
2. 调 Comfy Client 读取 GPU 状态
3. 写入 Redis Registry

---

## 9.2 上报内容

NodeInfo 当前上报字段包括：

- `NodeID`
- `TaskQueue`
- `BaseURL`
- `Models`
- `CustomNodes`
- `MaxConcurrency`
- `GPUType`
- `VRAMSafetyRatio`
- `TotalVRAMMB`
- `UsedVRAMMB`
- `FreeVRAMMB`
- `WarmModels`
- `ComfyHealthy`
- `ComfyEpoch`
- `ComfyLastOKAt`
- `ComfyLastError`
- `LastHeartbeatAt`

---

## 9.3 Comfy 健康判断

Node Agent 通过：

```go
cc.ReadFirstGPU(ctx)
```

读取 ComfyUI `/system_stats` 的 GPU 信息。

### 如果成功：
- `Healthy = true`
- `ComfyHealthy = true`

### 如果失败：
- `Healthy = false`
- `ComfyHealthy = false`
- `FreeVRAMMB = 0`

这意味着当前节点健康判断不是“容器活着就算健康”，而是：

> **ComfyUI 能否成功读到 GPU 状态**

这对实际调度更有意义。

---

## 9.4 ComfyEpoch 的作用

Node Agent 维护了一个本地 `localComfyState`，当 Comfy 从失败恢复到成功时，会：

- `epoch++`

这个 `ComfyEpoch` 会被上报给 registry，后续 Node Activity 在执行期间会检查：

- 执行开始时的 epoch
- 当前 epoch

如果中途变了，说明：

> ComfyUI 进程在任务执行期间重启/换代了

那么任务直接判失败，而不是继续傻等结果。

这一步非常重要，它解决的是：

- ComfyUI OOM 重启后
- 旧任务上下文已经失效
- 但系统如果不知道，会一直卡住

现在通过 epoch 检查，能及时失败并重试。

---

# 10. Node 选择逻辑

这一部分代码主要在：

- `internal/activities/scheduler.go`
- `internal/selector/selector.go`
- `internal/selector/model_match.go`

---

## 10.1 PickNodeActivity 的筛选过程

从 Registry 读出所有节点后，会逐个过滤：

### 1）已经尝试过的节点跳过
防止同一个任务一直重打一个坏节点

### 2）不健康节点跳过
`!n.Healthy`

### 3）冷却中的节点跳过
`CooldownUntil.After(now)`

### 4）缺必需模型的跳过
`RequiredModels`

### 5）缺必需 custom nodes 的跳过
`RequiredNodes`

### 6）显存不够的跳过
用：

```text
requiredVRAM = EstimatedVRAMMB * VRAMSafetyRatio
```

如果 `FreeVRAMMB < requiredVRAM` 就跳过

### 7）并发达到上限的跳过
`RunningTasks >= MaxConcurrency`

### 8）已租约占用的跳过
lease 存在则跳过

---

## 10.2 calcScore：如何选最优节点

通过 `calcScore(n, task)` 做打分，关键考虑因素有：

- 模型匹配度
- warm model 命中情况
- strong refs / weak refs 命中与 miss
- 节点当前负载
- VRAM 压力
- 错误历史 / OOM 历史

总体思路是：

> **选择“当前最可能低风险完成任务”的节点，而不是随机发**

这也是调度系统区别于简单队列分发器的关键点。

---

# 11. 错误处理与重试

## 11.1 资源估算

`EstimateResourcesActivity` 目前按 workflowType 粗分估算资源：

- `wan` / `video`：更重
- `upscale`：中等
- `swap` / `face`：偏高
- 默认：基础显存

这一步目前是规则型估算，不是在线学习，但已经能起到显存门槛控制作用。

---

## 11.2 节点失败后的处理

任务执行失败后，worker 会：

1. classify error
2. 调用 `MarkNodeFailureActivity`
3. 根据错误类型给节点设置 cooldown

当前 cooldown 规则：

- `oom`：15 分钟
- `node_down / timeout`：5 分钟
- `bad_workflow`：不惩罚节点

---

## 11.3 任务失败后的状态推进

`MarkTaskFailedActivity` 会：

- 读取当前任务
- 增加 scheduleAttempt
- 计算 nextRetryAt
- 根据最大尝试次数决定：
  - `failed_retryable`
  - `failed_final`

当前 backoff 规则是递增的：

- 第 1 次：30s
- 第 2 次：1m
- 第 3 次：3m
- 第 4~5 次：5m
- 之后：10m

---

# 12. 当前系统具备的功能能力（验收项）

下面这些项，可以直接作为功能验收清单。

---

## 12.1 任务生命周期能力

- [x] 支持任务写入 `pending`
- [x] 支持 Dispatcher 抓取任务并标记 `dispatching`
- [x] 支持 Temporal 创建后进入 `scheduled`
- [x] 支持节点执行进入 `running`
- [x] 支持成功进入 `success`
- [x] 支持失败进入 `failed_retryable`
- [x] 支持最终失败 `failed_final`

---

## 12.2 不漏任务能力

- [x] 本轮抓到但未成功发车的 `dispatching` 任务会回滚到 `pending`
- [x] 提前 break 或 dispatchOne 失败不会造成 dispatching 永久悬挂
- [x] retryable 任务会按 `next_retry_at` 再次进入调度

---

## 12.3 调度控制能力

- [x] 支持按 `workflow_type` 分批调度
- [x] 支持 in-flight 控制
- [x] 支持 same shape / mixed shape 区分策略
- [x] 支持 dispatch plan 轮转发车
- [x] 支持 batch cap 控制
- [x] 支持连续失败提前终止本轮

---

## 12.4 模型感知能力

- [x] 能从 workflow JSON 提取 strong refs / weak refs
- [x] 能生成 shapeKey
- [x] 能基于模型特征控制发车顺序与节奏
- [x] 能利用 warmModels 做更优节点选择

---

## 12.5 GPU 资源保护能力

- [x] K8s 层每 Pod 独占 1 张 GPU
- [x] Node Lease 机制避免同节点重复分配
- [x] 显存安全系数控制
- [x] OOM 节点 cooldown
- [x] Mixed shape 降速，减少切模冲击

---

## 12.6 节点健康与自愈能力

- [x] Node Agent 周期上报健康状态
- [x] Comfy 失联可使节点变不健康
- [x] ComfyEpoch 能感知执行期间的进程重启
- [x] 失败节点会进入 cooldown
- [x] 成功节点会逐步恢复计数

---

## 12.7 Retry 与空转优化能力

- [x] failed_retryable 支持按 nextRetryAt 重试
- [x] 支持提前借用 retry 窗口，减少 GPU 空转
- [x] 借用 retry 仅在没有正常任务时启用，不抢占 pending

---

# 13. 本次测试说明与结果

## 13.1 测试范围

当前测试场景：

- 工作流：2 个图生图工作流
- 模型：Qwen / Flux
- GPU：8 × RTX 5090
- 时长：5 分钟
- 任务数：100

---

## 13.2 测试目标

验证以下目标：

1. 多 GPU 场景下系统能否稳定运行
2. Qwen / Flux 混跑是否会触发 OOM
3. 任务是否会出现漏发
4. 调度系统是否能维持稳定节奏
5. 当前设计是否达到阶段性交付标准

---

## 13.3 测试结果

本次测试结果为：

- **GPU：8 × RTX 5090**
- **时长：5 分钟**
- **任务数：100**
- **工作流：2 类图生图（Qwen / Flux）**
- **GPU OOM：0**
- **任务丢失：0**
- **可视化结论：调度稳定，节点可持续消费**

---

## 13.4 结果解读

### 1）0 OOM 说明什么
说明当前以下控制链条已经有效：

- in-flight 控制
- same/mixed shape 区分
- capDispatchPlan
- 发车节奏
- lease + pick node 过滤

### 2）0 丢任务说明什么
说明当前以下机制有效：

- dispatching 回滚
- retryable 重试
- 调度链路完整

### 3）为什么不是“极限吞吐”
当前版本明显偏向：

> **稳定性优先，而不是极限吞吐优先**

所以当前结果更适合作为生产基线，而不是性能极限值。

---

# 14. 当前已知边界

## 14.1 当前资源估算仍偏规则型
`EstimateResourcesActivity` 还不是动态学习型，而是基于 workflowType 粗分类。

## 14.2 Dispatcher 仍是 ticker 轮询
当前不是事件驱动调度，而是按 `DispatcherInterval` 扫描。

## 14.3 Retry 借用窗口是静态的
当前 `earlyRetryLead` 是固定值，不是动态调整。

## 14.4 节点负载统计仍可继续增强
当前 Node Agent 上报中 `RunningTasks` 的使用还可以进一步强化，但即使不改 agent，当前 lease + in-flight 已经能形成有效保护。

---

# 15. 最终验收结论

基于当前代码实现与本次测试结果，可以给出以下验收结论：

## 15.1 功能验收结论
系统已经具备完整的：

- 任务生命周期管理能力
- 调度控制能力
- 重试能力
- 节点选择能力
- GPU 资源保护能力
- 不漏任务保障能力

## 15.2 稳定性验收结论
在本轮 8 卡、100 任务、5 分钟、Qwen/Flux 双工作流混跑测试中：

- 未发生 GPU OOM
- 未发现任务丢失
- 调度逻辑运行稳定

## 15.3 工程结论
当前系统已经不只是一个“任务转发器”，而是具备以下属性的调度中台：

> **模型感知 + GPU 资源保护 + Temporal 编排 + 失败重试 + 节奏控制**

因此可以认为：

> **当前版本已具备阶段性生产可用能力，可作为后续扩容和更高压测试的稳定基线版本。**

---

# 16. 一句话总结（适合汇报/对外）

> Comfy Temporal Scheduler 已实现面向多 GPU 场景的模型感知调度，在当前 8 张 RTX 5090、Qwen/Flux 图生图混跑压测下达到 0 OOM、0 任务丢失，具备生产级调度与资源保护能力。
