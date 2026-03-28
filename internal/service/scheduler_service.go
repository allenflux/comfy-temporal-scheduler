package service

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/model"
	"comfy-temporal-scheduler/internal/repo"
	"comfy-temporal-scheduler/internal/selector"
	"comfy-temporal-scheduler/internal/temporalx"
	"comfy-temporal-scheduler/internal/types"
)

type SchedulerService struct {
	repo *repo.TaskRepo
	tc   *temporalx.Client
	cfg  config.Config
}

type dispatchPolicy struct {
	IntraPace      time.Duration
	InterShapePace time.Duration
	Reason         string
}

var defaultDispatchPolicy = dispatchPolicy{
	// 默认不丢任务、不截断任务，只通过顺序和节奏降低混跑 OOM 风险。
	IntraPace:      1200 * time.Millisecond,
	InterShapePace: 4 * time.Second,
	Reason:         "default_conservative",
}

func NewSchedulerService(r *repo.TaskRepo, tc *temporalx.Client, cfg config.Config) *SchedulerService {
	return &SchedulerService{
		repo: r,
		tc:   tc,
		cfg:  cfg,
	}
}

// DispatchBatch 设计目标：
// 1. 不漏任务：只控制“本轮发多少”，不丢弃任务；剩余任务留给下一轮。
// 2. 减少 OOM：优先同 strong shape 发车，并对 mixed shape / weak refs 多的任务收紧本轮发车数量。
// 3. 控制堆叠：先看当前 workflow_type 的 in-flight（dispatching/scheduled/running），本轮只补足空余容量。
func (s *SchedulerService) DispatchBatch(ctx context.Context, limit int) error {
	if limit <= 0 {
		return nil
	}

	workflowType, err := s.repo.PickNextRetryableWorkflowType(ctx)
	if err != nil {
		return err
	}
	if workflowType == "" {
		return nil
	}

	// 当前同 workflowType 已经在飞的任务：
	// dispatching / scheduled / running
	// 这些都应该算占坑，避免“上一轮还没消费完，这一轮继续派”。
	inFlight, err := s.repo.CountInFlightByWorkflowType(ctx, workflowType)
	if err != nil {
		return err
	}

	available := limit - inFlight
	if available <= 0 {
		log.Printf(
			"dispatch batch skip workflow_type=%s reason=inflight_saturated limit=%d in_flight=%d",
			workflowType, limit, inFlight,
		)
		return nil
	}

	tasks, err := s.repo.FetchAndMarkDispatchingByWorkflowType(ctx, workflowType, available)
	if err != nil {
		return err
	}
	fetchedTaskIDs := make([]string, 0, len(tasks))
	for _, t := range tasks {
		fetchedTaskIDs = append(fetchedTaskIDs, t.TaskID)
	}
	defer func() {
		if len(fetchedTaskIDs) == 0 {
			return
		}
		if err := s.repo.RequeueStillDispatchingTasks(context.Background(), fetchedTaskIDs); err != nil {
			log.Printf("dispatch batch requeue still-dispatching tasks failed workflow_type=%s count=%d err=%v", workflowType, len(fetchedTaskIDs), err)
		}
	}()
	if len(tasks) == 0 {
		log.Printf(
			"dispatch batch workflow_type=%s in_flight=%d limit=%d available=%d fetched=0 planned=0 policy_reason=empty_fetch",
			workflowType, inFlight, limit, available,
		)
		return nil
	}

	plan, policy := s.buildDispatchPlan(tasks, available)
	plan = capDispatchPlan(plan, policy, available)

	log.Printf(
		"dispatch batch workflow_type=%s in_flight=%d limit=%d available=%d fetched=%d planned=%d undispatched_cleanup=%d intra_pace=%s inter_shape_pace=%s policy_reason=%s",
		workflowType, inFlight, limit, available, len(tasks), len(plan), len(tasks)-len(plan),
		policy.IntraPace, policy.InterShapePace, policy.Reason,
	)

	var lastShape string
	consecutiveFailures := 0

	for i, item := range plan {
		if i > 0 {
			pace := policy.IntraPace
			if item.ShapeKey != lastShape {
				pace = policy.InterShapePace
			}
			if pace > 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(pace):
				}
			}
		}

		if err := s.dispatchOne(ctx, item.Rec); err != nil {
			consecutiveFailures++
			log.Printf(
				"dispatch one failed task_id=%s workflow_type=%s shape=%s consecutive_failures=%d err=%v",
				item.Rec.TaskID, workflowType, item.ShapeKey, consecutiveFailures, err,
			)

			// 连续失败时提前停这一轮，避免调度层已经不顺还继续猛灌。
			// 不会漏任务，因为未派发的任务还留在 DB 里，后续轮次会继续拿。
			if consecutiveFailures >= 2 {
				log.Printf(
					"dispatch batch stop early workflow_type=%s reason=consecutive_failures planned=%d dispatched_index=%d",
					workflowType, len(plan), i,
				)
				break
			}
			continue
		}

		consecutiveFailures = 0
		lastShape = item.ShapeKey
	}

	return nil
}

func (s *SchedulerService) dispatchOne(ctx context.Context, rec model.DispatchTask) error {
	var task types.ComfyTask
	if err := json.Unmarshal([]byte(rec.Payload), &task); err != nil {
		next := time.Now().Add(30 * time.Second)
		final := rec.ScheduleAttempt+1 >= rec.MaxScheduleAttempt
		_ = s.repo.MarkDispatchFailed(
			ctx,
			rec.TaskID,
			"INVALID_PAYLOAD",
			cut(err.Error(), 900),
			next,
			rec.ScheduleAttempt+1,
			final,
		)
		return err
	}

	workflowID, runID, err := s.tc.StartDispatchWorkflow(ctx, task)
	if err != nil {
		next := time.Now().Add(backoffDuration(rec.ScheduleAttempt + 1))
		final := rec.ScheduleAttempt+1 >= rec.MaxScheduleAttempt
		_ = s.repo.MarkDispatchFailed(
			ctx,
			rec.TaskID,
			"TEMPORAL_START_FAILED",
			cut(err.Error(), 900),
			next,
			rec.ScheduleAttempt+1,
			final,
		)
		return err
	}

	return s.repo.MarkScheduled(ctx, rec.TaskID, workflowID, runID, "")
}

func (s *SchedulerService) dispatchPolicyFromTasks(tasks []model.DispatchTask, requested int) dispatchPolicy {
	if requested <= 0 || len(tasks) == 0 {
		return defaultDispatchPolicy
	}

	strongShapeCount := map[string]int{}
	parsedTaskCount := 0
	maxWeakCountPerTask := 0
	mixedEmptyStrong := false

	for _, rec := range tasks {
		var task types.ComfyTask
		if err := json.Unmarshal([]byte(rec.Payload), &task); err != nil {
			continue
		}
		parsedTaskCount++

		req := selector.ExtractWorkflowModelRequirements(task.WorkflowJSON)
		localStrong := sortedDedupNonEmptyStrings(req.StrongRefs)
		localWeak := sortedDedupNonEmptyStrings(req.WeakRefs)
		if len(localWeak) > maxWeakCountPerTask {
			maxWeakCountPerTask = len(localWeak)
		}

		shapeKey := joinWithPipe(localStrong)
		if shapeKey == "" {
			mixedEmptyStrong = true
		}
		strongShapeCount[shapeKey]++
	}

	if parsedTaskCount == 0 {
		policy := defaultDispatchPolicy
		policy.Reason = "no_parsed_tasks"
		return policy
	}

	policy := defaultDispatchPolicy
	uniqueShapes := len(strongShapeCount)
	sameShapeCount := 0
	for _, c := range strongShapeCount {
		if c > sameShapeCount {
			sameShapeCount = c
		}
	}

	switch {
	// 同 shape，最适合连续发，优先吃 warm model，减少频繁切模。
	case uniqueShapes == 1 && !mixedEmptyStrong:
		policy.IntraPace = 300 * time.Millisecond
		policy.InterShapePace = 300 * time.Millisecond
		if maxWeakCountPerTask >= 4 {
			// 同 strong refs，但 weak refs 很多，说明仍然偏重，放慢一点。
			policy.IntraPace = 1200 * time.Millisecond
			policy.InterShapePace = 1200 * time.Millisecond
			policy.Reason = "same_shape_many_weak"
		} else {
			policy.Reason = "same_shape"
		}

	// strong refs 提取不出来，最危险，尽量保守。
	case uniqueShapes == 1 && mixedEmptyStrong:
		policy.IntraPace = 1500 * time.Millisecond
		policy.InterShapePace = 1500 * time.Millisecond
		policy.Reason = "same_empty_shape"

	// mixed shape 容易切模、容易打爆，必须放慢。
	case uniqueShapes >= 2:
		policy.IntraPace = 800 * time.Millisecond
		policy.InterShapePace = 5 * time.Second
		policy.Reason = "mixed_shapes"

	default:
		policy.Reason = "fallback"
	}

	_ = sameShapeCount
	_ = requested
	return policy
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func sortedDedupNonEmptyStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

func joinWithPipe(in []string) string {
	if len(in) == 0 {
		return ""
	}
	result := in[0]
	for i := 1; i < len(in); i++ {
		result += "|" + in[i]
	}
	return result
}

type dispatchPlanItem struct {
	Rec      model.DispatchTask
	ShapeKey string
}

// buildDispatchPlan 会把同 strong shape 的任务分组，然后轮转生成发车顺序。
// 这样可以：
// 1. 尽量优先同模型任务靠近
// 2. mixed 时避免一次性把某一种 shape 全部打出去
func (s *SchedulerService) buildDispatchPlan(tasks []model.DispatchTask, requested int) ([]dispatchPlanItem, dispatchPolicy) {
	policy := s.dispatchPolicyFromTasks(tasks, requested)
	if len(tasks) == 0 {
		return nil, policy
	}

	groups := make(map[string][]model.DispatchTask)
	order := make([]string, 0, len(tasks))

	for _, rec := range tasks {
		shapeKey := s.taskStrongShapeKey(rec)
		if _, ok := groups[shapeKey]; !ok {
			order = append(order, shapeKey)
		}
		groups[shapeKey] = append(groups[shapeKey], rec)
	}

	plan := make([]dispatchPlanItem, 0, len(tasks))
	remaining := true
	for remaining {
		remaining = false
		for _, shapeKey := range order {
			bucket := groups[shapeKey]
			if len(bucket) == 0 {
				continue
			}
			plan = append(plan, dispatchPlanItem{
				Rec:      bucket[0],
				ShapeKey: shapeKey,
			})
			groups[shapeKey] = bucket[1:]
			if len(groups[shapeKey]) > 0 {
				remaining = true
			}
		}
	}

	return plan, policy
}

// capDispatchPlan 只控制“本轮最多发多少”，不会丢任务。
// 没发出去的任务仍然留在库里，后续轮次继续发。
// 这层主要是为减少 OOM，故意让重场景更保守。
func capDispatchPlan(plan []dispatchPlanItem, policy dispatchPolicy, requested int) []dispatchPlanItem {
	if len(plan) == 0 {
		return plan
	}

	capN := requested
	if capN <= 0 || capN > len(plan) {
		capN = len(plan)
	}

	switch policy.Reason {
	case "same_shape_many_weak":
		capN = minInt(capN, 2)
	case "same_empty_shape":
		capN = minInt(capN, 1)
	case "mixed_shapes":
		capN = minInt(capN, 2)
	case "default_conservative", "fallback", "no_parsed_tasks":
		capN = minInt(capN, 2)
	case "same_shape":
		// 同 shape 是最安全的情况，允许按 available 全量发。
	}

	if capN >= len(plan) {
		return plan
	}
	return plan[:capN]
}

func (s *SchedulerService) taskStrongShapeKey(rec model.DispatchTask) string {
	var task types.ComfyTask
	if err := json.Unmarshal([]byte(rec.Payload), &task); err != nil {
		return ""
	}
	req := selector.ExtractWorkflowModelRequirements(task.WorkflowJSON)
	return joinWithPipe(sortedDedupNonEmptyStrings(req.StrongRefs))
}

func backoffDuration(attempt int) time.Duration {
	switch {
	case attempt <= 1:
		return 5 * time.Second
	case attempt == 2:
		return 15 * time.Second
	case attempt == 3:
		return 30 * time.Second
	case attempt <= 5:
		return 1 * time.Minute
	default:
		return 3 * time.Minute
	}
}

func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
