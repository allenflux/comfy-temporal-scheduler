package service

import (
	"comfy-temporal-scheduler/internal/selector"
	"context"
	"encoding/json"
	"log"
	"time"

	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/model"
	"comfy-temporal-scheduler/internal/repo"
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

func (s *SchedulerService) DispatchBatch(ctx context.Context, limit int) error {
	workflowType, err := s.repo.PickNextRetryableWorkflowType(ctx)
	if err != nil {
		return err
	}
	if workflowType == "" {
		return nil
	}

	tasks, err := s.repo.FetchAndMarkDispatchingByWorkflowType(ctx, workflowType, limit)
	if err != nil {
		return err
	}

	plan, policy := s.buildDispatchPlan(tasks, limit)

	log.Printf("dispatch batch workflow_type=%s fetched=%d planned=%d intra_pace=%s inter_shape_pace=%s policy_reason=%s", workflowType, len(tasks), len(plan), policy.IntraPace, policy.InterShapePace, policy.Reason)

	var lastShape string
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
			log.Printf("dispatch one failed task_id=%s workflow_type=%s shape=%s err=%v", item.Rec.TaskID, workflowType, item.ShapeKey, err)
		}
		lastShape = item.ShapeKey
	}

	return nil
}

func (s *SchedulerService) dispatchOne(ctx context.Context, rec model.DispatchTask) error {
	var task types.ComfyTask
	if err := json.Unmarshal([]byte(rec.Payload), &task); err != nil {
		next := time.Now().Add(30 * time.Second)
		final := rec.ScheduleAttempt+1 >= rec.MaxScheduleAttempt
		_ = s.repo.MarkDispatchFailed(ctx, rec.TaskID, "INVALID_PAYLOAD", cut(err.Error(), 900), next, rec.ScheduleAttempt+1, final)
		return err
	}

	workflowID, runID, err := s.tc.StartDispatchWorkflow(ctx, task)
	if err != nil {
		next := time.Now().Add(backoffDuration(rec.ScheduleAttempt + 1))
		final := rec.ScheduleAttempt+1 >= rec.MaxScheduleAttempt
		_ = s.repo.MarkDispatchFailed(ctx, rec.TaskID, "TEMPORAL_START_FAILED", cut(err.Error(), 900), next, rec.ScheduleAttempt+1, final)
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
	case uniqueShapes == 1 && !mixedEmptyStrong:
		policy.IntraPace = 300 * time.Millisecond
		policy.InterShapePace = 300 * time.Millisecond
		if maxWeakCountPerTask >= 4 {
			policy.IntraPace = 1200 * time.Millisecond
			policy.InterShapePace = 1200 * time.Millisecond
			policy.Reason = "same_shape_many_weak"
		} else {
			policy.Reason = "same_shape"
		}
	case uniqueShapes == 1 && mixedEmptyStrong:
		policy.IntraPace = 1500 * time.Millisecond
		policy.InterShapePace = 1500 * time.Millisecond
		policy.Reason = "same_empty_shape"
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
			plan = append(plan, dispatchPlanItem{Rec: bucket[0], ShapeKey: shapeKey})
			groups[shapeKey] = bucket[1:]
			if len(groups[shapeKey]) > 0 {
				remaining = true
			}
		}
	}

	return plan, policy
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
