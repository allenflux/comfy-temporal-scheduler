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
	BurstLimit int
	Pace       time.Duration
	Reason     string
}

var defaultDispatchPolicy = dispatchPolicy{
	// workflow_type 目前没有统一命名规范，默认先走保守策略。
	BurstLimit: 1,
	Pace:       3 * time.Second,
	Reason:     "default_conservative",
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

	policy := s.dispatchPolicyFromTasks(tasks, limit)
	effectiveLimit := policy.BurstLimit
	if effectiveLimit > 0 && len(tasks) > effectiveLimit {
		tasks = tasks[:effectiveLimit]
	}
	pace := policy.Pace

	log.Printf("dispatch batch workflow_type=%s fetched=%d effective=%d pace=%s policy_reason=%s", workflowType, len(tasks), effectiveLimit, pace, policy.Reason)

	for i, rec := range tasks {
		if i > 0 && pace > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(pace):
			}
		}
		_ = s.dispatchOne(ctx, rec)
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
	if requested <= 0 {
		return defaultDispatchPolicy
	}
	if len(tasks) == 0 {
		return defaultDispatchPolicy
	}

	type modelShape struct {
		strongKey string
		weakCount int
	}

	strongRefs := map[string]struct{}{}
	weakRefs := map[string]struct{}{}
	strongShapeCount := map[string]int{}
	parsedTaskCount := 0
	emptyStrongCount := 0
	maxWeakCountPerTask := 0

	for _, rec := range tasks {
		var task types.ComfyTask
		if err := json.Unmarshal([]byte(rec.Payload), &task); err != nil {
			continue
		}
		parsedTaskCount++

		req := selector.ExtractWorkflowModelRequirements(task.WorkflowJSON)
		localStrong := dedupNonEmptyStrings(req.StrongRefs)
		localWeak := dedupNonEmptyStrings(req.WeakRefs)
		if len(localWeak) > maxWeakCountPerTask {
			maxWeakCountPerTask = len(localWeak)
		}

		for _, m := range localStrong {
			strongRefs[m] = struct{}{}
		}
		for _, m := range localWeak {
			weakRefs[m] = struct{}{}
		}

		if len(localStrong) == 0 {
			emptyStrongCount++
			strongShapeCount[""]++
			continue
		}
		strongShapeCount[joinWithPipe(localStrong)]++
	}

	policy := defaultDispatchPolicy
	policy.BurstLimit = minInt(requested, 1)

	if parsedTaskCount == 0 {
		policy.Reason = "no_parsed_tasks"
		return policy
	}

	strongCount := len(strongRefs)
	weakCount := len(weakRefs)
	uniqueStrongShapes := len(strongShapeCount)
	maxSameShapeCount := 0
	for _, c := range strongShapeCount {
		if c > maxSameShapeCount {
			maxSameShapeCount = c
		}
	}

	// limit 是本轮允许并发 dispatch 的上限（当前等于 GPU 数量），
	// 所以在模型形状一致时应尽量吃满；只有出现混跑风险时才主动收紧。
	switch {
	case uniqueStrongShapes == 1 && emptyStrongCount == 0 && strongCount > 0:
		policy.BurstLimit = minInt(requested, maxSameShapeCount)
		if maxWeakCountPerTask >= 4 {
			policy.Pace = 2500 * time.Millisecond
			policy.Reason = "same_strong_shape_many_weak"
		} else {
			policy.Pace = 1 * time.Second
			policy.Reason = "same_strong_shape"
		}
	case uniqueStrongShapes >= 2:
		policy.BurstLimit = 1
		policy.Pace = 5 * time.Second
		policy.Reason = "mixed_strong_shapes"
	case strongCount == 1 && weakCount >= 4:
		policy.BurstLimit = minInt(2, requested)
		policy.Pace = 3 * time.Second
		policy.Reason = "single_strong_many_weak"
	case strongCount == 1:
		policy.BurstLimit = minInt(requested, max(2, minInt(3, parsedTaskCount)))
		policy.Pace = 1500 * time.Millisecond
		policy.Reason = "single_strong_model"
	case weakCount >= 4:
		policy.BurstLimit = 1
		policy.Pace = 3 * time.Second
		policy.Reason = "many_weak_models"
	case weakCount >= 1:
		policy.BurstLimit = minInt(2, requested)
		policy.Pace = 1500 * time.Millisecond
		policy.Reason = "weak_models_only"
	default:
		policy.BurstLimit = minInt(2, requested)
		policy.Pace = 1 * time.Second
		policy.Reason = "no_models_detected"
	}

	if policy.BurstLimit <= 0 {
		policy.BurstLimit = 1
	}
	if policy.Pace <= 0 {
		policy.Pace = defaultDispatchPolicy.Pace
	}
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

func dedupNonEmptyStrings(in []string) []string {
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
