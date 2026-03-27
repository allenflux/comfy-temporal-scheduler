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

	strongRefs := map[string]struct{}{}
	weakRefs := map[string]struct{}{}

	for _, rec := range tasks {
		var task types.ComfyTask
		if err := json.Unmarshal([]byte(rec.Payload), &task); err != nil {
			continue
		}
		req := selector.ExtractWorkflowModelRequirements(task.WorkflowJSON)
		for _, m := range req.StrongRefs {
			if m == "" {
				continue
			}
			strongRefs[m] = struct{}{}
		}
		for _, m := range req.WeakRefs {
			if m == "" {
				continue
			}
			weakRefs[m] = struct{}{}
		}
	}

	strongCount := len(strongRefs)
	weakCount := len(weakRefs)

	policy := defaultDispatchPolicy
	policy.BurstLimit = minInt(policy.BurstLimit, requested)

	switch {
	case strongCount >= 2:
		policy.BurstLimit = 1
		policy.Pace = 5 * time.Second
		policy.Reason = "multi_strong_models"
	case strongCount == 1 && weakCount >= 3:
		policy.BurstLimit = 1
		policy.Pace = 4 * time.Second
		policy.Reason = "single_strong_many_weak_models"
	case strongCount == 1:
		policy.BurstLimit = minInt(2, requested)
		policy.Pace = 2 * time.Second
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
