package service

import (
	"context"
	"encoding/json"
	"log"
	"strings"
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

	effectiveLimit := s.dispatchBurstLimit(workflowType, limit)
	if effectiveLimit > 0 && len(tasks) > effectiveLimit {
		tasks = tasks[:effectiveLimit]
	}
	pace := s.dispatchPace(workflowType)

	log.Printf("dispatch batch workflow_type=%s fetched=%d effective=%d pace=%s", workflowType, len(tasks), effectiveLimit, pace)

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

func (s *SchedulerService) dispatchBurstLimit(workflowType string, requested int) int {
	if requested <= 0 {
		return requested
	}

	wt := strings.ToLower(workflowType)
	switch {
	case strings.Contains(wt, "video"), strings.Contains(wt, "wan"), strings.Contains(wt, "heavy"), strings.Contains(wt, "upscale"):
		if requested > 1 {
			return 1
		}
		return requested
	case strings.Contains(wt, "img2img"), strings.Contains(wt, "inpaint"), strings.Contains(wt, "flux"):
		if requested > 2 {
			return 2
		}
		return requested
	default:
		if requested > 3 {
			return 3
		}
		return requested
	}
}

func (s *SchedulerService) dispatchPace(workflowType string) time.Duration {
	wt := strings.ToLower(workflowType)
	switch {
	case strings.Contains(wt, "video"), strings.Contains(wt, "wan"), strings.Contains(wt, "heavy"), strings.Contains(wt, "upscale"):
		return 5 * time.Second
	case strings.Contains(wt, "img2img"), strings.Contains(wt, "inpaint"), strings.Contains(wt, "flux"):
		return 2 * time.Second
	default:
		return 1 * time.Second
	}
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
