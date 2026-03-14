package activities

import (
	"comfy-temporal-scheduler/internal/repo"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"comfy-temporal-scheduler/internal/registry"
	"comfy-temporal-scheduler/internal/selector"
	"comfy-temporal-scheduler/internal/types"
)

type SchedulerActivities struct {
	Registry *registry.RedisRegistry
	TaskRepo *repo.TaskRepo
}

func (a *SchedulerActivities) ValidateTaskActivity(ctx context.Context, task types.ComfyTask) error {
	if task.TaskID == "" {
		return errors.New("task_id is required")
	}
	if len(task.WorkflowJSON) == 0 {
		return errors.New("workflow_json is required")
	}
	if task.MaxNodeAttempts <= 0 {
		task.MaxNodeAttempts = 3
	}
	return nil
}

func (a *SchedulerActivities) EstimateResourcesActivity(ctx context.Context, task types.ComfyTask) (types.ComfyTask, error) {
	if task.EstimatedVRAMMB > 0 && task.EstimatedSeconds > 0 {
		return task, nil
	}
	key := strings.ToLower(task.WorkflowType)
	switch {
	case strings.Contains(key, "wan") || strings.Contains(key, "video"):
		if task.EstimatedVRAMMB == 0 {
			task.EstimatedVRAMMB = 46000
		}
		if task.EstimatedSeconds == 0 {
			task.EstimatedSeconds = 1800
		}
	case strings.Contains(key, "upscale"):
		if task.EstimatedVRAMMB == 0 {
			task.EstimatedVRAMMB = 14000
		}
		if task.EstimatedSeconds == 0 {
			task.EstimatedSeconds = 600
		}
	case strings.Contains(key, "swap") || strings.Contains(key, "face"):
		if task.EstimatedVRAMMB == 0 {
			task.EstimatedVRAMMB = 18000
		}
		if task.EstimatedSeconds == 0 {
			task.EstimatedSeconds = 900
		}
	default:
		if task.EstimatedVRAMMB == 0 {
			task.EstimatedVRAMMB = 12000
		}
		if task.EstimatedSeconds == 0 {
			task.EstimatedSeconds = 300
		}
	}
	if task.MaxNodeAttempts == 0 {
		task.MaxNodeAttempts = 3
	}
	return task, nil
}

func (a *SchedulerActivities) PickNodeActivity(ctx context.Context, task types.ComfyTask, tried map[string]bool) (types.NodeInfo, error) {
	nodes, err := a.Registry.ListNodes(ctx)
	if err != nil {
		return types.NodeInfo{}, err
	}
	// todo print for debug
	for i, n := range nodes {
		fmt.Printf(
			"node[%d]\n"+
				"  id=%s healthy=%t gpu=%s queue=%s\n"+
				"  baseURL=%s\n"+
				"  vram(total=%d used=%d free=%d) running=%d/%d\n"+
				"  models=%v custom_nodes=%v\n"+
				"  oom=%d err=%d cooldown=%v heartbeat=%v\n",
			i,
			n.NodeID, n.Healthy, n.GPUType, n.TaskQueue,
			n.BaseURL,
			n.TotalVRAMMB, n.UsedVRAMMB, n.FreeVRAMMB, n.RunningTasks, n.MaxConcurrency,
			n.Models, n.CustomNodes,
			n.RecentOOMCount, n.RecentErrorCount, n.CooldownUntil, n.LastHeartbeatAt,
		)
	}
	return selector.PickBest(task, nodes, tried)
}

func (a *SchedulerActivities) MarkNodeFailureActivity(ctx context.Context, nodeID string, classification string) error {
	cooldown := 2 * time.Minute
	if classification == "oom" {
		cooldown = 10 * time.Minute
	}
	return a.Registry.MarkNodeFailure(ctx, nodeID, classification, cooldown)
}

func (a *SchedulerActivities) MarkNodeSuccessActivity(ctx context.Context, nodeID string) error {
	return a.Registry.MarkNodeSuccess(ctx, nodeID)
}

func (a *SchedulerActivities) PersistResultActivity(ctx context.Context, taskID string, result types.PromptResult) error {
	return a.Registry.SaveResult(ctx, taskID, result, 24*time.Hour)
}

func (a *SchedulerActivities) ClassifyErrorActivity(ctx context.Context, errText string) (string, error) {
	e := strings.ToLower(errText)
	switch {
	case strings.Contains(e, "out of memory"), strings.Contains(e, "oom"), strings.Contains(e, "cuda out of memory"):
		return "oom", nil
	case strings.Contains(e, "connection refused"), strings.Contains(e, "dial tcp"), strings.Contains(e, "no route to host"):
		return "node_down", nil
	case strings.Contains(e, "context deadline exceeded"), strings.Contains(e, "timeout"):
		return "timeout", nil
	case strings.Contains(e, "missing"), strings.Contains(e, "not found"):
		return "bad_workflow", nil
	default:
		return "generic", nil
	}
}

func (a *SchedulerActivities) CallbackActivity(ctx context.Context, taskID string, result types.PromptResult, callbackURL string) error {
	// placeholder hook; replace with your HTTP callback or MQ publish.
	_ = ctx
	_ = callbackURL
	fmt.Printf("callback task=%s ", taskID)
	b, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		fmt.Printf("marshal PromptResult err: %v\n", err)
	}
	fmt.Println(string(b))
	return nil
}

func (a *SchedulerActivities) MarkTaskRunningActivity(
	ctx context.Context,
	taskID string,
	nodeID string,
) error {
	return a.TaskRepo.MarkRunning(ctx, taskID, nodeID)
}

func (a *SchedulerActivities) MarkTaskSuccessActivity(
	ctx context.Context,
	taskID string,
	nodeID string,
) error {
	return a.TaskRepo.MarkSuccess(ctx, taskID, nodeID)
}

func (a *SchedulerActivities) MarkTaskFailedActivity(
	ctx context.Context,
	taskID string,
	errCode string,
	errMsg string,
) error {
	const defaultMaxAttempt = 3

	final := false
	attemptNo := 1
	maxAttempt := defaultMaxAttempt

	task, err := a.TaskRepo.GetByTaskID(ctx, taskID)
	if err != nil {
		// 查不到任务时，保守处理为最终失败，避免无限重试
		final = true
		return a.TaskRepo.MarkDispatchFailed(
			ctx,
			taskID,
			errCode,
			cut(errMsg, 900),
			time.Now().Add(time.Minute),
			attemptNo,
			final,
		)
	}

	if task.ScheduleAttempt > 0 {
		attemptNo = task.ScheduleAttempt + 1
	}
	if task.MaxScheduleAttempt > 0 {
		maxAttempt = task.MaxScheduleAttempt
	}

	if attemptNo >= maxAttempt {
		final = true
	}

	nextRetryAt := time.Now().Add(backoffDuration(attemptNo))

	return a.TaskRepo.MarkDispatchFailed(
		ctx,
		taskID,
		errCode,
		cut(errMsg, 900),
		nextRetryAt,
		attemptNo,
		final,
	)
}

func backoffDuration(attempt int) time.Duration {
	switch {
	case attempt <= 1:
		return 30 * time.Second
	case attempt == 2:
		return 1 * time.Minute
	case attempt == 3:
		return 3 * time.Minute
	case attempt <= 5:
		return 5 * time.Minute
	default:
		return 10 * time.Minute
	}
}

func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
