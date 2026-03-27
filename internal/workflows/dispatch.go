package workflows

import (
	"fmt"
	"time"

	"comfy-temporal-scheduler/internal/activities"
	"comfy-temporal-scheduler/internal/types"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

func DispatchComfyTaskWorkflow(ctx workflow.Context, task types.ComfyTask) (types.PromptResult, error) {
	logger := workflow.GetLogger(ctx)

	baseAO := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    10 * time.Second,
			MaximumAttempts:    3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, baseAO)

	markFinalFailure := func(taskID, code, message string) {
		if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkTaskFailedActivity, taskID, code, message).Get(ctx, nil); err != nil {
			logger.Error("mark task failed error", "task_id", taskID, "code", code, "err", err)
		}
	}

	if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).ValidateTaskActivity, task).Get(ctx, nil); err != nil {
		logger.Error("validate task failed", "task_id", task.TaskID, "err", err)
		markFinalFailure(task.TaskID, "VALIDATE_TASK_ERR", err.Error())
		return types.PromptResult{}, err
	}

	var estimated types.ComfyTask
	if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).EstimateResourcesActivity, task).Get(ctx, &estimated); err != nil {
		logger.Error("estimate resources failed", "task_id", task.TaskID, "err", err)
		markFinalFailure(task.TaskID, "ESTIMATE_RESOURCES_ERR", err.Error())
		return types.PromptResult{}, err
	}

	tried := map[string]bool{}
	maxAttempts := estimated.MaxNodeAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}

	var lastErr error
	lastErrCode := "NO_NODE_LEFT"

	for i := 0; i < maxAttempts; i++ {
		var node types.NodeInfo
		pickErr := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).PickNodeActivity, estimated, tried).Get(ctx, &node)
		if pickErr != nil {
			lastErr = pickErr
			lastErrCode = "PICK_NODE_ERR"
			logger.Error("pick node failed", "task_id", estimated.TaskID, "attempt", i+1, "max_attempts", maxAttempts, "err", pickErr)
			continue
		}

		logger.Info("dispatching task", "task_id", estimated.TaskID, "node_id", node.NodeID, "queue", node.TaskQueue, "attempt", i+1, "max_attempts", maxAttempts)
		if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkTaskRunningActivity, estimated.TaskID, node.NodeID).Get(ctx, nil); err != nil {
			logger.Error("mark task running failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
		}

		nodeAO := workflow.ActivityOptions{
			TaskQueue:              node.TaskQueue,
			ScheduleToCloseTimeout: time.Duration(max(estimated.EstimatedSeconds, 300)+600) * time.Second,
			StartToCloseTimeout:    time.Duration(max(estimated.EstimatedSeconds, 300)+300) * time.Second,
			HeartbeatTimeout:       45 * time.Second,
			RetryPolicy:            &temporal.RetryPolicy{MaximumAttempts: 1},
		}
		nodeCtx := workflow.WithActivityOptions(ctx, nodeAO)

		var result types.PromptResult
		runErr := workflow.ExecuteActivity(nodeCtx, (*activities.NodeActivities).RunPromptOnNodeActivity, estimated, node).Get(nodeCtx, &result)
		if runErr == nil {
			if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkNodeSuccessActivity, node.NodeID).Get(ctx, nil); err != nil {
				logger.Error("mark node success failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
			}
			if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).PersistResultActivity, estimated.TaskID, result).Get(ctx, nil); err != nil {
				logger.Error("persist result failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
			}
			if estimated.CallbackURL != "" {
				if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).CallbackActivity, estimated.TaskID, result, estimated.CallbackURL).Get(ctx, nil); err != nil {
					logger.Error("callback failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "callback_url", estimated.CallbackURL, "err", err)
				}
			}
			if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkTaskSuccessActivity, estimated.TaskID, node.NodeID).Get(ctx, nil); err != nil {
				logger.Error("mark task success failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
			}
			if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).SetNodeWarmModelsActivity, node.NodeID, estimated).Get(ctx, nil); err != nil {
				logger.Error("set warm models failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
			}
			return result, nil
		}

		tried[node.NodeID] = true
		lastErr = runErr
		lastErrCode = "RUN_PROMPT_ERR"

		var class string
		if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).ClassifyErrorActivity, runErr.Error()).Get(ctx, &class); err != nil {
			logger.Error("classify error failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
			class = "unknown"
		}
		if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkNodeFailureActivity, node.NodeID, class).Get(ctx, nil); err != nil {
			logger.Error("mark node failure failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "class", class, "err", err)
		}

		logger.Error("run prompt on node failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "class", class, "attempt", i+1, "max_attempts", maxAttempts, "err", runErr)

		if class == "bad_workflow" {
			markFinalFailure(estimated.TaskID, "BAD_WORKFLOW", runErr.Error())
			return types.PromptResult{}, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("task failed permanently on node %s: %v", node.NodeID, runErr),
				"BAD_WORKFLOW",
				nil,
			)
		}
	}

	finalMessage := "no usable node left after retries"
	if lastErr != nil {
		finalMessage = lastErr.Error()
	}
	markFinalFailure(estimated.TaskID, lastErrCode, finalMessage)
	return types.PromptResult{}, temporal.NewNonRetryableApplicationError(finalMessage, lastErrCode, nil)
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
