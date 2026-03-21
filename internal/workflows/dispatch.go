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

	if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).ValidateTaskActivity, task).Get(ctx, nil); err != nil {
		return types.PromptResult{}, err
	}

	var estimated types.ComfyTask
	if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).EstimateResourcesActivity, task).Get(ctx, &estimated); err != nil {
		return types.PromptResult{}, err
	}

	tried := map[string]bool{}
	maxAttempts := estimated.MaxNodeAttempts
	if maxAttempts <= 0 {
		maxAttempts = 3
	}

	for i := 0; i < maxAttempts; i++ {
		var node types.NodeInfo
		if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).PickNodeActivity, estimated, tried).Get(ctx, &node); err != nil {
			// pick node error
			_ = workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkTaskFailedActivity, estimated.TaskID, "PickNodeActivityErr", err.Error()).Get(ctx, nil)
			return types.PromptResult{}, err
		}

		logger.Info("dispatching task", "task_id", estimated.TaskID, "node_id", node.NodeID, "queue", node.TaskQueue)
		_ = workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkTaskRunningActivity, estimated.TaskID, node.NodeID).Get(ctx, nil)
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
			_ = workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkNodeSuccessActivity, node.NodeID).Get(ctx, nil)
			_ = workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).PersistResultActivity, estimated.TaskID, result).Get(ctx, nil)
			if estimated.CallbackURL != "" {
				callBackErr := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).CallbackActivity, estimated.TaskID, result, estimated.CallbackURL).Get(ctx, nil)
				if callBackErr != nil {
					logger.Error("call Back Error " + callBackErr.Error())
				}
			}
			_ = workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkTaskSuccessActivity, estimated.TaskID, node.NodeID).Get(ctx, nil)
			return result, nil
		}

		tried[node.NodeID] = true
		var class string
		_ = workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).ClassifyErrorActivity, runErr.Error()).Get(ctx, &class)
		_ = workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkNodeFailureActivity, node.NodeID, class).Get(ctx, nil)
		_ = workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkTaskFailedActivity, estimated.TaskID, "RunPromptOnNodeActivityErr", runErr.Error()).Get(ctx, nil)

		if class == "bad_workflow" {
			return types.PromptResult{}, temporal.NewNonRetryableApplicationError(fmt.Sprintf("task failed permanently on node %s: %v", node.NodeID, runErr), "BAD_WORKFLOW", nil)
		}
	}

	return types.PromptResult{}, temporal.NewNonRetryableApplicationError("no usable node left after retries", "NO_NODE_LEFT", nil)
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
