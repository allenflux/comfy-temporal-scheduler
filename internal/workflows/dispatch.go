package workflows

import (
	common_consts "comfy-temporal-scheduler/internal/common-consts"
	"errors"
	"fmt"
	"time"

	"comfy-temporal-scheduler/internal/activities"
	"comfy-temporal-scheduler/internal/types"

	enumspb "go.temporal.io/api/enums/v1"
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

		leaseTTL := 90 * time.Second
		var leaseAcquired bool
		leaseErr := workflow.ExecuteActivity(
			ctx,
			(*activities.SchedulerActivities).TryAcquireNodeLeaseActivity,
			node.NodeID,
			estimated.TaskID,
			"dispatcher",
			workflow.GetInfo(ctx).WorkflowExecution.ID,
			workflow.GetInfo(ctx).WorkflowExecution.RunID,
			leaseTTL,
		).Get(ctx, &leaseAcquired)

		if leaseErr != nil {
			lastErr = leaseErr
			lastErrCode = "ACQUIRE_NODE_LEASE_ERR"
			logger.Error("acquire node lease failed",
				"task_id", estimated.TaskID,
				"node_id", node.NodeID,
				"attempt", i+1,
				"max_attempts", maxAttempts,
				"err", leaseErr,
			)
			tried[node.NodeID] = true
			continue
		}

		if !leaseAcquired {
			logger.Info("node lease already taken, skip node",
				"task_id", estimated.TaskID,
				"node_id", node.NodeID,
				"attempt", i+1,
				"max_attempts", maxAttempts,
			)
			tried[node.NodeID] = true
			continue
		}

		logger.Info("dispatching task", "task_id", estimated.TaskID, "node_id", node.NodeID, "queue", node.TaskQueue, "attempt", i+1, "max_attempts", maxAttempts)
		if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkTaskRunningActivity, estimated.TaskID, node.NodeID).Get(ctx, nil); err != nil {
			logger.Error("mark task running failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
		}

		leaseKeeper := fmt.Sprintf("lease-keeper:%s:%s", node.NodeID, estimated.TaskID)
		childOpts := workflow.ChildWorkflowOptions{
			WorkflowID:            leaseKeeper,
			TaskQueue:             common_consts.SchedulerLeaseTaskQueue,
			ParentClosePolicy:     enumspb.PARENT_CLOSE_POLICY_TERMINATE,
			WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		}
		childBaseCtx := workflow.WithChildOptions(ctx, childOpts)
		childCtx, cancelLeaseKeeper := workflow.WithCancel(childBaseCtx)

		leaseFuture := workflow.ExecuteChildWorkflow(
			childCtx,
			KeepNodeLeaseWorkflow,
			node.NodeID,
			estimated.TaskID,
			2*time.Minute,
			30*time.Second,
		)

		if err := leaseFuture.GetChildWorkflowExecution().Get(ctx, nil); err != nil {
			lastErr = err
			lastErrCode = "START_LEASE_KEEPER_ERR"
			logger.Error("start lease keeper failed",
				"task_id", estimated.TaskID,
				"node_id", node.NodeID,
				"err", err,
			)

			cancelLeaseKeeper()

			if releaseErr := workflow.ExecuteActivity(
				ctx,
				(*activities.SchedulerActivities).ReleaseNodeLeaseActivity,
				node.NodeID,
				estimated.TaskID,
			).Get(ctx, nil); releaseErr != nil {
				logger.Error("release node lease after child workflow start failure failed",
					"task_id", estimated.TaskID,
					"node_id", node.NodeID,
					"err", releaseErr,
				)
			}

			tried[node.NodeID] = true
			continue
		}

		nodeAO := workflow.ActivityOptions{
			TaskQueue:              node.TaskQueue,
			ScheduleToCloseTimeout: time.Duration(max(estimated.EstimatedSeconds, 300)+600) * time.Second,
			StartToCloseTimeout:    time.Duration(max(estimated.EstimatedSeconds, 300)+300) * time.Second,
			HeartbeatTimeout:       10 * time.Second,
			WaitForCancellation:    true,
			RetryPolicy:            &temporal.RetryPolicy{MaximumAttempts: 1},
		}
		nodeCtx := workflow.WithActivityOptions(ctx, nodeAO)

		var result types.PromptResult
		runStartedAt := workflow.Now(ctx)
		runErr := workflow.ExecuteActivity(nodeCtx, (*activities.NodeActivities).RunPromptOnNodeActivity, estimated, node).Get(nodeCtx, &result)
		runFinishedAt := workflow.Now(ctx)

		cancelLeaseKeeper()
		if err := workflow.SignalExternalWorkflow(
			ctx,
			leaseKeeper,
			"",
			common_consts.LeaseKeeperSignalStop,
			"task finished",
		).Get(ctx, nil); err != nil {
			logger.Error("signal lease keeper stop failed",
				"task_id", estimated.TaskID,
				"node_id", node.NodeID,
				"lease_keeper", leaseKeeper,
				"err", err,
			)
		}
		if err := leaseFuture.Get(ctx, nil); err != nil {
			var canceledErr *temporal.CanceledError
			if !errors.As(err, &canceledErr) {
				logger.Error("lease keeper exit wait failed",
					"task_id", estimated.TaskID,
					"node_id", node.NodeID,
					"lease_keeper", leaseKeeper,
					"err", err,
				)
			}
		}

		if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).ReleaseNodeLeaseActivity, node.NodeID, estimated.TaskID).Get(ctx, nil); err != nil {
			logger.Error("release node lease failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
		}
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
		//if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).ClassifyErrorActivity, runErr.Error()).Get(ctx, &class); err != nil {
		//	logger.Error("classify error failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
		//	class = "unknown"
		//}
		//if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkNodeFailureActivity, node.NodeID, class).Get(ctx, nil); err != nil {
		//	logger.Error("mark node failure failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "class", class, "err", err)
		//}
		var timeoutErr *temporal.TimeoutError
		if errors.As(runErr, &timeoutErr) {
			switch timeoutErr.TimeoutType() {
			case enumspb.TIMEOUT_TYPE_HEARTBEAT:
				class = "node_heartbeat_timeout"
				lastErrCode = "NODE_HEARTBEAT_TIMEOUT"
			case enumspb.TIMEOUT_TYPE_START_TO_CLOSE:
				class = "node_run_timeout"
				lastErrCode = "NODE_RUN_TIMEOUT"
			case enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE:
				class = "node_schedule_timeout"
				lastErrCode = "NODE_SCHEDULE_TIMEOUT"
			default:
				class = "node_timeout"
				lastErrCode = "NODE_TIMEOUT"
			}
		} else {
			if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).ClassifyErrorActivity, runErr.Error()).Get(ctx, &class); err != nil {
				logger.Error("classify error failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "err", err)
				class = "unknown"
			}
		}

		logger.Error("run prompt on node failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "class", class, "attempt", i+1, "max_attempts", maxAttempts, "run_started_at", runStartedAt, "run_finished_at", runFinishedAt, "run_seconds", runFinishedAt.Sub(runStartedAt).Seconds(), "err", runErr)

		if err := workflow.ExecuteActivity(ctx, (*activities.SchedulerActivities).MarkNodeFailureActivity, node.NodeID, class).Get(ctx, nil); err != nil {
			logger.Error("mark node failure failed", "task_id", estimated.TaskID, "node_id", node.NodeID, "class", class, "err", err)
		}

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
