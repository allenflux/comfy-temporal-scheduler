package workflows

import (
	"comfy-temporal-scheduler/internal/activities"
	common_consts "comfy-temporal-scheduler/internal/common-consts"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

func KeepNodeLeaseWorkflow(ctx workflow.Context, nodeID, taskID string, ttl time.Duration, renewEvery time.Duration) error {
	logger := workflow.GetLogger(ctx)

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    1 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    10 * time.Second,
			MaximumAttempts:    5,
		},
	})

	stopCh := workflow.GetSignalChannel(ctx, common_consts.LeaseKeeperSignalStop)
	stopped := false
	stopReason := ""
	renewFailedCount := 0

	for !stopped {
		selector := workflow.NewSelector(ctx)

		selector.AddReceive(ctx.Done(), func(c workflow.ReceiveChannel, more bool) {
			var cancelErr error
			c.Receive(ctx, &cancelErr)
			logger.Info("keep node lease workflow context canceled",
				"node_id", nodeID,
				"task_id", taskID,
				"err", cancelErr,
			)
			stopReason = "context_canceled"
			stopped = true
		})

		selector.AddReceive(stopCh, func(c workflow.ReceiveChannel, more bool) {
			var reason string
			c.Receive(ctx, &reason)
			logger.Info("keep node lease workflow received stop signal",
				"node_id", nodeID,
				"task_id", taskID,
				"reason", reason,
			)
			stopReason = "stop_signal"
			stopped = true
		})

		timerF := workflow.NewTimer(ctx, renewEvery)
		selector.AddFuture(timerF, func(f workflow.Future) {
			var renewed bool
			err := workflow.ExecuteActivity(
				ctx,
				(*activities.SchedulerActivities).RenewNodeLeaseActivity,
				nodeID,
				taskID,
				ttl,
			).Get(ctx, &renewed)
			if err != nil {
				renewFailedCount++
				logger.Error("renew node lease activity failed",
					"node_id", nodeID,
					"task_id", taskID,
					"ttl", ttl,
					"renew_every", renewEvery,
					"renew_failed_count", renewFailedCount,
					"err", err,
				)
				if renewFailedCount >= 3 {
					logger.Error("keep node lease workflow stopped after renew failures",
						"node_id", nodeID,
						"task_id", taskID,
						"renew_failed_count", renewFailedCount,
					)
					stopReason = "renew_failed"
					stopped = true
				}
				return
			}

			renewFailedCount = 0
			if renewed {
				logger.Info("node lease renewed",
					"node_id", nodeID,
					"task_id", taskID,
					"ttl", ttl,
					"renew_every", renewEvery,
				)
			} else {
				logger.Info("node lease not renewed, stopping lease keeper",
					"node_id", nodeID,
					"task_id", taskID,
					"ttl", ttl,
					"renew_every", renewEvery,
				)
				stopReason = "lease_not_renewed"
				stopped = true
			}
		})

		selector.Select(ctx)
	}

	logger.Info("keep node lease workflow stopped",
		"node_id", nodeID,
		"task_id", taskID,
		"reason", stopReason,
	)
	return nil
}
