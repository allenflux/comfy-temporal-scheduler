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

	for !stopped {
		selector := workflow.NewSelector(ctx)

		selector.AddReceive(stopCh, func(c workflow.ReceiveChannel, more bool) {
			var reason string
			c.Receive(ctx, &reason)
			logger.Info("keep node lease workflow received stop signal",
				"node_id", nodeID,
				"task_id", taskID,
				"reason", reason,
			)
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
				logger.Error("renew node lease activity failed",
					"node_id", nodeID,
					"task_id", taskID,
					"ttl", ttl,
					"renew_every", renewEvery,
					"err", err,
				)
				return
			}

			if renewed {
				logger.Info("node lease renewed",
					"node_id", nodeID,
					"task_id", taskID,
					"ttl", ttl,
					"renew_every", renewEvery,
				)
			} else {
				logger.Info("node lease not renewed",
					"node_id", nodeID,
					"task_id", taskID,
					"ttl", ttl,
					"renew_every", renewEvery,
				)
			}
		})

		selector.Select(ctx)
	}

	logger.Info("keep node lease workflow stopped",
		"node_id", nodeID,
		"task_id", taskID,
	)
	return nil
}
