package activities

import (
	"context"
	"fmt"
	"time"

	"comfy-temporal-scheduler/internal/comfy"
	"comfy-temporal-scheduler/internal/types"

	"go.temporal.io/sdk/activity"
)

type NodeActivities struct {
	Client      *comfy.Client
	StateReader ComfyStateReader
}

func (a *NodeActivities) RunPromptOnNodeActivity(ctx context.Context, task types.ComfyTask, node types.NodeInfo) (types.PromptResult, error) {
	start := time.Now()

	startEpoch := node.ComfyEpoch
	if a.StateReader != nil {
		cur := a.StateReader.CurrentEpoch()
		if cur > 0 {
			startEpoch = cur
		}
		if !a.StateReader.IsHealthy() {
			return types.PromptResult{}, fmt.Errorf("comfy not healthy before queue prompt: %s", a.StateReader.LastError())
		}
	}

	checkEpochChanged := func(stage string) error {
		if a.StateReader == nil {
			return nil
		}
		cur := a.StateReader.CurrentEpoch()
		if cur > 0 && startEpoch > 0 && cur != startEpoch {
			return fmt.Errorf("comfy epoch changed during %s: start=%d current=%d", stage, startEpoch, cur)
		}
		if !a.StateReader.IsHealthy() {
			return fmt.Errorf("comfy unhealthy during %s: %s", stage, a.StateReader.LastError())
		}
		return nil
	}

	if err := checkEpochChanged("before_queue"); err != nil {
		return types.PromptResult{}, err
	}

	promptID, clientID, err := a.Client.QueuePrompt(ctx, task.WorkflowJSON, task.TaskID)
	if err != nil {
		if epochErr := checkEpochChanged("queue_prompt_failed"); epochErr != nil {
			return types.PromptResult{}, epochErr
		}
		return types.PromptResult{}, fmt.Errorf("queue prompt failed: %w", err)
	}

	if err := checkEpochChanged("after_queue"); err != nil {
		return types.PromptResult{}, err
	}

	if err := a.Client.WaitPrompt(ctx, promptID, clientID, func(status string) {
		activity.RecordHeartbeat(ctx, status)
	}); err != nil {
		if epochErr := checkEpochChanged("wait_prompt_failed"); epochErr != nil {
			return types.PromptResult{}, epochErr
		}
		return types.PromptResult{}, fmt.Errorf("wait prompt failed: %w", err)
	}

	if err := checkEpochChanged("after_wait"); err != nil {
		return types.PromptResult{}, err
	}

	items, history, err := a.Client.GetResultOutputs(ctx, promptID)
	if err != nil {
		if epochErr := checkEpochChanged("get_result_failed"); epochErr != nil {
			return types.PromptResult{}, epochErr
		}
		return types.PromptResult{}, fmt.Errorf("get result failed: %w", err)
	}

	if err := checkEpochChanged("after_get_result"); err != nil {
		return types.PromptResult{}, err
	}

	return types.PromptResult{
		PromptID:      promptID,
		NodeID:        node.NodeID,
		WorkflowType:  task.WorkflowType,
		OutputItems:   items,
		History:       history,
		Status:        "completed",
		CompletedAt:   time.Now(),
		ExecutionTime: time.Since(start),
	}, nil
}

type ComfyStateReader interface {
	CurrentEpoch() int64
	IsHealthy() bool
	LastError() string
}
