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
	Client *comfy.Client
}

func (a *NodeActivities) RunPromptOnNodeActivity(ctx context.Context, task types.ComfyTask, node types.NodeInfo) (types.PromptResult, error) {
	start := time.Now()
	promptID, clientID, err := a.Client.QueuePrompt(ctx, task.WorkflowJSON, task.TaskID)
	if err != nil {
		return types.PromptResult{}, fmt.Errorf("queue prompt failed: %w", err)
	}

	if err := a.Client.WaitPrompt(ctx, promptID, clientID, func(status string) {
		activity.RecordHeartbeat(ctx, status)
	}); err != nil {
		return types.PromptResult{}, fmt.Errorf("wait prompt failed: %w", err)
	}

	//resultURL, history, err := a.Client.GetResultURL(ctx, promptID)
	outputs, history, err := a.Client.GetResultOutputs(ctx, promptID)
	if err != nil {
		return types.PromptResult{}, fmt.Errorf("get result failed: %w", err)
	}

	return types.PromptResult{
		PromptID: promptID,
		NodeID:   node.NodeID,
		//ResultURL:     resultURL,
		Outputs:       outputs,
		History:       history,
		Status:        "completed",
		CompletedAt:   time.Now(),
		ExecutionTime: time.Since(start),
	}, nil
}
