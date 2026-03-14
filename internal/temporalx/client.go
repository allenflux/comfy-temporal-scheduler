package temporalx

import (
	"context"

	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/types"
	"comfy-temporal-scheduler/internal/workflows"

	"go.temporal.io/sdk/client"
)

type Client struct {
	raw client.Client
	cfg config.Config
}

func NewClient(cfg config.Config) (*Client, error) {
	c, err := client.Dial(client.Options{
		HostPort:  cfg.Temporal.HostPort,
		Namespace: cfg.Temporal.Namespace,
		Logger:    &StdLogger{},
	})
	if err != nil {
		return nil, err
	}
	return &Client{raw: c, cfg: cfg}, nil
}

func (c *Client) Close() {
	c.raw.Close()
}

func (c *Client) StartDispatchWorkflow(ctx context.Context, task types.ComfyTask) (string, string, error) {
	we, err := c.raw.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        "comfy-" + task.TaskID,
		TaskQueue: c.cfg.Scheduler.TaskQueue,
	}, workflows.DispatchComfyTaskWorkflow, task)
	if err != nil {
		return "", "", err
	}
	return we.GetID(), we.GetRunID(), nil
}
