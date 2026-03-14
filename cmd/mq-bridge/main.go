package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/types"
	"comfy-temporal-scheduler/internal/workflows"

	"go.temporal.io/sdk/client"
)

func main() {
	cfg := config.Load()
	c, err := client.Dial(client.Options{HostPort: cfg.Temporal.HostPort, Namespace: cfg.Temporal.Namespace})
	if err != nil {
		log.Fatalf("create temporal client: %v", err)
	}
	defer c.Close()

	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := scanner.Bytes()
		var task types.ComfyTask
		if err := json.Unmarshal(line, &task); err != nil {
			log.Printf("skip invalid task json: %v", err)
			continue
		}
		if task.TaskID == "" {
			task.TaskID = fmt.Sprintf("task-%d", time.Now().UnixNano())
		}
		if task.CreatedAt.IsZero() {
			task.CreatedAt = time.Now()
		}
		we, err := c.ExecuteWorkflow(context.Background(), client.StartWorkflowOptions{
			ID:        "comfy-" + task.TaskID,
			TaskQueue: cfg.Scheduler.TaskQueue,
		}, workflows.DispatchComfyTaskWorkflow, task)
		if err != nil {
			log.Printf("start workflow failed task=%s err=%v", task.TaskID, err)
			continue
		}
		log.Printf("started workflow task=%s workflow_id=%s run_id=%s", task.TaskID, we.GetID(), we.GetRunID())
		var result types.PromptResult
		err = we.Get(context.Background(), &result)
		if err != nil {
			log.Printf("get result failed task=%s err=%v", task.TaskID, err)
		}
		b, _ := json.MarshalIndent(result.OutputItems, "", "  ")
		fmt.Println("workflow result:")
		fmt.Println(string(b))
	}
	if err := scanner.Err(); err != nil {
		log.Fatalf("scanner err: %v", err)
	}
}
