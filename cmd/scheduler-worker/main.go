package main

import (
	"log"

	"comfy-temporal-scheduler/internal/activities"
	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/registry"
	"comfy-temporal-scheduler/internal/workflows"
	"github.com/redis/go-redis/v9"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	cfg := config.Load()
	rdb := redis.NewClient(&redis.Options{Addr: cfg.Redis.Addr, Password: cfg.Redis.Password, DB: cfg.Redis.DB})
	reg := registry.NewRedisRegistry(rdb, cfg.Redis.Prefix)

	c, err := client.Dial(client.Options{HostPort: cfg.Temporal.HostPort, Namespace: cfg.Temporal.Namespace})
	if err != nil {
		log.Fatalf("create temporal client: %v", err)
	}
	defer c.Close()

	w := worker.New(c, cfg.Scheduler.TaskQueue, worker.Options{})
	sa := &activities.SchedulerActivities{Registry: reg}
	w.RegisterWorkflow(workflows.DispatchComfyTaskWorkflow)
	w.RegisterActivity(sa)

	log.Printf("scheduler worker polling task queue=%s", cfg.Scheduler.TaskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("run worker: %v", err)
	}
}
