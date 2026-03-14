package main

import (
	"comfy-temporal-scheduler/internal/repo"
	"comfy-temporal-scheduler/internal/storage/internals3"
	"comfy-temporal-scheduler/internal/temporalx"
	"log"
	"net/http"
	"time"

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

	c, err := client.Dial(client.Options{HostPort: cfg.Temporal.HostPort, Namespace: cfg.Temporal.Namespace, Logger: &temporalx.StdLogger{}})
	if err != nil {
		log.Fatalf("create temporal client: %v", err)
	}
	defer c.Close()

	db, err := repo.NewDB(cfg.MySQL)
	if err != nil {
		log.Fatalf("init gorm db failed: %v", err)
	}
	taskRepo := repo.NewTaskRepo(db)
	uploader, err := internals3.NewUploader(cfg.InternalS3)
	if err != nil {
		log.Fatalf("init internals3 uploader failed: %v", err)
	}

	w := worker.New(c, cfg.Scheduler.TaskQueue, worker.Options{})
	sa := &activities.SchedulerActivities{
		Registry: reg,
		TaskRepo: taskRepo,
		HTTPClient: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 20,
				IdleConnTimeout:     90 * time.Second,
			}},
		Uploader: uploader,
	}
	w.RegisterWorkflow(workflows.DispatchComfyTaskWorkflow)
	w.RegisterActivity(sa)

	log.Printf("scheduler worker polling task queue=%s", cfg.Scheduler.TaskQueue)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("run worker: %v", err)
	}
}
