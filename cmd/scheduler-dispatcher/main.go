package main

import (
	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/dispatcher"
	"comfy-temporal-scheduler/internal/repo"
	"comfy-temporal-scheduler/internal/service"
	"comfy-temporal-scheduler/internal/temporalx"
	"context"
	"log"
	"os/signal"
	"syscall"
)

func main() {
	cfg := config.Load()

	db, err := repo.NewDB(cfg.MySQL)
	if err != nil {
		log.Fatalf("init gorm db failed: %v", err)
	}

	tc, err := temporalx.NewClient(cfg)
	if err != nil {
		log.Fatalf("init temporal client failed: %v", err)
	}
	defer tc.Close()

	taskRepo := repo.NewTaskRepo(db)
	schedulerSvc := service.NewSchedulerService(taskRepo, tc, cfg)

	disp := dispatcher.NewLoop(
		schedulerSvc,
		cfg.Dispatcher.DispatcherInterval,
		cfg.Dispatcher.DispatcherBatchSize,
	)

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("scheduler dispatcher started")
	disp.Start(rootCtx)
}
