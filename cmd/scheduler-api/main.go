package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"

	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/repo"
	"comfy-temporal-scheduler/internal/server"
	"comfy-temporal-scheduler/internal/service"
)

func main() {
	cfg := config.Load()

	db, err := repo.NewDB(cfg.MySQL)
	if err != nil {
		log.Fatalf("init gorm db failed: %v", err)
	}

	taskRepo := repo.NewTaskRepo(db)
	taskSvc := service.NewTaskService(taskRepo)

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	srv := server.NewHTTPServer(cfg, taskSvc)

	go func() {
		<-rootCtx.Done()

		ctx, cancel := context.WithTimeout(context.Background(), cfg.APIService.ShutdownTimeout)
		defer cancel()

		_ = srv.Shutdown(ctx)
	}()

	log.Printf("scheduler api listening on %s", cfg.APIService.Addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("http server failed: %v", err)
	}
}
