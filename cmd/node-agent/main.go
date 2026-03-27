package main

import (
	common_tools "comfy-temporal-scheduler/internal/common-tools"
	"comfy-temporal-scheduler/internal/temporalx"
	"context"
	"log"
	"os/signal"
	"syscall"
	"time"

	"comfy-temporal-scheduler/internal/activities"
	"comfy-temporal-scheduler/internal/comfy"
	"comfy-temporal-scheduler/internal/config"
	"comfy-temporal-scheduler/internal/registry"
	"comfy-temporal-scheduler/internal/types"

	"github.com/redis/go-redis/v9"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {

	cfg := config.Load()
	taskQueue := cfg.EffectiveNodeTaskQueue()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.Redis.Addr, Password: cfg.Redis.Password, DB: cfg.Redis.DB})
	reg := registry.NewRedisRegistry(rdb, cfg.Redis.Prefix)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	logger := activity.GetLogger(ctx)
	defer stop()

	//cc := comfy.NewClient(cfg.NodeAgent.ComfyBaseURL, cfg.NodeAgent.PollInterval, cfg.NodeAgent.HistoryTimeout)
	cc := comfy.NewClient(cfg.NodeAgent.ComfyInternalBaseURL, cfg.NodeAgent.PollInterval, cfg.NodeAgent.HistoryTimeout)

	go func() {
		ticker := time.NewTicker(cfg.NodeAgent.HeartbeatEvery)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				node := types.NodeInfo{
					NodeID:          cfg.NodeAgent.NodeID,
					TaskQueue:       taskQueue,
					BaseURL:         cfg.NodeAgent.ComfyBaseURL,
					Healthy:         true,
					Models:          cfg.NodeAgent.Models,
					CustomNodes:     cfg.NodeAgent.CustomNodes,
					MaxConcurrency:  cfg.NodeAgent.MaxConcurrency,
					GPUType:         cfg.NodeAgent.GPUType,
					VRAMSafetyRatio: cfg.NodeAgent.VRAMSafetyRatio,
					LastHeartbeatAt: time.Now(),
				}
				// 通过comfy获取gpu状态信息
				gpu, err := cc.ReadFirstGPU(ctx)
				if err == nil {
					node.TotalVRAMMB = gpu.TotalVRAMMB
					node.UsedVRAMMB = gpu.UsedVRAMMB
					node.FreeVRAMMB = gpu.FreeVRAMMB
				} else {
					node.TotalVRAMMB = cfg.NodeAgent.TotalVRAMMB
					node.FreeVRAMMB = cfg.NodeAgent.TotalVRAMMB
				}

				loadedModels, err := cc.GetLoadedModels(ctx)
				if err != nil {
					logger.Error("get loaded models failed",
						"node_id", node.NodeID,
						"base_url", node.BaseURL,
						"err", err,
					)
					loadedModels = nil
				} else {
					logger.Info("get loaded models success",
						"node_id", node.NodeID,
						"base_url", node.BaseURL,
						"loaded_models", loadedModels,
					)
				}
				node.LoadedModels = common_tools.NormalizeStringSlice(loadedModels)

				if err := reg.UpsertNode(ctx, node, 20*time.Second); err != nil {
					log.Printf("registry heartbeat failed: %v", err)
				}
			}
		}
	}()

	c, err := client.Dial(client.Options{HostPort: cfg.Temporal.HostPort, Namespace: cfg.Temporal.Namespace, Logger: &temporalx.StdLogger{}})
	if err != nil {
		log.Fatalf("create temporal client: %v", err)
	}
	defer c.Close()

	//cc := comfy.NewClient(cfg.NodeAgent.ComfyBaseURL, cfg.NodeAgent.PollInterval, cfg.NodeAgent.HistoryTimeout)
	na := &activities.NodeActivities{Client: cc}
	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterActivity(na)

	log.Printf("node-agent node_id=%s polling task queue=%s comfy=%s", cfg.NodeAgent.NodeID, taskQueue, cfg.NodeAgent.ComfyBaseURL)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("run worker: %v", err)
	}
}
