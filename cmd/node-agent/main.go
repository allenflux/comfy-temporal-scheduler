package main

import (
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
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

type localComfyState struct {
	healthy     bool
	epoch       int64
	lastOKAt    time.Time
	lastErr     string
	lastFailAt  time.Time
	initialized bool
}

func (s *localComfyState) markSuccess() {
	now := time.Now()
	if !s.initialized {
		s.initialized = true
		s.healthy = true
		s.epoch = 1
		s.lastOKAt = now
		s.lastErr = ""
		return
	}

	// 从失败恢复到成功，视为 Comfy 进入了新一代
	if !s.healthy {
		s.epoch++
	}
	s.healthy = true
	s.lastOKAt = now
	s.lastErr = ""
}

func (s *localComfyState) markFailure(err error) {
	now := time.Now()
	if !s.initialized {
		s.initialized = true
		s.healthy = false
		s.epoch = 1
	} else {
		s.healthy = false
	}
	s.lastFailAt = now
	if err != nil {
		s.lastErr = err.Error()
	}
}

func (s *localComfyState) CurrentEpoch() int64 {
	return s.epoch
}

func (s *localComfyState) IsHealthy() bool {
	return s.healthy
}

func (s *localComfyState) LastError() string {
	return s.lastErr
}

func main() {

	cfg := config.Load()
	taskQueue := cfg.EffectiveNodeTaskQueue()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.Redis.Addr, Password: cfg.Redis.Password, DB: cfg.Redis.DB})
	reg := registry.NewRedisRegistry(rdb, cfg.Redis.Prefix)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	//logger := activity.GetLogger(ctx)
	defer stop()

	cc := comfy.NewClient(cfg.NodeAgent.ComfyInternalBaseURL, cfg.NodeAgent.PollInterval, cfg.NodeAgent.HistoryTimeout)
	state := &localComfyState{}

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
					Models:          cfg.NodeAgent.Models,
					CustomNodes:     cfg.NodeAgent.CustomNodes,
					MaxConcurrency:  cfg.NodeAgent.MaxConcurrency,
					GPUType:         cfg.NodeAgent.GPUType,
					VRAMSafetyRatio: cfg.NodeAgent.VRAMSafetyRatio,
					LastHeartbeatAt: time.Now(),
				}

				gpu, err := cc.ReadFirstGPU(ctx)
				if err == nil {
					state.markSuccess()

					node.Healthy = true
					node.ComfyHealthy = true
					node.TotalVRAMMB = gpu.TotalVRAMMB
					node.UsedVRAMMB = gpu.UsedVRAMMB
					node.FreeVRAMMB = gpu.FreeVRAMMB
				} else {
					state.markFailure(err)

					node.Healthy = false
					node.ComfyHealthy = false
					node.TotalVRAMMB = cfg.NodeAgent.TotalVRAMMB
					node.UsedVRAMMB = 0
					node.FreeVRAMMB = 0
				}

				node.ComfyEpoch = state.epoch
				node.ComfyLastOKAt = state.lastOKAt
				node.ComfyLastError = state.lastErr

				node.WarmModels, err = reg.GetNodeWarmModels(ctx, node.NodeID)
				log.Printf("Info getting node warm models: %v", node.WarmModels)
				if err != nil {
					log.Printf("Error getting node warm models: %v", err)
					node.WarmModels = nil
				}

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

	na := &activities.NodeActivities{
		Client:      cc,
		StateReader: state,
	}
	w := worker.New(c, taskQueue, worker.Options{})
	w.RegisterActivity(na)

	log.Printf("node-agent node_id=%s polling task queue=%s comfy=%s", cfg.NodeAgent.NodeID, taskQueue, cfg.NodeAgent.ComfyBaseURL)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("run worker: %v", err)
	}
}
