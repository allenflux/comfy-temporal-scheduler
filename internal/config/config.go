package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type TemporalConfig struct {
	HostPort  string
	Namespace string
}

type RedisConfig struct {
	Addr     string
	Password string
	DB       int
	Prefix   string
}

type SchedulerConfig struct {
	TaskQueue string
}

type NodeAgentConfig struct {
	NodeID          string
	TaskQueue       string
	ComfyBaseURL    string
	Models          []string
	CustomNodes     []string
	GPUType         string
	MaxConcurrency  int
	TotalVRAMMB     int
	VRAMSafetyRatio float64
	HeartbeatEvery  time.Duration
	PollInterval    time.Duration
	HistoryTimeout  time.Duration
}

type MQBridgeConfig struct {
	TaskQueue string
}

type Config struct {
	Temporal  TemporalConfig
	Redis     RedisConfig
	Scheduler SchedulerConfig
	NodeAgent NodeAgentConfig
	MQBridge  MQBridgeConfig
}

func Load() Config {
	return Config{
		Temporal: TemporalConfig{
			HostPort:  getenv("TEMPORAL_ADDRESS", "127.0.0.1:7233"),
			Namespace: getenv("TEMPORAL_NAMESPACE", "default"),
		},
		Redis: RedisConfig{
			Addr:     getenv("REDIS_ADDR", "127.0.0.1:6379"),
			Password: os.Getenv("REDIS_PASSWORD"),
			DB:       atoi(getenv("REDIS_DB", "0"), 0),
			Prefix:   getenv("REDIS_PREFIX", "cts"),
		},
		Scheduler: SchedulerConfig{
			TaskQueue: getenv("SCHEDULER_TASK_QUEUE", "comfy.scheduler"),
		},
		NodeAgent: NodeAgentConfig{
			NodeID:          getenv("NODE_ID", hostnameFallback()),
			TaskQueue:       getenv("NODE_TASK_QUEUE", ""),
			ComfyBaseURL:    strings.TrimRight(getenv("COMFY_BASE_URL", "http://127.0.0.1:8188"), "/"),
			Models:          csvList(getenv("NODE_MODELS", "")),
			CustomNodes:     csvList(getenv("NODE_CUSTOM_NODES", "")),
			GPUType:         getenv("NODE_GPU_TYPE", "unknown"),
			MaxConcurrency:  atoi(getenv("NODE_MAX_CONCURRENCY", "1"), 1),
			TotalVRAMMB:     atoi(getenv("NODE_TOTAL_VRAM_MB", "24576"), 24576),
			VRAMSafetyRatio: atof(getenv("NODE_VRAM_SAFETY_RATIO", "1.30"), 1.30),
			HeartbeatEvery:  duration(getenv("NODE_HEARTBEAT_EVERY", "5s"), 5*time.Second),
			PollInterval:    duration(getenv("COMFY_POLL_INTERVAL", "3s"), 3*time.Second),
			HistoryTimeout:  duration(getenv("COMFY_HISTORY_TIMEOUT", "2h"), 2*time.Hour),
		},
		MQBridge: MQBridgeConfig{
			TaskQueue: getenv("MQ_BRIDGE_TASK_QUEUE", "mq.bridge"),
		},
	}
}

func (c Config) EffectiveNodeTaskQueue() string {
	if c.NodeAgent.TaskQueue != "" {
		return c.NodeAgent.TaskQueue
	}
	return fmt.Sprintf("comfy.node.%s", c.NodeAgent.NodeID)
}

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func atoi(s string, d int) int {
	v, err := strconv.Atoi(s)
	if err != nil {
		return d
	}
	return v
}

func atof(s string, d float64) float64 {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return d
	}
	return v
}

func duration(s string, d time.Duration) time.Duration {
	v, err := time.ParseDuration(s)
	if err != nil {
		return d
	}
	return v
}

func csvList(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func hostnameFallback() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "node-unknown"
	}
	return h
}
