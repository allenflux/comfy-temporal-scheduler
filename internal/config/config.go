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
	NodeID               string
	TaskQueue            string
	ComfyBaseURL         string
	ComfyInternalBaseURL string
	Models               []string
	CustomNodes          []string
	GPUType              string
	MaxConcurrency       int
	TotalVRAMMB          int
	VRAMSafetyRatio      float64
	HeartbeatEvery       time.Duration
	PollInterval         time.Duration
	HistoryTimeout       time.Duration
}

type MQBridgeConfig struct {
	TaskQueue string
}

type APIServiceConfig struct {
	Addr            string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	ShutdownTimeout time.Duration
	MaxBodyBytes    int64
}

type DispatcherConfig struct {
	DispatcherBatchSize int
	DispatcherInterval  time.Duration
}

type DBConfig struct {
	Driver          string
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
}

type InternalS3Config struct {
	Endpoint         string
	AccessKey        string
	SecretKey        string
	Bucket           string
	PublicBaseURL    string
	HealthCheckEvery time.Duration
}

type Config struct {
	Temporal   TemporalConfig
	Redis      RedisConfig
	Scheduler  SchedulerConfig
	NodeAgent  NodeAgentConfig
	MQBridge   MQBridgeConfig
	APIService APIServiceConfig
	Dispatcher DispatcherConfig
	DB         DBConfig
	InternalS3 InternalS3Config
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
			NodeID:               getenv("NODE_ID", hostnameFallback()),
			TaskQueue:            getenv("NODE_TASK_QUEUE", ""),
			ComfyBaseURL:         strings.TrimRight(getenv("COMFY_BASE_URL", "http://127.0.0.1:8188"), "/"),
			ComfyInternalBaseURL: strings.TrimRight(getenv("COMFY_INTERNAL_BASE_URL", getenv("COMFY_BASE_URL", "http://127.0.0.1:8188")), "/"),
			Models:               csvList(getenv("NODE_MODELS", "")),
			CustomNodes:          csvList(getenv("NODE_CUSTOM_NODES", "")),
			GPUType:              getenv("NODE_GPU_TYPE", "unknown"),
			MaxConcurrency:       atoi(getenv("NODE_MAX_CONCURRENCY", "1"), 1),
			TotalVRAMMB:          atoi(getenv("NODE_TOTAL_VRAM_MB", "24576"), 24576),
			VRAMSafetyRatio:      atof(getenv("NODE_VRAM_SAFETY_RATIO", "1.30"), 1.30),
			HeartbeatEvery:       duration(getenv("NODE_HEARTBEAT_EVERY", "5s"), 5*time.Second),
			PollInterval:         duration(getenv("COMFY_POLL_INTERVAL", "3s"), 3*time.Second),
			HistoryTimeout:       duration(getenv("COMFY_HISTORY_TIMEOUT", "2h"), 2*time.Hour),
		},
		MQBridge: MQBridgeConfig{
			TaskQueue: getenv("MQ_BRIDGE_TASK_QUEUE", "mq.bridge"),
		},
		APIService: APIServiceConfig{
			Addr:            getenv("API_ADDR", ":8080"),
			ReadTimeout:     duration(getenv("API_READ_TIMEOUT", "10s"), 10*time.Second),
			WriteTimeout:    duration(getenv("API_WRITE_TIMEOUT", "30s"), 30*time.Second),
			IdleTimeout:     duration(getenv("API_IDLE_TIMEOUT", "60s"), 60*time.Second),
			ShutdownTimeout: duration(getenv("API_SHUTDOWN_TIMEOUT", "10s"), 10*time.Second),
			MaxBodyBytes:    int64(atoi(getenv("API_MAX_BODY_MB", "10"), 10)) * 1024 * 1024,
		},
		Dispatcher: DispatcherConfig{
			DispatcherBatchSize: atoi(getenv("DISPATCHER_BATCH_SIZE", "100"), 100),
			DispatcherInterval:  duration(getenv("DISPATCHER_INTERVAL", "1s"), 1*time.Second),
		},
		DB: DBConfig{
			Driver:          getenv("DB_DRIVER", "mysql"),
			DSN:             getenv("DSN", "root:123456@tcp(127.0.0.1:3306)/scheduler?parseTime=true&charset=utf8mb4&loc=Local"),
			MaxOpenConns:    atoi(getenv("MAX_OPEN_CONNS", "100"), 100),
			MaxIdleConns:    atoi(getenv("MAX_IDLE_CONNS", "20"), 20),
			ConnMaxLifetime: duration(getenv("CONN_MAX_LIFETIME", "30m"), 30*time.Minute),
		},
		InternalS3: InternalS3Config{
			Endpoint:         getenv("INTERNAL_S3_ENDPOINT", "http://116.50.46.150:9000/"),
			AccessKey:        getenv("INTERNAL_S3_ACCESS_KEY", "rustfsadmin"),
			SecretKey:        getenv("INTERNAL_S3_SECRET_KEY", "rustfsadmin"),
			Bucket:           getenv("INTERNAL_S3_BUCKET", "scheduler"),
			PublicBaseURL:    getenv("INTERNAL_S3_PUBLIC_BASE_URL", ""),
			HealthCheckEvery: duration(getenv("INTERNAL_S3_HEARTBEAT_EVERY", "5s"), 5*time.Second),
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
