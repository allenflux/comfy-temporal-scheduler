package types

import "time"

type ComfyTask struct {
	TaskID             string            `json:"task_id"`
	WorkflowType       string            `json:"workflow_type"`
	WorkflowJSON       map[string]any    `json:"workflow_json"`
	Input              map[string]any    `json:"input,omitempty"`
	RequiredModels     []string          `json:"required_models,omitempty"`
	RequiredNodes      []string          `json:"required_nodes,omitempty"`
	EstimatedVRAMMB    int               `json:"estimated_vram_mb,omitempty"`
	EstimatedSeconds   int               `json:"estimated_seconds,omitempty"`
	Priority           int               `json:"priority,omitempty"`
	CallbackURL        string            `json:"callback_url,omitempty"`
	Metadata           map[string]string `json:"metadata,omitempty"`
	MaxNodeAttempts    int               `json:"max_node_attempts,omitempty"`
	AllowCPUFallback   bool              `json:"allow_cpu_fallback,omitempty"`
	ResultBucketPrefix string            `json:"result_bucket_prefix,omitempty"`
	CreatedAt          time.Time         `json:"created_at,omitempty"`
}

type CreateTaskResp struct {
	TaskID string `json:"task_id"`
	Status string `json:"status"`
}

type NodeInfo struct {
	NodeID             string    `json:"node_id"`
	TaskQueue          string    `json:"task_queue"`
	BaseURL            string    `json:"base_url"`
	Healthy            bool      `json:"healthy"`
	Models             []string  `json:"models,omitempty"`
	CustomNodes        []string  `json:"custom_nodes,omitempty"`
	WarmModels         []string  `json:"warm_models,omitempty"`
	TotalVRAMMB        int       `json:"total_vram_mb"`
	UsedVRAMMB         int       `json:"used_vram_mb"`
	FreeVRAMMB         int       `json:"free_vram_mb"`
	MaxConcurrency     int       `json:"max_concurrency"`
	RunningTasks       int       `json:"running_tasks"`
	RecentOOMCount     int       `json:"recent_oom_count"`
	RecentErrorCount   int       `json:"recent_error_count"`
	CooldownUntil      time.Time `json:"cooldown_until"`
	LastHeartbeatAt    time.Time `json:"last_heartbeat_at"`
	GPUType            string    `json:"gpu_type,omitempty"`
	VRAMSafetyRatio    float64   `json:"vram_safety_ratio,omitempty"`
	AverageLatencyMs   int64     `json:"average_latency_ms,omitempty"`
	QueueDepthEstimate int       `json:"queue_depth_estimate,omitempty"`
	ComfyHealthy       bool      `json:"comfy_healthy,omitempty"`
	ComfyEpoch         int64     `json:"comfy_epoch,omitempty"`
	ComfyLastOKAt      time.Time `json:"comfy_last_ok_at,omitempty"`
	ComfyLastError     string    `json:"comfy_last_error,omitempty"`
}

type PromptSubmission struct {
	PromptID string `json:"prompt_id"`
}

type OutputItem struct {
	Filename  string         `json:"filename"`
	Subfolder string         `json:"subfolder"`
	Type      string         `json:"type"`
	URL       string         `json:"url"`
	Raw       map[string]any `json:"raw,omitempty"`
}

type PromptResult struct {
	PromptID      string         `json:"prompt_id"`
	NodeID        string         `json:"node_id"`
	OutputItems   []OutputItem   `json:"outputs,omitempty"` // ComfyUI outputs
	WorkflowType  string         `json:"workflow_type"`
	History       map[string]any `json:"history,omitempty"`
	Status        string         `json:"status"`
	CompletedAt   time.Time      `json:"completed_at"`
	ExecutionTime time.Duration  `json:"execution_time"`
}
