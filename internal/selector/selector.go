package selector

import (
	"context"
	"errors"
	"math"
	"time"

	"comfy-temporal-scheduler/internal/types"

	"go.temporal.io/sdk/activity"
)

func PickBest(ctx context.Context, task types.ComfyTask, nodes []types.NodeInfo, tried map[string]bool) (types.NodeInfo, error) {
	now := time.Now()
	logger := activity.GetLogger(ctx)
	bestScore := math.MaxFloat64
	var best *types.NodeInfo

	for i := range nodes {
		n := nodes[i]

		if tried[n.NodeID] {
			logger.Info("skip node: already tried",
				"node_id", n.NodeID,
				"task_id", task.TaskID,
			)
			continue
		}

		if !n.Healthy {
			logger.Info("skip node: unhealthy",
				"node_id", n.NodeID,
				"task_id", task.TaskID,
				"healthy", n.Healthy,
				"comfy_healthy", n.ComfyHealthy,
				"comfy_epoch", n.ComfyEpoch,
				"comfy_last_ok_at", n.ComfyLastOKAt,
				"comfy_last_error", n.ComfyLastError,
			)
			continue
		}

		if !n.CooldownUntil.IsZero() && n.CooldownUntil.After(now) {
			logger.Info("skip node: in cooldown",
				"node_id", n.NodeID,
				"task_id", task.TaskID,
				"cooldown_until", n.CooldownUntil,
				"now", now,
			)
			continue
		}

		if !containsAll(n.Models, task.RequiredModels) {
			logger.Info("skip node: required models not satisfied",
				"node_id", n.NodeID,
				"task_id", task.TaskID,
				"node_models", n.Models,
				"required_models", task.RequiredModels,
			)
			continue
		}

		if !containsAll(n.CustomNodes, task.RequiredNodes) {
			logger.Info("skip node: required custom nodes not satisfied",
				"node_id", n.NodeID,
				"task_id", task.TaskID,
				"node_custom_nodes", n.CustomNodes,
				"required_nodes", task.RequiredNodes,
			)
			continue
		}

		safetyRatio := n.VRAMSafetyRatio
		if safetyRatio <= 0 {
			safetyRatio = 1.30
		}

		requiredVRAM := int(float64(task.EstimatedVRAMMB) * safetyRatio)
		if n.FreeVRAMMB > 0 && requiredVRAM > 0 && n.FreeVRAMMB < requiredVRAM {
			logger.Info("skip node: insufficient free vram",
				"node_id", n.NodeID,
				"task_id", task.TaskID,
				"estimated_vram_mb", task.EstimatedVRAMMB,
				"safety_ratio", safetyRatio,
				"required_vram_mb", requiredVRAM,
				"free_vram_mb", n.FreeVRAMMB,
			)
			continue
		}

		if n.RunningTasks >= n.MaxConcurrency {
			logger.Info("skip node: concurrency limit reached",
				"node_id", n.NodeID,
				"task_id", task.TaskID,
				"running_tasks", n.RunningTasks,
				"max_concurrency", n.MaxConcurrency,
			)
			continue
		}

		score, matchInfo, req := calcScore(n, task)

		logger.Info("workflow model requirements",
			"task_id", task.TaskID,
			"workflow_type", task.WorkflowType,
			"models", req.Models,
			"strong_refs", req.StrongRefs,
			"weak_refs", req.WeakRefs,
			"loaders", req.Loaders,
			"warm_models", n.WarmModels,
		)

		logger.Info("calc score",
			"node_id", n.NodeID,
			"task_id", task.TaskID,
			"score", score,
			"workflow_models", req.Models,
			"workflow_loaders", req.Loaders,
			"warm_model_match_score", matchInfo.Score,
			"strong_hit", matchInfo.StrongHit,
			"strong_miss", matchInfo.StrongMiss,
			"weak_hit", matchInfo.WeakHit,
			"weak_miss", matchInfo.WeakMiss,
			"matched_models", matchInfo.MatchedModels,
			"missed_models", matchInfo.MissedModels,
		)
		if score < bestScore {
			candidate := n
			best = &candidate
			bestScore = score
		}
	}

	if best == nil {
		return types.NodeInfo{}, errors.New("no suitable node found")
	}
	return *best, nil
}

func containsAll(have, need []string) bool {
	if len(need) == 0 {
		return true
	}
	set := make(map[string]struct{}, len(have))
	for _, v := range have {
		set[v] = struct{}{}
	}
	for _, v := range need {
		if _, ok := set[v]; !ok {
			return false
		}
	}
	return true
}
