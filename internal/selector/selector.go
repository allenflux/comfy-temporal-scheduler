package selector

import (
	"context"
	"errors"
	"math"
	"math/rand"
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
			continue
		}
		if !n.Healthy {
			continue
		}
		if !n.CooldownUntil.IsZero() && n.CooldownUntil.After(now) {
			continue
		}
		if !containsAll(n.Models, task.RequiredModels) {
			continue
		}
		if !containsAll(n.CustomNodes, task.RequiredNodes) {
			continue
		}
		safetyRatio := n.VRAMSafetyRatio
		if safetyRatio <= 0 {
			safetyRatio = 1.30
		}
		requiredVRAM := int(float64(task.EstimatedVRAMMB) * safetyRatio)
		if n.FreeVRAMMB > 0 && requiredVRAM > 0 && n.FreeVRAMMB < requiredVRAM {
			continue
		}
		if n.RunningTasks >= n.MaxConcurrency {
			continue
		}
		score := calcScore(n)
		logger.Info("calc score", "node_id-", n.NodeID, " score-", score)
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

func calcScore(n types.NodeInfo) float64 {
	gpuPressure := 0.0
	if n.TotalVRAMMB > 0 {
		gpuPressure = float64(n.UsedVRAMMB) / float64(n.TotalVRAMMB)
	}
	concurrencyPressure := 0.0
	if n.MaxConcurrency > 0 {
		concurrencyPressure = float64(n.RunningTasks) / float64(n.MaxConcurrency)
	}
	latencyPressure := float64(n.AverageLatencyMs) / 300000.0
	queuePressure := float64(n.QueueDepthEstimate) / 10.0
	oomPenalty := float64(n.RecentOOMCount) * 0.4
	errorPenalty := float64(n.RecentErrorCount) * 0.1
	jitter := rand.New(rand.NewSource(time.Now().UnixNano())).Float64() * 0.02

	return 0.45*gpuPressure + 0.20*concurrencyPressure + 0.10*latencyPressure + 0.10*queuePressure + 0.10*oomPenalty + 0.03*errorPenalty + 0.02*jitter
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
