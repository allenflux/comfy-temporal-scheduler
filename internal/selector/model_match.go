package selector

import (
	"math/rand"
	"sort"
	"strings"
	"time"

	"comfy-temporal-scheduler/internal/types"
)

type WorkflowModelRequirements struct {
	Models     []string `json:"models,omitempty"`
	Loaders    []string `json:"loaders,omitempty"`
	StrongRefs []string `json:"strong_refs,omitempty"` // checkpoint / unet / 主模型
	WeakRefs   []string `json:"weak_refs,omitempty"`   // lora / vae / clip / controlnet
}

type LoadedModelMatchScore struct {
	Score         float64  `json:"score"`
	StrongHit     int      `json:"strong_hit"`
	StrongMiss    int      `json:"strong_miss"`
	WeakHit       int      `json:"weak_hit"`
	WeakMiss      int      `json:"weak_miss"`
	MatchedModels []string `json:"matched_models,omitempty"`
	MissedModels  []string `json:"missed_models,omitempty"`
}

func ExtractWorkflowModelRequirements(workflow map[string]any) WorkflowModelRequirements {
	if len(workflow) == 0 {
		return WorkflowModelRequirements{}
	}

	modelSet := map[string]struct{}{}
	loaderSet := map[string]struct{}{}
	strongSet := map[string]struct{}{}
	weakSet := map[string]struct{}{}

	for _, rawNode := range workflow {
		node, ok := rawNode.(map[string]any)
		if !ok {
			continue
		}

		classType, _ := node["class_type"].(string)
		classType = strings.TrimSpace(classType)
		if classType != "" && looksLikeLoaderNode(classType) {
			loaderSet[classType] = struct{}{}
		}

		inputs, _ := node["inputs"].(map[string]any)
		if len(inputs) == 0 {
			continue
		}

		for key, rawVal := range inputs {
			keyNorm := normalizeKey(key)

			values := extractStringValuesDeep(rawVal)
			if len(values) == 0 {
				continue
			}

			for _, strVal := range values {
				if !looksLikeModelValue(keyNorm, strVal) {
					continue
				}

				modelSet[strVal] = struct{}{}

				if isStrongModelKey(keyNorm, classType) {
					strongSet[strVal] = struct{}{}
				} else {
					weakSet[strVal] = struct{}{}
				}
			}
		}
	}

	return WorkflowModelRequirements{
		Models:     mapKeysSorted(modelSet),
		Loaders:    mapKeysSorted(loaderSet),
		StrongRefs: mapKeysSorted(strongSet),
		WeakRefs:   mapKeysSorted(weakSet),
	}
}
func CalcLoadedModelMatchScore(taskReq WorkflowModelRequirements, loadedModels []string) LoadedModelMatchScore {
	// loadedModels 没上报出来时，不奖不罚，保持中性
	if len(loadedModels) == 0 {
		return LoadedModelMatchScore{Score: 0}
	}

	loadedSet := make(map[string]struct{}, len(loadedModels))
	for _, m := range loadedModels {
		m = normalizeComparableModelName(m)
		if m == "" {
			continue
		}
		loadedSet[m] = struct{}{}
	}

	var (
		score      float64
		strongHit  int
		strongMiss int
		weakHit    int
		weakMiss   int
		matched    []string
		missed     []string
	)

	// 强引用：checkpoint / unet / 主模型
	for _, m := range taskReq.StrongRefs {
		nm := normalizeComparableModelName(m)
		if nm == "" {
			continue
		}
		if _, ok := loadedSet[nm]; ok {
			strongHit++
			matched = append(matched, m)
			// 强命中要明显奖励，优先让同主模型任务继续打到同一节点
			score -= 0.45
		} else {
			strongMiss++
			missed = append(missed, m)
			// 强未命中要明显惩罚，避免不同大模型在同节点来回切换导致 OOM
			score += 0.65
		}
	}

	// 弱引用：lora / vae / clip / controlnet
	for _, m := range taskReq.WeakRefs {
		nm := normalizeComparableModelName(m)
		if nm == "" {
			continue
		}
		if _, ok := loadedSet[nm]; ok {
			weakHit++
			matched = append(matched, m)
			score -= 0.08
		} else {
			weakMiss++
			missed = append(missed, m)
			score += 0.10
		}
	}

	// 只要存在强未命中，再追加一次固定惩罚，进一步压低跨主模型混跑概率
	if strongMiss > 0 {
		score += 0.50 + float64(strongMiss-1)*0.20
	}

	// 如果强命中完整，给一个额外奖励，让同类任务更容易聚集到同类热节点
	if len(taskReq.StrongRefs) > 0 && strongHit == len(taskReq.StrongRefs) {
		score -= 0.35
	}

	return LoadedModelMatchScore{
		Score:         score,
		StrongHit:     strongHit,
		StrongMiss:    strongMiss,
		WeakHit:       weakHit,
		WeakMiss:      weakMiss,
		MatchedModels: dedupAndSortStrings(matched),
		MissedModels:  dedupAndSortStrings(missed),
	}
}

func calcScore(n types.NodeInfo, task types.ComfyTask) (float64, LoadedModelMatchScore, WorkflowModelRequirements) {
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
	jitter := rand.New(rand.NewSource(time.Now().UnixNano())).Float64() * 0.005

	baseScore := 0.35*gpuPressure +
		0.18*concurrencyPressure +
		0.08*latencyPressure +
		0.06*queuePressure +
		0.18*oomPenalty +
		0.05*errorPenalty +
		0.01*jitter

	req := ExtractWorkflowModelRequirements(task.WorkflowJSON)
	matchInfo := CalcLoadedModelMatchScore(req, n.WarmModels)

	finalScore := baseScore + matchInfo.Score

	// 如果主模型存在未命中，额外抬高分数，尽量避免被选中
	if matchInfo.StrongMiss > 0 {
		finalScore += 1.20 + float64(matchInfo.StrongMiss-1)*0.40
	}

	// 反过来，如果主模型完全命中，给予额外奖励，让任务更稳定地打到热模型节点
	if len(req.StrongRefs) > 0 && matchInfo.StrongHit == len(req.StrongRefs) {
		finalScore -= 0.40
	}

	if finalScore < 0 {
		finalScore = 0
	}

	return finalScore, matchInfo, req
}

func looksLikeLoaderNode(classType string) bool {
	ct := strings.ToLower(strings.TrimSpace(classType))
	if ct == "" {
		return false
	}

	keywords := []string{
		"loader",
		"checkpoint",
		"lora",
		"vae",
		"clip",
		"controlnet",
		"unet",
		"modelsampling",
	}
	for _, kw := range keywords {
		if strings.Contains(ct, kw) {
			return true
		}
	}
	return false
}

func normalizeKey(s string) string {
	s = strings.TrimSpace(strings.ToLower(s))
	s = strings.ReplaceAll(s, "-", "_")
	s = strings.ReplaceAll(s, " ", "_")
	return s
}

func normalizeModelName(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}

	lower := strings.ToLower(s)
	switch lower {
	case "true", "false", "none", "null":
		return ""
	}

	return s
}

func looksLikeModelValue(keyNorm, val string) bool {
	if isModelKey(keyNorm) {
		return true
	}

	lower := strings.ToLower(val)
	modelExts := []string{
		".safetensors",
		".ckpt",
		".pt",
		".pth",
		".bin",
		".gguf",
		".onnx",
	}
	for _, ext := range modelExts {
		if strings.HasSuffix(lower, ext) {
			return true
		}
	}

	return false
}

func isModelKey(keyNorm string) bool {
	keys := []string{
		"ckpt_name",
		"model_name",
		"lora_name",
		"vae_name",
		"unet_name",
		"clip_name",
		"control_net_name",
		"controlnet_name",
		"checkpoint",
		"ckpt",
		"lora",
		"vae",
		"clip",
		"unet",
		"model",
	}
	for _, k := range keys {
		if keyNorm == k {
			return true
		}
	}
	if strings.HasSuffix(keyNorm, "_name") {
		return true
	}
	return false
}

func isStrongModelKey(keyNorm, classType string) bool {
	if keyNorm == "ckpt_name" ||
		keyNorm == "unet_name" ||
		keyNorm == "model_name" ||
		keyNorm == "checkpoint" ||
		keyNorm == "ckpt" {
		return true
	}

	ct := strings.ToLower(strings.TrimSpace(classType))
	if strings.Contains(ct, "checkpoint") || strings.Contains(ct, "unet") {
		return true
	}

	return false
}

func normalizeComparableModelName(s string) string {
	s = strings.TrimSpace(strings.ToLower(s))
	if s == "" {
		return ""
	}

	s = strings.ReplaceAll(s, "\\", "/")
	parts := strings.Split(s, "/")
	s = parts[len(parts)-1]

	return s
}

func mapKeysSorted(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func dedupAndSortStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		set[s] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func extractStringValuesDeep(v any) []string {
	var result []string

	switch vv := v.(type) {
	case string:
		if s := normalizeModelName(vv); s != "" {
			result = append(result, s)
		}
	case []string:
		for _, item := range vv {
			result = append(result, extractStringValuesDeep(item)...)
		}
	case []any:
		for _, item := range vv {
			result = append(result, extractStringValuesDeep(item)...)
		}
	case map[string]any:
		for _, item := range vv {
			result = append(result, extractStringValuesDeep(item)...)
		}
	case map[string]string:
		for _, item := range vv {
			result = append(result, extractStringValuesDeep(item)...)
		}
	}

	return result
}
