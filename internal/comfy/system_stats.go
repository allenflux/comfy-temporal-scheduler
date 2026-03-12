package comfy

import (
	"comfy-temporal-scheduler/internal/types"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
)

// 这个方法拿原始 JSON，后面你想扩展 CPU、RAM、device name 都方便。

func (c *Client) GetSystemStats(ctx context.Context) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/system_stats", nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("get /system_stats failed: status=%d body=%s", resp.StatusCode, string(body))
	}

	var data map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return nil, err
	}
	return data, nil
}

func (c *Client) ReadFirstGPU(ctx context.Context) (types.GPUMetrics, error) {
	return c.ReadGPU(ctx, 0)
}

func (c *Client) ReadGPU(ctx context.Context, index int) (types.GPUMetrics, error) {
	stats, err := c.GetSystemStats(ctx)
	if err != nil {
		return types.GPUMetrics{}, err
	}

	devices, err := getDevices(stats)
	if err != nil {
		return types.GPUMetrics{}, err
	}

	if index < 0 || index >= len(devices) {
		return types.GPUMetrics{}, fmt.Errorf("gpu index out of range: %d", index)
	}

	dev := devices[index]

	total := firstInt(dev,
		"vram_total",
		"total_vram",
		"memory_total",
		"total_memory",
	)

	free := firstInt(dev,
		"vram_free",
		"free_vram",
		"memory_free",
		"free_memory",
	)

	used := firstInt(dev,
		"vram_used",
		"used_vram",
		"memory_used",
		"used_memory",
	)

	// 有些版本可能不给 used，但给 total/free
	if used == 0 && total > 0 && free > 0 {
		used = total - free
	}

	// 有些版本可能不给 free，但给 total/used
	if free == 0 && total > 0 && used > 0 {
		free = total - used
	}

	if total <= 0 {
		return types.GPUMetrics{}, fmt.Errorf("invalid gpu stats from /system_stats: %+v", dev)
	}

	return types.GPUMetrics{
		TotalVRAMMB: total,
		UsedVRAMMB:  used,
		FreeVRAMMB:  free,
	}, nil
}

func getDevices(stats map[string]any) ([]map[string]any, error) {
	raw, ok := stats["devices"]
	if !ok {
		return nil, errors.New("system_stats missing devices field")
	}

	list, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("system_stats.devices type invalid: %T", raw)
	}

	devices := make([]map[string]any, 0, len(list))
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		devices = append(devices, m)
	}

	if len(devices) == 0 {
		return nil, errors.New("no gpu devices found in system_stats")
	}
	return devices, nil
}

func firstInt(m map[string]any, keys ...string) int {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if n, ok := toInt(v); ok {
				return n
			}
		}
	}
	return 0
}

func toInt(v any) (int, bool) {
	switch x := v.(type) {
	case int:
		return x, true
	case int32:
		return int(x), true
	case int64:
		return int(x), true
	case float64:
		return int(x), true
	case float32:
		return int(x), true
	case json.Number:
		i, err := x.Int64()
		if err == nil {
			return int(i), true
		}
		f, err := x.Float64()
		if err == nil {
			return int(f), true
		}
		return 0, false
	case string:
		x = strings.TrimSpace(x)
		x = strings.TrimSuffix(x, "MB")
		x = strings.TrimSpace(x)
		n, err := strconv.Atoi(x)
		if err == nil {
			return n, true
		}
		return 0, false
	default:
		return 0, false
	}
}
