package comfy

import (
	"bytes"
	"comfy-temporal-scheduler/internal/types"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

type Client struct {
	baseURL        string
	httpClient     *http.Client
	pollInterval   time.Duration
	historyTimeout time.Duration
}

func NewClient(baseURL string, pollInterval, historyTimeout time.Duration) *Client {
	return &Client{
		baseURL:        strings.TrimRight(baseURL, "/"),
		httpClient:     &http.Client{Timeout: 30 * time.Second},
		pollInterval:   pollInterval,
		historyTimeout: historyTimeout,
	}
}

func (c *Client) QueuePrompt(ctx context.Context, workflowJSON map[string]any, promptID string) (string, string, error) {
	if promptID == "" {
		promptID = uuid.NewString()
	}
	clientID := uuid.NewString()
	payload := map[string]any{
		"prompt":    workflowJSON,
		"client_id": clientID,
		"prompt_id": promptID,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return "", "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/prompt", bytes.NewReader(b))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", "", fmt.Errorf("queue prompt status=%d body=%s", resp.StatusCode, string(body))
	}
	var data map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return promptID, clientID, nil
	}
	if pid, ok := data["prompt_id"].(string); ok && pid != "" {
		return pid, clientID, nil
	}
	return promptID, clientID, nil
}

func (c *Client) WaitPrompt(ctx context.Context, promptID string, clientID string, heartbeat func(string)) error {
	ctx, cancel := context.WithTimeout(ctx, c.historyTimeout)
	defer cancel()

	wsErrCh := make(chan error, 1)
	go c.watchWebsocket(ctx, promptID, clientID, heartbeat, wsErrCh)

	ticker := time.NewTicker(c.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-wsErrCh:
			if err == nil {
				return nil
			}
			// fallback to polling only
			wsErrCh = nil
		case <-ticker.C:
			history, err := c.GetHistory(ctx, promptID)
			if err == nil {
				if _, ok := history[promptID]; ok {
					if heartbeat != nil {
						heartbeat("history_ready")
					}
					return nil
				}
			}
			if heartbeat != nil {
				heartbeat("polling")
			}
		}
	}
}

func (c *Client) watchWebsocket(ctx context.Context, promptID string, clientID string, heartbeat func(string), ch chan<- error) {
	if ch == nil {
		return
	}
	wsURL, err := toWebSocketURL(c.baseURL)
	if err != nil {
		ch <- err
		return
	}
	if clientID == "" {
		clientID = uuid.NewString()
	}
	wsURL = wsURL + "/ws?clientId=" + url.QueryEscape(clientID)
	conn, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		ch <- err
		return
	}
	defer conn.Close()

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			ch <- err
			return
		}
		var payload map[string]any
		if err := json.Unmarshal(message, &payload); err != nil {
			continue
		}
		typ, _ := payload["type"].(string)
		data, _ := payload["data"].(map[string]any)
		if heartbeat != nil && typ != "" {
			heartbeat("ws:" + typ)
		}
		if typ == "executing" && data != nil {
			pid, _ := data["prompt_id"].(string)
			node := data["node"]
			if pid == promptID && node == nil {
				ch <- nil
				return
			}
		}
	}
}

func (c *Client) GetHistory(ctx context.Context, promptID string) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/history/"+promptID, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("history status=%d", resp.StatusCode)
	}
	var data map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return nil, err
	}
	return data, nil
}

func (c *Client) GetResultURL(ctx context.Context, promptID string) (string, map[string]any, error) {
	history, err := c.GetHistory(ctx, promptID)
	if err != nil {
		return "", nil, err
	}
	entry, ok := history[promptID].(map[string]any)
	if !ok {
		return "", history, errors.New("prompt history not ready")
	}
	outputs, _ := entry["outputs"].(map[string]any)
	for _, rawNodeOutput := range outputs {
		nodeOutput, _ := rawNodeOutput.(map[string]any)
		if imgs, ok := nodeOutput["images"].([]any); ok {
			for _, raw := range imgs {
				img, _ := raw.(map[string]any)
				filename, _ := img["filename"].(string)
				subfolder, _ := img["subfolder"].(string)
				typeVal, _ := img["type"].(string)
				if filename == "" {
					continue
				}
				v := url.Values{}
				v.Set("filename", filename)
				if subfolder != "" {
					v.Set("subfolder", subfolder)
				}
				if typeVal != "" {
					v.Set("type", typeVal)
				}
				return c.baseURL + "/view?" + v.Encode(), history, nil
			}
		}
	}
	return "", history, errors.New("no image result found in history")
}

func toWebSocketURL(base string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", fmt.Errorf("unsupported base url scheme %q", u.Scheme)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func (c *Client) ExtractResultOutputs(outputs map[string]any) []types.OutputItem {
	if outputs == nil {
		return []types.OutputItem{}
	}

	result := make([]types.OutputItem, 0)

	for _, nodeRaw := range outputs {
		nodeOutputs, ok := nodeRaw.(map[string]any)
		if !ok {
			continue
		}

		for _, mediaRaw := range nodeOutputs {
			mediaList, ok := mediaRaw.([]any)
			if !ok {
				continue
			}

			for _, itemRaw := range mediaList {
				item, ok := itemRaw.(map[string]any)
				if !ok {
					continue
				}

				itemType, _ := item["type"].(string)
				if itemType != "output" {
					continue
				}

				filename, _ := item["filename"].(string)
				subfolder, _ := item["subfolder"].(string)

				viewURL := fmt.Sprintf(
					"%s/view?filename=%s&subfolder=%s&type=%s",
					c.baseURL,
					url.QueryEscape(filename),
					url.QueryEscape(subfolder),
					url.QueryEscape(itemType),
				)

				rawCopy := make(map[string]any, len(item))
				for k, v := range item {
					rawCopy[k] = v
				}

				result = append(result, types.OutputItem{
					Filename:  filename,
					Subfolder: subfolder,
					Type:      itemType,
					URL:       viewURL,
					Raw:       rawCopy,
				})
			}
		}
	}

	return result
}

func (c *Client) GetResultOutputs(ctx context.Context, promptID string) ([]types.OutputItem, map[string]any, error) {
	history, err := c.GetHistory(ctx, promptID)
	if err != nil {
		return nil, nil, err
	}

	rawEntry, ok := history[promptID]
	if !ok {
		return nil, history, errors.New("prompt history not ready")
	}

	entry, ok := rawEntry.(map[string]any)
	if !ok {
		return nil, history, errors.New("invalid prompt history entry")
	}

	outputs, ok := entry["outputs"].(map[string]any)
	if !ok {
		return nil, history, errors.New("outputs not found in history")
	}

	items := c.ExtractResultOutputs(outputs)
	return items, history, nil
}

func (c *Client) GetModels(ctx context.Context) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/models", nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return nil, fmt.Errorf("get models status=%d body=%s", resp.StatusCode, string(body))
	}

	var data any
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return nil, err
	}

	return flattenStringValues(data), nil
}

func (c *Client) GetModelsByFolder(ctx context.Context, folder string) ([]string, error) {
	folder = strings.TrimSpace(folder)
	if folder == "" {
		return nil, errors.New("folder is required")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/models/"+url.PathEscape(folder), nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return nil, fmt.Errorf("get models by folder status=%d folder=%s body=%s", resp.StatusCode, folder, string(body))
	}

	var data any
	if err := json.NewDecoder(resp.Body).Decode(&data); err != nil {
		return nil, err
	}

	return flattenStringValues(data), nil
}

func (c *Client) GetLoadedModels(ctx context.Context) ([]string, error) {
	stats, err := c.GetSystemStats(ctx)
	if err != nil {
		return nil, err
	}

	keys := []string{
		"loaded_models",
		"models_loaded",
		"current_loaded_models",
		"loaded_checkpoints",
		"loaded_loras",
	}

	resultMap := make(map[string]struct{})
	for _, key := range keys {
		values := flattenStringValues(stats[key])
		for _, v := range values {
			v = strings.TrimSpace(v)
			if v == "" {
				continue
			}
			resultMap[v] = struct{}{}
		}
	}

	if len(resultMap) == 0 {
		return nil, errors.New("loaded models not exposed by current ComfyUI server")
	}

	result := make([]string, 0, len(resultMap))
	for model := range resultMap {
		result = append(result, model)
	}
	sort.Strings(result)
	return result, nil
}

func flattenStringValues(v any) []string {
	resultMap := make(map[string]struct{})
	collectStringValues(v, resultMap)

	result := make([]string, 0, len(resultMap))
	for s := range resultMap {
		result = append(result, s)
	}
	sort.Strings(result)
	return result
}

func collectStringValues(v any, out map[string]struct{}) {
	switch vv := v.(type) {
	case string:
		vv = strings.TrimSpace(vv)
		if vv != "" {
			out[vv] = struct{}{}
		}
	case []string:
		for _, item := range vv {
			collectStringValues(item, out)
		}
	case []any:
		for _, item := range vv {
			collectStringValues(item, out)
		}
	case map[string]any:
		for _, item := range vv {
			collectStringValues(item, out)
		}
	case map[string]string:
		for _, item := range vv {
			collectStringValues(item, out)
		}
	}
}
