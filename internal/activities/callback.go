package activities

import (
	"bytes"
	"comfy-temporal-scheduler/internal/gen/callbackpb"
	"context"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"comfy-temporal-scheduler/internal/types"

	"go.temporal.io/sdk/activity"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func (a *SchedulerActivities) CallbackActivity(
	ctx context.Context,
	taskID string,
	result types.PromptResult,
	callbackURL string,
) error {
	logger := activity.GetLogger(ctx)
	if strings.TrimSpace(callbackURL) == "" {
		logger.Info("callback skipped task=%s reason=empty_callback_url", taskID)
		return nil
	}
	if a.Uploader == nil {
		return fmt.Errorf("callback uploader is nil")
	}

	client := a.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}

	// 1. 下载 ComfyUI 输出并上传到 S3，回填最终下载地址
	for i := range result.OutputItems {
		item := &result.OutputItems[i]

		if strings.TrimSpace(item.URL) == "" {
			continue
		}

		originURL := item.URL

		localPath, contentType, err := downloadToTempFile(ctx, client, originURL, item.Filename)
		if err != nil {
			return fmt.Errorf("download output failed task=%s filename=%s err=%w", taskID, item.Filename, err)
		}

		s3Key := buildS3ObjectKey(taskID, i, item.Filename)
		uploadedURL, err := a.Uploader.UploadFile(ctx, s3Key, localPath, contentType)
		_ = os.Remove(localPath)
		if err != nil {
			return fmt.Errorf("upload to s3 failed task=%s filename=%s key=%s err=%w", taskID, item.Filename, s3Key, err)
		}

		// URL 替换成最终 S3 下载地址
		item.URL = uploadedURL

		if item.Raw == nil {
			item.Raw = make(map[string]any)
		}
		item.Raw["origin_url"] = originURL
		item.Raw["s3_key"] = s3Key
		item.Raw["download_url"] = uploadedURL
	}

	// 2. 构建 protobuf callback body
	evt := buildTaskCallbackEvent(taskID, result)

	// 3. protobuf 序列化
	body, err := proto.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal callback protobuf failed task=%s err=%w", taskID, err)
	}

	// 4. debug 打印
	debugPrintCallbackProto(ctx, evt)

	// 5. 调 callback API
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, callbackURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build callback request failed task=%s err=%w", taskID, err)
	}
	req.Header.Set("Content-Type", "application/protobuf")
	req.Header.Set("X-Callback-Spec-Version", "1")
	req.Header.Set("X-Callback-Event-Id", evt.GetEventId())

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("callback request failed task=%s url=%s err=%w", taskID, callbackURL, err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf(
			"callback response not ok task=%s url=%s status=%d body=%s",
			taskID, callbackURL, resp.StatusCode, string(respBody),
		)
	}

	logger.Info("callback success task=%s url=%s status=%d", taskID, callbackURL, resp.StatusCode)
	return nil
}

func downloadToTempFile(
	ctx context.Context,
	client *http.Client,
	fileURL string,
	filename string,
) (localPath string, contentType string, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileURL, nil)
	if err != nil {
		return "", "", err
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		return "", "", fmt.Errorf("download status=%d body=%s", resp.StatusCode, string(body))
	}

	contentType = resp.Header.Get("Content-Type")
	if contentType == "" {
		contentType = mime.TypeByExtension(strings.ToLower(filepath.Ext(filename)))
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	ext := filepath.Ext(filename)
	pattern := "callback-*"
	if ext != "" {
		pattern = "callback-*" + ext
	}

	f, err := os.CreateTemp("", pattern)
	if err != nil {
		return "", "", err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()

	if _, err = io.Copy(f, resp.Body); err != nil {
		return "", "", err
	}
	if err = f.Close(); err != nil {
		return "", "", err
	}

	return f.Name(), contentType, nil
}

func buildS3ObjectKey(taskID string, index int, filename string) string {
	filename = strings.TrimSpace(filename)
	if filename == "" {
		filename = fmt.Sprintf("output_%d", index)
	}
	filename = sanitizeFilename(filename)

	return fmt.Sprintf(
		"callback-results/%s/%s/%d_%s",
		time.Now().Format("20060102"),
		taskID,
		index,
		filename,
	)
}

func sanitizeFilename(name string) string {
	name = strings.ReplaceAll(name, "/", "_")
	name = strings.ReplaceAll(name, "\\", "_")
	name = strings.ReplaceAll(name, " ", "_")
	return name
}

func buildTaskCallbackEvent(taskID string, result types.PromptResult) *callbackpb.TaskCallbackEvent {
	outputs := make([]*callbackpb.CallbackOutputItem, 0, len(result.OutputItems))
	for _, item := range result.OutputItems {
		var originURL string
		var s3Key string

		if item.Raw != nil {
			if v, ok := item.Raw["origin_url"].(string); ok {
				originURL = v
			}
			if v, ok := item.Raw["s3_key"].(string); ok {
				s3Key = v
			}
		}

		outputs = append(outputs, &callbackpb.CallbackOutputItem{
			Filename:    item.Filename,
			Subfolder:   item.Subfolder,
			Type:        item.Type,
			DownloadUrl: item.URL, // 这里已经是最终 S3 下载地址
			OriginUrl:   originURL,
			S3Key:       s3Key,
		})
	}

	eventType := callbackpb.CallbackEventType_CALLBACK_EVENT_TYPE_TASK_COMPLETED
	status := callbackpb.CallbackTaskStatus_CALLBACK_TASK_STATUS_SUCCESS
	if strings.EqualFold(result.Status, "failed") {
		eventType = callbackpb.CallbackEventType_CALLBACK_EVENT_TYPE_TASK_FAILED
		status = callbackpb.CallbackTaskStatus_CALLBACK_TASK_STATUS_FAILED
	}

	return &callbackpb.TaskCallbackEvent{
		SpecVersion:   1,
		EventId:       fmt.Sprintf("evt_%s_%d", taskID, time.Now().UnixNano()),
		EventType:     eventType,
		TaskId:        taskID,
		PromptId:      result.PromptID,
		NodeId:        result.NodeID,
		WorkflowType:  mapWorkflowType(result),
		Status:        status,
		ErrorCode:     "",
		ErrorMessage:  "",
		Outputs:       outputs,
		CompletedAt:   result.CompletedAt.Format(time.RFC3339),
		ExecutionTime: result.ExecutionTime.String(),
	}
}

func mapWorkflowType(result types.PromptResult) callbackpb.WorkflowType {
	switch strings.TrimSpace(result.WorkflowType) {
	case "wan_t2v":
		return callbackpb.WorkflowType_WORKFLOW_TYPE_WAN_T2V
	case "wan_i2v":
		return callbackpb.WorkflowType_WORKFLOW_TYPE_WAN_I2V
	case "flux_pulid":
		return callbackpb.WorkflowType_WORKFLOW_TYPE_FLUX_PULID
	case "ponyxl":
		return callbackpb.WorkflowType_WORKFLOW_TYPE_PONYXL
	case "face_swap":
		return callbackpb.WorkflowType_WORKFLOW_TYPE_FACE_SWAP
	default:
		return callbackpb.WorkflowType_WORKFLOW_TYPE_GENERIC
	}
}

func debugPrintCallbackProto(ctx context.Context, evt *callbackpb.TaskCallbackEvent) {
	logger := activity.GetLogger(ctx)
	b, err := protojson.MarshalOptions{
		Multiline:       true,
		Indent:          "  ",
		UseProtoNames:   true,
		EmitUnpopulated: true,
	}.Marshal(evt)
	if err != nil {
		logger.Info("debugPrintCallbackProto marshal err=%v", err)
		return
	}
	logger.Info("callback protobuf payload:\n%s", string(b))
}
