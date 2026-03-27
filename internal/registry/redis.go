package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"comfy-temporal-scheduler/internal/types"

	"github.com/redis/go-redis/v9"
)

type RedisRegistry struct {
	client *redis.Client
	prefix string
}

func NewRedisRegistry(client *redis.Client, prefix string) *RedisRegistry {
	return &RedisRegistry{client: client, prefix: prefix}
}

func (r *RedisRegistry) nodeKey(nodeID string) string {
	return fmt.Sprintf("%s:nodes:%s", r.prefix, nodeID)
}

func (r *RedisRegistry) nodesSetKey() string {
	return fmt.Sprintf("%s:nodes", r.prefix)
}

func (r *RedisRegistry) resultKey(taskID string) string {
	return fmt.Sprintf("%s:result:%s", r.prefix, taskID)
}

func (r *RedisRegistry) UpsertNode(ctx context.Context, node types.NodeInfo, ttl time.Duration) error {
	b, err := json.Marshal(node)
	if err != nil {
		return err
	}
	pipe := r.client.TxPipeline()
	pipe.SAdd(ctx, r.nodesSetKey(), node.NodeID)
	pipe.Set(ctx, r.nodeKey(node.NodeID), b, ttl)
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisRegistry) ListNodes(ctx context.Context) ([]types.NodeInfo, error) {
	ids, err := r.client.SMembers(ctx, r.nodesSetKey()).Result()
	if err != nil {
		return nil, err
	}
	nodes := make([]types.NodeInfo, 0, len(ids))
	for _, id := range ids {
		data, err := r.client.Get(ctx, r.nodeKey(id)).Bytes()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			return nil, err
		}
		var n types.NodeInfo
		if err := json.Unmarshal(data, &n); err != nil {
			continue
		}
		nodes = append(nodes, n)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeID < nodes[j].NodeID })
	return nodes, nil
}

func (r *RedisRegistry) SaveResult(ctx context.Context, taskID string, result types.PromptResult, ttl time.Duration) error {
	b, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return r.client.Set(ctx, r.resultKey(taskID), b, ttl).Err()
}

func (r *RedisRegistry) MarkNodeFailure(ctx context.Context, nodeID, class string, cooldown time.Duration) error {
	node, err := r.getNode(ctx, nodeID)
	if err != nil {
		return err
	}
	node.RecentErrorCount++
	if class == "oom" {
		node.RecentOOMCount++
	}
	if cooldown > 0 {
		node.CooldownUntil = time.Now().Add(cooldown)
	}
	return r.UpsertNode(ctx, node, 30*time.Second)
}

func (r *RedisRegistry) MarkNodeSuccess(ctx context.Context, nodeID string) error {
	node, err := r.getNode(ctx, nodeID)
	if err != nil {
		return err
	}
	if node.RecentErrorCount > 0 {
		node.RecentErrorCount--
	}
	if node.RecentOOMCount > 0 {
		node.RecentOOMCount--
	}
	node.CooldownUntil = time.Time{}
	return r.UpsertNode(ctx, node, 30*time.Second)
}

func (r *RedisRegistry) getNode(ctx context.Context, nodeID string) (types.NodeInfo, error) {
	data, err := r.client.Get(ctx, r.nodeKey(nodeID)).Bytes()
	if err != nil {
		return types.NodeInfo{}, err
	}
	var n types.NodeInfo
	if err := json.Unmarshal(data, &n); err != nil {
		return types.NodeInfo{}, err
	}
	return n, nil
}

func (r *RedisRegistry) nodeWarmModelsKey(nodeID string) string {
	return fmt.Sprintf("%s:warm_models:nodes:%s:warm_models", r.prefix, nodeID)
}

func (r *RedisRegistry) SetNodeWarmModels(ctx context.Context, nodeID string, warmModels []string, ttl time.Duration) error {
	b, err := json.Marshal(warmModels)
	if err != nil {
		return err
	}
	return r.client.Set(ctx, r.nodeWarmModelsKey(nodeID), b, ttl).Err()
}

func (r *RedisRegistry) GetNodeWarmModels(ctx context.Context, nodeID string) ([]string, error) {
	key := r.nodeWarmModelsKey(nodeID)

	data, err := r.client.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return []string{}, nil
	}
	if err != nil {
		return nil, err
	}

	var warmModels []string
	if err := json.Unmarshal(data, &warmModels); err != nil {
		return nil, err
	}
	return warmModels, nil
}

func (r *RedisRegistry) nodeLeaseKey(nodeID string) string {
	return fmt.Sprintf("%s:leases:v1:nodes:%s", r.prefix, nodeID)
}

func (r *RedisRegistry) nodeLeaseOwnerKey(taskID string) string {
	return fmt.Sprintf("%s:leases:v1:tasks:%s", r.prefix, taskID)
}

type NodeLease struct {
	NodeID     string    `json:"node_id"`
	TaskID     string    `json:"task_id"`
	Owner      string    `json:"owner,omitempty"`
	WorkflowID string    `json:"workflow_id,omitempty"`
	RunID      string    `json:"run_id,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	ExpireAt   time.Time `json:"expire_at"`
}

func (r *RedisRegistry) TryAcquireNodeLease(ctx context.Context, nodeID, taskID, owner, workflowID, runID string, ttl time.Duration) (bool, error) {
	if strings.TrimSpace(nodeID) == "" {
		return false, fmt.Errorf("nodeID is required")
	}
	if strings.TrimSpace(taskID) == "" {
		return false, fmt.Errorf("taskID is required")
	}
	if ttl <= 0 {
		return false, fmt.Errorf("ttl must be greater than 0")
	}

	now := time.Now()
	lease := NodeLease{
		NodeID:     nodeID,
		TaskID:     taskID,
		Owner:      owner,
		WorkflowID: workflowID,
		RunID:      runID,
		CreatedAt:  now,
		ExpireAt:   now.Add(ttl),
	}

	b, err := json.Marshal(lease)
	if err != nil {
		return false, err
	}

	nodeKey := r.nodeLeaseKey(nodeID)
	taskKey := r.nodeLeaseOwnerKey(taskID)

	ok, err := r.client.SetNX(ctx, nodeKey, b, ttl).Result()
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}

	if err := r.client.Set(ctx, taskKey, nodeID, ttl).Err(); err != nil {
		_ = r.client.Del(ctx, nodeKey).Err()
		return false, err
	}

	return true, nil
}

func (r *RedisRegistry) RenewNodeLease(ctx context.Context, nodeID, taskID string, ttl time.Duration) (bool, error) {
	if strings.TrimSpace(nodeID) == "" {
		return false, fmt.Errorf("nodeID is required")
	}
	if strings.TrimSpace(taskID) == "" {
		return false, fmt.Errorf("taskID is required")
	}
	if ttl <= 0 {
		return false, fmt.Errorf("ttl must be greater than 0")
	}

	lease, err := r.GetNodeLease(ctx, nodeID)
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if lease.TaskID != taskID {
		return false, nil
	}

	now := time.Now()
	lease.CreatedAt = now
	lease.ExpireAt = now.Add(ttl)

	b, err := json.Marshal(lease)
	if err != nil {
		return false, err
	}

	nodeKey := r.nodeLeaseKey(nodeID)
	taskKey := r.nodeLeaseOwnerKey(taskID)

	pipe := r.client.TxPipeline()
	pipe.Set(ctx, nodeKey, b, ttl)
	pipe.Set(ctx, taskKey, nodeID, ttl)
	_, err = pipe.Exec(ctx)
	if err != nil {
		return false, err
	}
	return true, nil
}

func (r *RedisRegistry) ReleaseNodeLease(ctx context.Context, nodeID, taskID string) (bool, error) {
	if strings.TrimSpace(nodeID) == "" {
		return false, fmt.Errorf("nodeID is required")
	}
	if strings.TrimSpace(taskID) == "" {
		return false, fmt.Errorf("taskID is required")
	}

	lease, err := r.GetNodeLease(ctx, nodeID)
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if lease.TaskID != taskID {
		return false, nil
	}

	nodeKey := r.nodeLeaseKey(nodeID)
	taskKey := r.nodeLeaseOwnerKey(taskID)

	pipe := r.client.TxPipeline()
	pipe.Del(ctx, nodeKey)
	pipe.Del(ctx, taskKey)
	_, err = pipe.Exec(ctx)
	if err != nil {
		return false, err
	}
	return true, nil
}

func (r *RedisRegistry) GetNodeLease(ctx context.Context, nodeID string) (*NodeLease, error) {
	if strings.TrimSpace(nodeID) == "" {
		return nil, fmt.Errorf("nodeID is required")
	}

	data, err := r.client.Get(ctx, r.nodeLeaseKey(nodeID)).Bytes()
	if err != nil {
		return nil, err
	}

	var lease NodeLease
	if err := json.Unmarshal(data, &lease); err != nil {
		return nil, err
	}
	return &lease, nil
}

func (r *RedisRegistry) GetNodeIDByTaskLease(ctx context.Context, taskID string) (string, error) {
	if strings.TrimSpace(taskID) == "" {
		return "", fmt.Errorf("taskID is required")
	}
	return r.client.Get(ctx, r.nodeLeaseOwnerKey(taskID)).Result()
}

func (r *RedisRegistry) IsNodeLeased(ctx context.Context, nodeID string) (bool, *NodeLease, error) {
	lease, err := r.GetNodeLease(ctx, nodeID)
	if errors.Is(err, redis.Nil) {
		return false, nil, nil
	}
	if err != nil {
		return false, nil, err
	}
	return true, lease, nil
}
