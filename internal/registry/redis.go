package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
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
	fmt.Printf("SetNodeWarmModels key=%s ttl=%s value=%s\n", r.nodeWarmModelsKey(nodeID), ttl, string(b))
	return r.client.Set(ctx, r.nodeWarmModelsKey(nodeID), b, ttl).Err()
}

func (r *RedisRegistry) GetNodeWarmModels(ctx context.Context, nodeID string) ([]string, error) {
	key := r.nodeWarmModelsKey(nodeID)

	data, err := r.client.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		fmt.Printf("GetNodeWarmModels key=%s miss\n", key)
		return []string{}, nil
	}
	if err != nil {
		return nil, err
	}

	fmt.Printf("GetNodeWarmModels key=%s value=%s\n", key, string(data))

	var warmModels []string
	if err := json.Unmarshal(data, &warmModels); err != nil {
		return nil, err
	}
	return warmModels, nil
}
