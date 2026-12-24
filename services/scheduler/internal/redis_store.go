package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const defaultRedisOperationTimeout = 2 * time.Second
const defaultRedisBindingKeyPrefix = "agentenv:scheduler:bindings"
const defaultRedisNodeIndexTTL = time.Hour

type redisBindingRecord struct {
	Node  Node  `json:"node"`
	Epoch int64 `json:"epoch,omitempty"`
}

type RedisBindingStore struct {
	client           *redis.Client
	bindingTTL       time.Duration
	keyPrefix        string
	operationTimeout time.Duration
}

func NewRedisBindingStore(addr string, bindingTTL time.Duration) (*RedisBindingStore, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return nil, fmt.Errorf("redis address is required")
	}
	if bindingTTL <= 0 {
		bindingTTL = defaultBindingTTL
	}

	var opts *redis.Options
	if strings.Contains(addr, "://") {
		parsed, err := redis.ParseURL(addr)
		if err != nil {
			return nil, fmt.Errorf("parse redis address: %w", err)
		}
		opts = parsed
	} else {
		opts = &redis.Options{Addr: addr}
	}

	store := &RedisBindingStore{
		client:           redis.NewClient(opts),
		bindingTTL:       bindingTTL,
		keyPrefix:        defaultRedisBindingKeyPrefix,
		operationTimeout: defaultRedisOperationTimeout,
	}
	ctx, cancel := store.context()
	defer cancel()
	if err := store.client.Ping(ctx).Err(); err != nil {
		_ = store.client.Close()
		return nil, fmt.Errorf("connect redis: %w", err)
	}
	return store, nil
}

func (s *RedisBindingStore) Close() error {
	if s == nil || s.client == nil {
		return nil
	}
	return s.client.Close()
}

func (s *RedisBindingStore) Get(sandboxID string, _ time.Time) (Node, bool, error) {
	sandboxID = strings.TrimSpace(sandboxID)
	if sandboxID == "" {
		return Node{}, false, nil
	}

	ctx, cancel := s.context()
	defer cancel()
	raw, err := s.client.Get(ctx, s.bindingKey(sandboxID)).Bytes()
	if err != nil {
		if err == redis.Nil {
			return Node{}, false, nil
		}
		return Node{}, false, fmt.Errorf("redis get binding: %w", err)
	}
	node, ok := parseRedisBindingBytes(raw)
	return node, ok, nil
}

func (s *RedisBindingStore) NextEpoch() (int64, error) {
	ctx, cancel := s.context()
	defer cancel()
	next, err := redisNextEpochScript.Run(ctx, s.client, []string{s.epochKey()}).Int64()
	if err != nil {
		return 0, fmt.Errorf("redis allocate binding epoch: %w", err)
	}
	if next != 0 {
		return next, nil
	}
	maxEpoch, err := s.maxStoredBindingEpoch(ctx)
	if err != nil {
		return 0, fmt.Errorf("redis recover binding epoch: %w", err)
	}
	installed, err := redisInstallEpochScript.Run(ctx, s.client,
		[]string{s.epochKey()}, maxEpoch,
	).Int64()
	if err != nil {
		return 0, fmt.Errorf("redis install binding epoch: %w", err)
	}
	return installed, nil
}

func (s *RedisBindingStore) maxStoredBindingEpoch(ctx context.Context) (int64, error) {
	var cursor uint64
	var maxEpoch int64
	pattern := s.keyPrefix + ":sandbox:*"
	for {
		keys, next, err := s.client.Scan(ctx, cursor, pattern, 1000).Result()
		if err != nil {
			return 0, err
		}
		if len(keys) > 0 {
			values, err := s.client.MGet(ctx, keys...).Result()
			if err != nil {
				return 0, err
			}
			for _, value := range values {
				var raw []byte
				switch v := value.(type) {
				case string:
					raw = []byte(v)
				case []byte:
					raw = v
				default:
					continue
				}
				var record redisBindingRecord
				if err := json.Unmarshal(raw, &record); err == nil && record.Epoch > maxEpoch {
					maxEpoch = record.Epoch
				}
			}
		}
		cursor = next
		if cursor == 0 {
			return maxEpoch, nil
		}
	}
}

func (s *RedisBindingStore) Record(sandboxID string, node Node, _ time.Time, epoch int64) error {
	sandboxID = strings.TrimSpace(sandboxID)
	node.ID = strings.TrimSpace(node.ID)
	node.Endpoint = strings.TrimSpace(node.Endpoint)
	if sandboxID == "" || node.ID == "" || node.Endpoint == "" {
		return nil
	}
	value, err := marshalRedisBindingRecord(node, epoch)
	if err != nil {
		return err
	}

	ctx, cancel := s.context()
	defer cancel()
	result, err := redisRecordBindingScript.Run(ctx, s.client,
		[]string{s.bindingKey(sandboxID), s.nodeKey(node.ID), s.epochKey()},
		value,
		node.ID,
		sandboxID,
		int64(s.bindingTTL/time.Millisecond),
		s.keyPrefix,
		s.nodeIndexTTLMillis(),
		epoch,
	).Int()
	if err != nil {
		return fmt.Errorf("redis record binding: %w", err)
	}
	if result == 0 {
		return ErrStaleBindingEpoch
	}
	return nil
}

func (s *RedisBindingStore) ReconcileNode(node Node, sandboxIDs []string, _ time.Time, epoch int64) error {
	node.ID = strings.TrimSpace(node.ID)
	node.Endpoint = strings.TrimSpace(node.Endpoint)
	if node.ID == "" {
		return nil
	}

	desired := normalizeSandboxIDs(sandboxIDs)
	value := ""
	if len(desired) > 0 {
		if node.Endpoint == "" {
			return nil
		}
		var err error
		value, err = marshalRedisBindingRecord(node, epoch)
		if err != nil {
			return err
		}
	}

	args := make([]any, 0, 7+len(desired))
	args = append(args,
		node.ID,
		value,
		int64(s.bindingTTL/time.Millisecond),
		s.keyPrefix,
		s.nodeIndexTTLMillis(),
		len(desired),
		epoch,
	)
	for _, sandboxID := range desired {
		args = append(args, sandboxID)
	}

	ctx, cancel := s.context()
	defer cancel()
	result, err := redisReconcileNodeScript.Run(ctx, s.client, []string{s.nodeKey(node.ID), s.epochKey()}, args...).Int()
	if err != nil {
		return fmt.Errorf("redis reconcile node bindings: %w", err)
	}
	if result == 0 {
		return ErrStaleBindingEpoch
	}
	return nil
}

func (s *RedisBindingStore) context() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), s.operationTimeout)
}

func (s *RedisBindingStore) bindingKey(sandboxID string) string {
	return s.keyPrefix + ":sandbox:" + sandboxID
}

func (s *RedisBindingStore) nodeKey(nodeID string) string {
	return s.keyPrefix + ":node:" + nodeID
}

func (s *RedisBindingStore) epochKey() string {
	return s.keyPrefix + ":epoch"
}

func (s *RedisBindingStore) nodeIndexTTLMillis() int64 {
	return int64(defaultRedisNodeIndexTTL / time.Millisecond)
}

func normalizeSandboxIDs(sandboxIDs []string) []string {
	seen := make(map[string]struct{}, len(sandboxIDs))
	result := make([]string, 0, len(sandboxIDs))
	for _, sandboxID := range sandboxIDs {
		sandboxID = strings.TrimSpace(sandboxID)
		if sandboxID == "" {
			continue
		}
		if _, ok := seen[sandboxID]; ok {
			continue
		}
		seen[sandboxID] = struct{}{}
		result = append(result, sandboxID)
	}
	return result
}

func marshalRedisBindingRecord(node Node, epoch int64) (string, error) {
	data, err := json.Marshal(redisBindingRecord{Node: node, Epoch: epoch})
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func parseRedisBindingBytes(raw []byte) (Node, bool) {
	var record redisBindingRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return Node{}, false
	}
	node := Node{
		ID:       strings.TrimSpace(record.Node.ID),
		Endpoint: strings.TrimSpace(record.Node.Endpoint),
	}
	if node.ID == "" || node.Endpoint == "" {
		return Node{}, false
	}
	return node, true
}

const redisLuaHelpers = `
local function parse_node_id(raw)
  if not raw then
    return nil
  end
  local ok, decoded = pcall(cjson.decode, raw)
  if not ok or not decoded or not decoded["node"] then
    return nil
  end
  local node_id = decoded["node"]["node_id"]
  if not node_id or node_id == "" then
    return nil
  end
  return node_id
end
`

const redisNextEpochScriptSource = `
local raw = redis.call("GET", KEYS[1])
if not raw then
  return 0
end
local current = tonumber(raw)
if not current then
  return redis.error_reply("binding epoch fence is invalid")
end
local next = current + 1
redis.call("SET", KEYS[1], next)
return next
`

const redisInstallEpochScriptSource = `
local raw = redis.call("GET", KEYS[1])
if raw then
  local current = tonumber(raw)
  if not current then
    return redis.error_reply("binding epoch fence is invalid")
  end
  local next = current + 1
  redis.call("SET", KEYS[1], next)
  return next
end
local candidate = tonumber(ARGV[1]) or 0
if candidate < 0 then
  candidate = 0
end
local next = candidate + 1
redis.call("SET", KEYS[1], next)
return next
`

const redisRecordBindingScriptSource = redisLuaHelpers + `
-- KEYS[1]: sandbox binding key, e.g. {prefix}:sandbox:{sandbox_id}
-- KEYS[2]: target node reverse-index set key, e.g. {prefix}:node:{node_id}
-- KEYS[3]: leader epoch fence key, e.g. {prefix}:epoch
-- ARGV[1]: binding value JSON ({"node":{"node_id":"...","endpoint":"..."},"epoch":N})
-- ARGV[2]: target node ID
-- ARGV[3]: sandbox ID
-- ARGV[4]: binding TTL in milliseconds
-- ARGV[5]: redis binding key prefix, used to remove stale reverse-index entries from old nodes
-- ARGV[6]: node reverse-index set TTL in milliseconds
-- ARGV[7]: leader epoch carried by this write
local raw_fence = redis.call("GET", KEYS[3])
if not raw_fence then
  return redis.error_reply("binding epoch fence missing")
end
local fence = tonumber(raw_fence)
if not fence then
  return redis.error_reply("binding epoch fence is invalid")
end
local epoch = tonumber(ARGV[7])
if not epoch then
  return redis.error_reply("binding epoch is invalid")
end
if epoch ~= fence then
  if epoch < fence then
    return 0
  end
  return redis.error_reply("binding epoch is ahead of fence")
end
local raw = redis.call("GET", KEYS[1])
local old_node_id = parse_node_id(raw)
if old_node_id and old_node_id ~= ARGV[2] then
  redis.call("SREM", ARGV[5] .. ":node:" .. old_node_id, ARGV[3])
end
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[4])
redis.call("SADD", KEYS[2], ARGV[3])
redis.call("PEXPIRE", KEYS[2], ARGV[6])
return 1
`

const redisReconcileNodeScriptSource = redisLuaHelpers + `
-- KEYS[1]: reconciled node reverse-index set key, e.g. {prefix}:node:{node_id}
-- KEYS[2]: leader epoch fence key, e.g. {prefix}:epoch
-- ARGV[1]: reconciled node ID
-- ARGV[2]: binding value JSON for this node ({"node":{"node_id":"...","endpoint":"..."},"epoch":N}); empty when desired_count is 0
-- ARGV[3]: binding TTL in milliseconds
-- ARGV[4]: redis binding key prefix, used to build sandbox binding keys and other node reverse-index keys
-- ARGV[5]: node reverse-index set TTL in milliseconds
-- ARGV[6]: desired sandbox ID count (N)
-- ARGV[7]: leader epoch carried by this write
-- ARGV[8..7+N]: desired sandbox IDs reported by the node heartbeat
local node_key = KEYS[1]
local node_id = ARGV[1]
local value = ARGV[2]
local ttl_ms = ARGV[3]
local key_prefix = ARGV[4]
local node_index_ttl_ms = ARGV[5]
local desired_count = tonumber(ARGV[6]) or 0
local epoch = tonumber(ARGV[7])
local raw_fence = redis.call("GET", KEYS[2])
if not raw_fence then
  return redis.error_reply("binding epoch fence missing")
end
local fence = tonumber(raw_fence)
if not fence then
  return redis.error_reply("binding epoch fence is invalid")
end
if not epoch then
  return redis.error_reply("binding epoch is invalid")
end
if epoch ~= fence then
  if epoch < fence then
    return 0
  end
  return redis.error_reply("binding epoch is ahead of fence")
end

local function binding_key(sandbox_id)
  return key_prefix .. ":sandbox:" .. sandbox_id
end

local function node_key_for(id)
  return key_prefix .. ":node:" .. id
end

local desired = {}
for i = 1, desired_count do
  local sandbox_id = ARGV[7 + i]
  desired[sandbox_id] = true
end

local current = redis.call("SMEMBERS", node_key)
for _, sandbox_id in ipairs(current) do
  if not desired[sandbox_id] then
    local old_node_id = parse_node_id(redis.call("GET", binding_key(sandbox_id)))
    if old_node_id == node_id then
      redis.call("DEL", binding_key(sandbox_id))
    end
    redis.call("SREM", node_key, sandbox_id)
  end
end

for sandbox_id, _ in pairs(desired) do
  local old_node_id = parse_node_id(redis.call("GET", binding_key(sandbox_id)))
  if old_node_id and old_node_id ~= node_id then
    redis.call("SREM", node_key_for(old_node_id), sandbox_id)
  end
  redis.call("SET", binding_key(sandbox_id), value, "PX", ttl_ms)
  redis.call("SADD", node_key, sandbox_id)
end

if desired_count > 0 then
  redis.call("PEXPIRE", node_key, node_index_ttl_ms)
end

if desired_count == 0 then
  redis.call("DEL", node_key)
end
return 1
`

var redisNextEpochScript = redis.NewScript(redisNextEpochScriptSource)
var redisInstallEpochScript = redis.NewScript(redisInstallEpochScriptSource)
var redisRecordBindingScript = redis.NewScript(redisRecordBindingScriptSource)
var redisReconcileNodeScript = redis.NewScript(redisReconcileNodeScriptSource)
