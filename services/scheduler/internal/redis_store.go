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
const defaultRedisRecoveryTimeout = 30 * time.Second
const defaultRedisBindingKeyPrefix = "agentenv:scheduler:bindings"
const defaultRedisNodeIndexTTL = time.Hour

type redisBindingRecord struct {
	Node  Node   `json:"node"`
	Epoch int64  `json:"epoch,omitempty"`
	Term  string `json:"term,omitempty"`
}

type redisFenceRecord struct {
	Epoch     int64  `json:"epoch"`
	Token     string `json:"token"`
	Term      string `json:"term,omitempty"`
	MaxTerm   string `json:"max_term,omitempty"`
	PrevEpoch int64  `json:"prev_epoch,omitempty"`
	PrevToken string `json:"prev_token,omitempty"`
}

type redisAllocationResult struct {
	Status  string `json:"status"`
	Epoch   int64  `json:"epoch"`
	Token   string `json:"token"`
	MaxTerm string `json:"max_term"`
}

type redisEpochState struct {
	MaxEpoch  int64  `json:"max_epoch,omitempty"`
	MaxTerm   string `json:"max_term,omitempty"`
	Mode      string `json:"mode,omitempty"`
	ModeEpoch int64  `json:"mode_epoch"`
	Token     string `json:"token,omitempty"`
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

func (s *RedisBindingStore) NextEpoch(term string) (FenceToken, error) {
	if term != "" && !validElectionTerm(term) {
		return FenceToken{}, fmt.Errorf("invalid election term %q", term)
	}
	ctx, cancel := s.context()
	defer cancel()
	state, err := s.readModeState(ctx)
	if err != nil {
		return FenceToken{}, fmt.Errorf("redis read binding epoch state: %w", err)
	}
	return s.nextEpochObserved(ctx, term, state.Mode, state.ModeEpoch)
}

func (s *RedisBindingStore) RecoverEpoch(failed FenceToken) (FenceToken, error) {
	if failed.Epoch <= 0 || failed.Token == "" {
		return FenceToken{}, errBindingRecoveryRequired
	}
	if failed.Term != "" && !validElectionTerm(failed.Term) {
		return FenceToken{}, fmt.Errorf("invalid election term %q", failed.Term)
	}
	candidateToken, err := newFenceToken()
	if err != nil {
		return FenceToken{}, err
	}
	ctx, cancel := s.context()
	res, err := s.runRecoverEpoch(ctx, failed, candidateToken, 0, "", false)
	cancel()
	if err != nil {
		return FenceToken{}, fmt.Errorf("redis recover binding epoch: %w", err)
	}
	if res.Status == "state_missing" {
		// Durable state is gone; live binding records are the only remaining
		// high-water mark. Scan them under the bounded recovery budget and
		// re-run the script with those floors. The script re-checks the fence
		// and state keys atomically, so a concurrent allocation or recovery
		// still wins over the scan.
		recoveryCtx, cancelRecovery := context.WithTimeout(context.Background(), defaultRedisRecoveryTimeout)
		defer cancelRecovery()
		maxEpoch, maxTerm, err := s.recoverBindingState(recoveryCtx)
		if err != nil {
			return FenceToken{}, fmt.Errorf("redis recover binding epoch: %w", err)
		}
		opCtx, cancelOp := s.context()
		defer cancelOp()
		res, err = s.runRecoverEpoch(opCtx, failed, candidateToken, maxEpoch, maxTerm, true)
		if err != nil {
			return FenceToken{}, fmt.Errorf("redis recover binding epoch: %w", err)
		}
	}
	switch res.Status {
	case "recovered":
		if res.Epoch <= 0 || res.Token == "" {
			return FenceToken{}, fmt.Errorf("binding epoch recovery returned an incomplete fence")
		}
		if res.MaxTerm != "" && !validElectionTerm(res.MaxTerm) {
			return FenceToken{}, fmt.Errorf("binding epoch recovery returned an invalid term %q", res.MaxTerm)
		}
		return FenceToken{Epoch: res.Epoch, Token: res.Token, Term: res.MaxTerm}, nil
	case "fence_present", "stale_epoch":
		return FenceToken{}, ErrStaleBindingEpoch
	case "stale_term":
		return FenceToken{}, ErrStaleElectionTerm
	case "mode_changed":
		return FenceToken{}, ErrBindingModeChanged
	default:
		return FenceToken{}, fmt.Errorf("unexpected binding epoch recovery status %q", res.Status)
	}
}

func (s *RedisBindingStore) runRecoverEpoch(ctx context.Context, failed FenceToken, candidateToken string, scannedEpoch int64, scannedTerm string, includeScan bool) (redisAllocationResult, error) {
	haveScan := "0"
	if includeScan {
		haveScan = "1"
	}
	raw, err := redisRecoverEpochScript.Run(ctx, s.client,
		[]string{s.epochKey(), s.epochStateKey()},
		failed.Epoch, failed.Token, failed.Term, candidateToken,
		scannedEpoch, scannedTerm, haveScan,
	).Text()
	if err != nil {
		return redisAllocationResult{}, err
	}
	var res redisAllocationResult
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		return redisAllocationResult{}, fmt.Errorf("decode binding epoch recovery: %w", err)
	}
	return res, nil
}

func (s *RedisBindingStore) nextEpochObserved(ctx context.Context, term string, expectedMode string, expectedModeEpoch int64) (FenceToken, error) {
	candidateToken, err := newFenceToken()
	if err != nil {
		return FenceToken{}, err
	}
	res, err := s.runAllocateEpoch(ctx, term, 0, candidateToken, "", expectedMode, expectedModeEpoch)
	if err != nil {
		return FenceToken{}, fmt.Errorf("redis allocate binding epoch: %w", err)
	}
	if res.Status == "absent" {
		// Only reached when the durable epoch state is uninitialized (fresh
		// store, first rollout, or state loss). Use a separate bounded
		// recovery budget with per-command deadlines instead of sharing the
		// operation timeout of the allocation scripts.
		recoveryCtx, cancelRecovery := context.WithTimeout(context.Background(), defaultRedisRecoveryTimeout)
		defer cancelRecovery()
		maxEpoch, maxTerm, err := s.recoverBindingState(recoveryCtx)
		if err != nil {
			return FenceToken{}, fmt.Errorf("redis recover binding epoch: %w", err)
		}
		opCtx, cancelOp := s.context()
		defer cancelOp()
		res, err = s.runAllocateEpoch(opCtx, term, maxEpoch+1, candidateToken, maxTerm, expectedMode, expectedModeEpoch)
		if err != nil {
			return FenceToken{}, fmt.Errorf("redis install binding epoch: %w", err)
		}
	}
	return allocationFenceToken(res)
}

func (s *RedisBindingStore) readModeState(ctx context.Context) (redisEpochState, error) {
	raw, err := s.client.Get(ctx, s.epochStateKey()).Bytes()
	if err == redis.Nil {
		return redisEpochState{}, nil
	}
	if err != nil {
		return redisEpochState{}, err
	}
	var state redisEpochState
	if err := json.Unmarshal(raw, &state); err != nil {
		return redisEpochState{}, fmt.Errorf("decode binding epoch state: %w", err)
	}
	if state.MaxEpoch < 0 {
		return redisEpochState{}, fmt.Errorf("binding epoch state has invalid max epoch %d", state.MaxEpoch)
	}
	if state.MaxTerm != "" && !validElectionTerm(state.MaxTerm) {
		return redisEpochState{}, fmt.Errorf("binding epoch state has invalid max term %q", state.MaxTerm)
	}
	if state.Mode != "" && state.Mode != "election" && state.Mode != "standalone" {
		return redisEpochState{}, fmt.Errorf("binding epoch state has invalid mode %q", state.Mode)
	}
	if state.ModeEpoch < 0 {
		return redisEpochState{}, fmt.Errorf("binding epoch state has invalid mode epoch %d", state.ModeEpoch)
	}
	return state, nil
}

func (s *RedisBindingStore) runAllocateEpoch(ctx context.Context, term string, candidateEpoch int64, candidateToken string, recoveredTerm string, expectedMode string, expectedModeEpoch int64) (redisAllocationResult, error) {
	raw, err := redisAllocateEpochScript.Run(ctx, s.client,
		[]string{s.epochKey(), s.epochStateKey()},
		term, candidateEpoch, candidateToken, recoveredTerm, expectedModeEpoch, expectedMode,
	).Text()
	if err != nil {
		return redisAllocationResult{}, err
	}
	var res redisAllocationResult
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		return redisAllocationResult{}, fmt.Errorf("decode binding epoch allocation: %w", err)
	}
	return res, nil
}

func allocationFenceToken(res redisAllocationResult) (FenceToken, error) {
	switch res.Status {
	case "existing", "installed", "advanced":
		if res.Epoch <= 0 || res.Token == "" {
			return FenceToken{}, fmt.Errorf("binding epoch allocation returned an incomplete fence")
		}
		if res.MaxTerm != "" && !validElectionTerm(res.MaxTerm) {
			return FenceToken{}, fmt.Errorf("binding epoch allocation returned an invalid term %q", res.MaxTerm)
		}
		return FenceToken{Epoch: res.Epoch, Token: res.Token, Term: res.MaxTerm}, nil
	case "stale_term":
		return FenceToken{}, ErrStaleElectionTerm
	case "mode_changed":
		return FenceToken{}, ErrBindingModeChanged
	default:
		return FenceToken{}, fmt.Errorf("unexpected binding epoch allocation status %q", res.Status)
	}
}

// recoverBindingState scans live bindings for the highest epoch and election
// term they carry. It runs only when the fence key is absent and durable state
// is uninitialized or missing, so both the monotonic epoch and the election
// term high-water mark survive key loss as long as any binding written under
// the newer term remains.
func (s *RedisBindingStore) recoverBindingState(ctx context.Context) (int64, string, error) {
	var cursor uint64
	var maxEpoch int64
	var maxTerm string
	pattern := s.keyPrefix + ":sandbox:*"
	for {
		scanCtx, cancelScan := context.WithTimeout(ctx, s.operationTimeout)
		keys, next, err := s.client.Scan(scanCtx, cursor, pattern, 1000).Result()
		cancelScan()
		if err != nil {
			return 0, "", err
		}
		if len(keys) > 0 {
			mgetCtx, cancelMGet := context.WithTimeout(ctx, s.operationTimeout)
			values, err := s.client.MGet(mgetCtx, keys...).Result()
			cancelMGet()
			if err != nil {
				return 0, "", err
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
				if err := json.Unmarshal(raw, &record); err != nil {
					continue
				}
				if record.Epoch > maxEpoch {
					maxEpoch = record.Epoch
				}
				if record.Term != "" && validElectionTerm(record.Term) && record.Term > maxTerm {
					maxTerm = record.Term
				}
			}
		}
		cursor = next
		if cursor == 0 {
			return maxEpoch, maxTerm, nil
		}
	}
}

func (s *RedisBindingStore) Record(sandboxID string, node Node, _ time.Time, token FenceToken) error {
	sandboxID = strings.TrimSpace(sandboxID)
	node.ID = strings.TrimSpace(node.ID)
	node.Endpoint = strings.TrimSpace(node.Endpoint)
	if sandboxID == "" || node.ID == "" || node.Endpoint == "" {
		return nil
	}
	value, err := marshalRedisBindingRecord(node, token.Epoch, token.Term)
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
		token.Epoch,
		token.Token,
	).Int()
	if err != nil {
		return wrapRedisBindingWriteError("redis record binding", err)
	}
	if result == 0 {
		return ErrStaleBindingEpoch
	}
	return nil
}

func (s *RedisBindingStore) ReconcileNode(node Node, sandboxIDs []string, _ time.Time, token FenceToken) error {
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
		value, err = marshalRedisBindingRecord(node, token.Epoch, token.Term)
		if err != nil {
			return err
		}
	}

	args := make([]any, 0, 8+len(desired))
	args = append(args,
		node.ID,
		value,
		int64(s.bindingTTL/time.Millisecond),
		s.keyPrefix,
		s.nodeIndexTTLMillis(),
		len(desired),
		token.Epoch,
		token.Token,
	)
	for _, sandboxID := range desired {
		args = append(args, sandboxID)
	}

	ctx, cancel := s.context()
	defer cancel()
	result, err := redisReconcileNodeScript.Run(ctx, s.client, []string{s.nodeKey(node.ID), s.epochKey()}, args...).Int()
	if err != nil {
		return wrapRedisBindingWriteError("redis reconcile node bindings", err)
	}
	if result == 0 {
		return ErrStaleBindingEpoch
	}
	return nil
}

func (s *RedisBindingStore) context() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), s.operationTimeout)
}

func wrapRedisBindingWriteError(operation string, err error) error {
	if err == nil {
		return nil
	}
	if strings.Contains(err.Error(), ErrBindingFenceMissing.Error()) {
		return fmt.Errorf("%w: %v", ErrBindingFenceMissing, err)
	}
	return fmt.Errorf("%s: %w", operation, err)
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

// epochStateKey holds durable allocation state: the election-term high-water
// mark, the token of the installed fence, the current mode and its transition
// epoch. The allocate script reads and advances it atomically with the fence
// key, so losing the fence cannot let a delayed allocator reinstall an older
// term or a pending allocation cross a mode transition, and recovery can
// require the failed token to match the last installed generation and token.
func (s *RedisBindingStore) epochStateKey() string {
	return s.keyPrefix + ":epoch:state"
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

func marshalRedisBindingRecord(node Node, epoch int64, term string) (string, error) {
	data, err := json.Marshal(redisBindingRecord{Node: node, Epoch: epoch, Term: term})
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

local function check_fence(raw_fence, write_epoch_raw, write_token)
  if not raw_fence then
    return nil, "binding epoch fence missing"
  end
  local ok, fence = pcall(cjson.decode, raw_fence)
  if not ok or type(fence) ~= "table" then
    return nil, "binding epoch fence is invalid"
  end
  local fence_epoch = tonumber(fence["epoch"])
  local fence_token = fence["token"]
  if not fence_epoch or not fence_token or fence_token == "" then
    return nil, "binding epoch fence is invalid"
  end
  local write_epoch = tonumber(write_epoch_raw)
  if not write_epoch or not write_token or write_token == "" then
    return false, nil
  end
  if write_epoch ~= fence_epoch or write_token ~= fence_token then
    return false, nil
  end
  return true, nil
end
`

const redisRecoverEpochScriptSource = `
-- KEYS[1]: leader epoch fence key, e.g. {prefix}:epoch
-- KEYS[2]: durable epoch state, e.g. {prefix}:epoch:state
-- ARGV[1]: epoch of the token whose write observed a missing fence
-- ARGV[2]: token of the failed writer
-- ARGV[3]: highest election term recorded in the failed writer's token ("" if none)
-- ARGV[4]: unique fence token for this recovery
-- ARGV[5]: highest epoch recovered from live bindings (0 when not scanned)
-- ARGV[6]: highest election term recovered from live bindings ("" when none)
-- ARGV[7]: "1" when ARGV[5..6] carry a live-binding scan for a missing state key
local failed_epoch = tonumber(ARGV[1]) or 0
local failed_token = ARGV[2] or ""
local failed_term = ARGV[3] or ""
local candidate_token = ARGV[4]
local scanned_epoch = tonumber(ARGV[5]) or 0
local scanned_term = ARGV[6] or ""
local have_scan = ARGV[7] == "1"
if failed_epoch <= 0 or failed_token == "" then
  return redis.error_reply("recovery requires the failed fence token")
end
local raw_fence = redis.call("GET", KEYS[1])
if raw_fence then
  local ok_fence, fence = pcall(cjson.decode, raw_fence)
  if not ok_fence or type(fence) ~= "table" then
    return redis.error_reply("binding epoch fence is invalid")
  end
  local fence_epoch = tonumber(fence["epoch"])
  local fence_token = fence["token"]
  if not fence_epoch or not fence_token or fence_token == "" then
    return redis.error_reply("binding epoch fence is invalid")
  end
  -- A committed recovery whose reply was lost is retried with the same failed
  -- token. Return the existing replacement only when this fence records that
  -- exact predecessor and the next generation.
  if fence_epoch == failed_epoch + 1 and
     tonumber(fence["prev_epoch"]) == failed_epoch and
     fence["prev_token"] == failed_token then
    return cjson.encode({status = "recovered", epoch = fence_epoch, token = fence_token, max_term = fence["max_term"] or ""})
  end
  return cjson.encode({status = "fence_present"})
end
local state = { max_epoch = 0, max_term = "", mode = "", mode_epoch = 0, token = "" }
local state_present = redis.call("EXISTS", KEYS[2]) == 1
local base_epoch = 0
local base_term = ""
local next_mode_epoch = 0
if state_present then
  local raw_state = redis.call("GET", KEYS[2])
  local ok_state, decoded_state = pcall(cjson.decode, raw_state)
  if not ok_state or type(decoded_state) ~= "table" then
    return redis.error_reply("binding epoch state is invalid")
  end
  state.max_epoch = tonumber(decoded_state["max_epoch"]) or 0
  state.max_term = decoded_state["max_term"] or ""
  state.mode = decoded_state["mode"] or ""
  state.mode_epoch = tonumber(decoded_state["mode_epoch"]) or 0
  state.token = decoded_state["token"] or ""
  if state.max_epoch < 0 or (state.max_term ~= "" and #state.max_term ~= 20) then
    return redis.error_reply("binding epoch state is invalid")
  end
  if state.mode ~= "" and state.mode ~= "election" and state.mode ~= "standalone" then
    return redis.error_reply("binding epoch state is invalid")
  end
  if type(state.token) ~= "string" then
    return redis.error_reply("binding epoch state is invalid")
  end
  -- The failed writer must be the token durable state last installed: both
  -- the generation and the token have to match, so another writer that owns
  -- the same epoch under a different token cannot be fenced out by an old one.
  if state.max_epoch ~= failed_epoch or state.token ~= failed_token then
    return cjson.encode({status = "stale_epoch"})
  end
  if state.max_term ~= "" and (failed_term == "" or state.max_term > failed_term) then
    return cjson.encode({status = "stale_term"})
  end
  if state.mode ~= "" and state.mode ~= "standalone" then
    return cjson.encode({status = "mode_changed"})
  end
  base_epoch = state.max_epoch
  base_term = state.max_term
  next_mode_epoch = state.mode_epoch
else
  -- Durable state is gone. Without it the high-water mark can only come from
  -- live binding records; fail closed until the caller supplies that scan.
  if not have_scan then
    return cjson.encode({status = "state_missing"})
  end
  if scanned_epoch < 0 or (scanned_term ~= "" and #scanned_term ~= 20) then
    return redis.error_reply("binding epoch scan result is invalid")
  end
  if scanned_epoch > failed_epoch then
    return cjson.encode({status = "stale_epoch"})
  end
  if scanned_term ~= "" and (failed_term == "" or scanned_term > failed_term) then
    return cjson.encode({status = "stale_term"})
  end
  base_epoch = scanned_epoch
  if failed_epoch > base_epoch then
    base_epoch = failed_epoch
  end
  base_term = scanned_term
  next_mode_epoch = 0
end
local stored_max_term = base_term
if failed_term > stored_max_term then
  stored_max_term = failed_term
end
local stored_epoch = base_epoch + 1
local record = {
  epoch = stored_epoch,
  token = candidate_token,
  term = "",
  max_term = stored_max_term,
  prev_epoch = failed_epoch,
  prev_token = failed_token,
}
redis.call("SET", KEYS[1], cjson.encode(record))
redis.call("SET", KEYS[2], cjson.encode({
  max_epoch = stored_epoch,
  max_term = stored_max_term,
  mode = "standalone",
  mode_epoch = next_mode_epoch,
  token = candidate_token,
}))
return cjson.encode({status = "recovered", epoch = stored_epoch, token = candidate_token, max_term = stored_max_term})
`

const redisAllocateEpochScriptSource = `
-- KEYS[1]: leader epoch fence key, e.g. {prefix}:epoch
-- KEYS[2]: durable epoch state, e.g. {prefix}:epoch:state
-- ARGV[1]: ordered election term (fixed-width decimal string); empty in single-writer mode
-- ARGV[2]: candidate epoch for installing over an absent fence (0 when not scanning)
-- ARGV[3]: unique fence token for this allocation
-- ARGV[4]: highest election term recovered from live bindings ("" if none)
-- ARGV[5]: mode epoch observed before this allocation started
-- ARGV[6]: mode observed before this allocation started ("" when the state was empty)
local raw = redis.call("GET", KEYS[1])
local term = ARGV[1]
local candidate_epoch = tonumber(ARGV[2]) or 0
local candidate_token = ARGV[3]
local recovered_term = ARGV[4] or ""
local expected_mode_epoch = tonumber(ARGV[5]) or 0
local expected_mode = ARGV[6] or ""
local state = { max_epoch = 0, max_term = "", mode = "", mode_epoch = 0 }
local raw_state = redis.call("GET", KEYS[2])
if raw_state then
  local ok_state, decoded_state = pcall(cjson.decode, raw_state)
  if not ok_state or type(decoded_state) ~= "table" then
    return redis.error_reply("binding epoch state is invalid")
  end
  state.max_epoch = tonumber(decoded_state["max_epoch"]) or 0
  state.max_term = decoded_state["max_term"] or ""
  state.mode = decoded_state["mode"] or ""
  state.mode_epoch = tonumber(decoded_state["mode_epoch"]) or 0
  if state.max_epoch < 0 or (state.max_term ~= "" and #state.max_term ~= 20) then
    return redis.error_reply("binding epoch state is invalid")
  end
  if state.mode ~= "" and state.mode ~= "election" and state.mode ~= "standalone" then
    return redis.error_reply("binding epoch state is invalid")
  end
end
local caller_mode = "standalone"
if term ~= "" then
  caller_mode = "election"
end
local observed_changed = expected_mode ~= state.mode or
  (expected_mode ~= "" and expected_mode_epoch ~= state.mode_epoch)
if observed_changed then
  -- Two same-mode callers may observe an empty store before either installs;
  -- term ordering decides between them. An opposite-mode caller observed
  -- before initialization is rejected.
  local same_mode_initialization = expected_mode == "" and expected_mode_epoch == 0 and
    state.mode == caller_mode and state.mode_epoch == 0
  if not same_mode_initialization then
    return cjson.encode({status = "mode_changed"})
  end
end
local next_mode_epoch = state.mode_epoch
if state.mode ~= "" and state.mode ~= caller_mode then
  next_mode_epoch = state.mode_epoch + 1
end
local function max_term(a, b)
  if a == "" then
    return b
  end
  if b == "" then
    return a
  end
  if a > b then
    return a
  end
  return b
end
local function max_epoch_value(a, b)
  if a > b then
    return a
  end
  return b
end
local function save_state(max_epoch_value_arg, max_term_value, token_value)
  local encoded = cjson.encode({
    max_epoch = max_epoch_value_arg,
    max_term = max_term_value,
    mode = caller_mode,
    mode_epoch = next_mode_epoch,
    token = token_value,
  })
  redis.call("SET", KEYS[2], encoded)
end
local function reply(status, epoch, token, max_term_value)
  save_state(max_epoch_value(state.max_epoch, epoch), max_term_value, token)
  return cjson.encode({status = status, epoch = epoch, token = token, max_term = max_term_value})
end
if not raw then
  local state_initialized = state.max_epoch > 0 or state.max_term ~= "" or
    state.mode ~= "" or state.mode_epoch > 0
  if candidate_epoch <= 0 then
    if not state_initialized then
      return cjson.encode({status = "absent"})
    end
    candidate_epoch = state.max_epoch + 1
    recovered_term = max_term(state.max_term, recovered_term)
  end
  local effective_max = max_term(state.max_term, recovered_term)
  if term ~= "" and effective_max ~= "" and term <= effective_max then
    return cjson.encode({status = "stale_term"})
  end
  local stored_max = max_term(effective_max, term)
  local stored_epoch = max_epoch_value(candidate_epoch, state.max_epoch + 1)
  local record = {
    epoch = stored_epoch,
    token = candidate_token,
    term = term,
    max_term = stored_max,
  }
  redis.call("SET", KEYS[1], cjson.encode(record))
  return reply("installed", stored_epoch, candidate_token, stored_max)
end
local ok, fence = pcall(cjson.decode, raw)
if not ok or type(fence) ~= "table" then
  return redis.error_reply("binding epoch fence is invalid")
end
local fence_epoch = tonumber(fence["epoch"])
local fence_token = fence["token"]
local fence_term = fence["term"] or ""
local fence_max_term = fence["max_term"] or ""
if not fence_epoch or not fence_token or fence_token == "" then
  return redis.error_reply("binding epoch fence is invalid")
end
local effective_max = max_term(max_term(fence_max_term, state.max_term), recovered_term)
if term ~= "" and effective_max ~= "" then
  if term < effective_max then
    return cjson.encode({status = "stale_term"})
  end
  if term == effective_max then
    if fence_term ~= term then
      return cjson.encode({status = "stale_term"})
    end
    if state.mode ~= "" and state.mode ~= caller_mode then
      return cjson.encode({status = "mode_changed"})
    end
    return reply("existing", fence_epoch, fence_token, effective_max)
  end
end
local next_epoch = fence_epoch + 1
local next_term = ""
local next_max_term = effective_max
if term ~= "" then
  next_term = term
  next_max_term = term
end
local record = {
  epoch = next_epoch,
  token = candidate_token,
  term = next_term,
  max_term = next_max_term,
}
redis.call("SET", KEYS[1], cjson.encode(record))
return reply("advanced", next_epoch, candidate_token, next_max_term)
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
-- ARGV[8]: unique fence token carried by this write
local allowed, fence_err = check_fence(redis.call("GET", KEYS[3]), ARGV[7], ARGV[8])
if fence_err then
  return redis.error_reply(fence_err)
end
if not allowed then
  return 0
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
-- ARGV[8]: unique fence token carried by this write
-- ARGV[9..8+N]: desired sandbox IDs reported by the node heartbeat
local node_key = KEYS[1]
local node_id = ARGV[1]
local value = ARGV[2]
local ttl_ms = ARGV[3]
local key_prefix = ARGV[4]
local node_index_ttl_ms = ARGV[5]
local desired_count = tonumber(ARGV[6]) or 0
local allowed, fence_err = check_fence(redis.call("GET", KEYS[2]), ARGV[7], ARGV[8])
if fence_err then
  return redis.error_reply(fence_err)
end
if not allowed then
  return 0
end

local function binding_key(sandbox_id)
  return key_prefix .. ":sandbox:" .. sandbox_id
end

local function node_key_for(id)
  return key_prefix .. ":node:" .. id
end

local desired = {}
for i = 1, desired_count do
  local sandbox_id = ARGV[8 + i]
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

var redisAllocateEpochScript = redis.NewScript(redisAllocateEpochScriptSource)
var redisRecoverEpochScript = redis.NewScript(redisRecoverEpochScriptSource)
var redisRecordBindingScript = redis.NewScript(redisRecordBindingScriptSource)
var redisReconcileNodeScript = redis.NewScript(redisReconcileNodeScriptSource)
