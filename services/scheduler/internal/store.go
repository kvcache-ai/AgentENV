package scheduler

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"iter"
	"strings"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
)

var ErrStaleBindingEpoch = errors.New("binding write fenced by a newer leader epoch")
var ErrStaleElectionTerm = errors.New("binding epoch allocation fenced by a newer election term")
var ErrBindingModeChanged = errors.New("binding epoch allocation raced a mode transition")
var ErrBindingFenceMissing = errors.New("binding epoch fence missing")
var errBindingRecoveryRequired = errors.New("binding fence recovery requires a failed fence token")

const defaultBindingTTL = 30 * time.Second
const defaultArtifactStoreCapacity = 1_000_000

// FenceToken identifies one binding-store leadership acquisition. Epoch is a
// monotonic counter; Token is unique per acquisition so a delayed write cannot
// match a reissued epoch after the fence key is lost and recovered from live
// bindings that do not include the previous acquisition. Term is the highest
// election term installed at this store (empty for standalone-only stores) and
// is recorded with each binding so term recovery survives a lost fence key.
type FenceToken struct {
	Epoch int64
	Token string
	Term  string
}

// electionTermWidth is the fixed-width decimal rendering of a Lease
// resourceVersion used as the ordered election term, so Redis scripts can
// compare terms lexicographically.
const electionTermWidth = 20

func formatElectionTerm(version uint64) string {
	return fmt.Sprintf("%0*d", electionTermWidth, version)
}

func validElectionTerm(term string) bool {
	if len(term) != electionTermWidth {
		return false
	}
	for i := 0; i < len(term); i++ {
		if term[i] < '0' || term[i] > '9' {
			return false
		}
	}
	return true
}

type BindingStore interface {
	Get(sandboxID string, now time.Time) (Node, bool, error)
	Record(sandboxID string, node Node, now time.Time, token FenceToken) error
	ReconcileNode(node Node, sandboxIDs []string, now time.Time, token FenceToken) error
	// NextEpoch allocates the next fence token. Elections pass the ordered
	// election term observed at acquisition; an empty term is single-writer
	// mode, which advances without a term guard.
	NextEpoch(term string) (FenceToken, error)
	// RecoverEpoch installs a replacement token after a write with failed
	// reported a missing fence. It requires the fence to still be absent (or
	// to hold this failed token's installed replacement) and durable state to
	// identify the failed token or its recorded recovery predecessor. Missing
	// durable state fails closed, and ordinary allocations clear the recorded
	// predecessor.
	RecoverEpoch(failed FenceToken) (FenceToken, error)
}

type ArtifactStore interface {
	Record(clusterID string, backend string, key string, nodeID string)
	Forget(clusterID string, backend string, key string, nodeID string)
	Lookup(clusterID string, backend string, key string) iter.Seq[string]
	ForgetNode(nodeID string)
}

type bindingRecord struct {
	node      Node
	expiresAt time.Time
}

type InMemoryBindingStore struct {
	mu          sync.Mutex
	bindingTTL  time.Duration
	fence       FenceToken
	fenceTerm   string
	lastToken   string
	prevEpoch   int64
	prevToken   string
	maxTerm     string
	mode        string
	modeEpoch   int64
	maxEpoch    int64
	bindings    map[string]bindingRecord
	nodeBinding map[string]map[string]struct{}
}

func NewInMemoryBindingStore(bindingTTL time.Duration) *InMemoryBindingStore {
	if bindingTTL <= 0 {
		bindingTTL = defaultBindingTTL
	}
	return &InMemoryBindingStore{
		bindingTTL:  bindingTTL,
		bindings:    make(map[string]bindingRecord),
		nodeBinding: make(map[string]map[string]struct{}),
	}
}

func (s *InMemoryBindingStore) Get(sandboxID string, now time.Time) (Node, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, ok := s.bindings[sandboxID]
	if !ok {
		return Node{}, false, nil
	}
	if !record.expiresAt.After(now) {
		s.deleteLocked(sandboxID)
		return Node{}, false, nil
	}
	return record.node, true, nil
}

func (s *InMemoryBindingStore) NextEpoch(term string) (FenceToken, error) {
	expectedMode, expectedModeEpoch := s.observedMode()
	return s.nextEpochObserved(term, expectedMode, expectedModeEpoch)
}

func (s *InMemoryBindingStore) observedMode() (string, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mode, s.modeEpoch
}

func (s *InMemoryBindingStore) nextEpochObserved(term string, expectedMode string, expectedModeEpoch int64) (FenceToken, error) {
	if term != "" && !validElectionTerm(term) {
		return FenceToken{}, fmt.Errorf("invalid election term %q", term)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	callerMode := "standalone"
	if term != "" {
		callerMode = "election"
	}
	if expectedMode != s.mode || (expectedMode != "" && expectedModeEpoch != s.modeEpoch) {
		// Two same-mode callers may both observe an empty store; term
		// ordering decides between them. An opposite-mode caller observed
		// before initialization is rejected.
		sameModeInitialization := expectedMode == "" && expectedModeEpoch == 0 &&
			s.mode == callerMode && s.modeEpoch == 0
		if !sameModeInitialization {
			return FenceToken{}, ErrBindingModeChanged
		}
	}
	if term != "" && s.maxTerm != "" {
		if term < s.maxTerm {
			return FenceToken{}, ErrStaleElectionTerm
		}
		if term == s.maxTerm {
			if s.fenceTerm != term {
				return FenceToken{}, ErrStaleElectionTerm
			}
			if s.mode != "" && s.mode != callerMode {
				return FenceToken{}, ErrBindingModeChanged
			}
			s.prevEpoch = 0
			s.prevToken = ""
			return s.fence, nil
		}
	}
	token, err := newFenceToken()
	if err != nil {
		return FenceToken{}, err
	}
	if s.mode == "" {
		s.mode = callerMode
	} else if s.mode != callerMode {
		s.modeEpoch++
		s.mode = callerMode
	}
	nextEpoch := s.fence.Epoch + 1
	if s.maxEpoch >= nextEpoch {
		nextEpoch = s.maxEpoch + 1
	}
	s.fence = FenceToken{Epoch: nextEpoch, Token: token}
	s.maxEpoch = nextEpoch
	s.lastToken = token
	s.prevEpoch = 0
	s.prevToken = ""
	if term != "" {
		s.fenceTerm = term
		s.maxTerm = term
	} else {
		s.fenceTerm = ""
	}
	s.fence.Term = s.maxTerm
	return s.fence, nil
}

func (s *InMemoryBindingStore) RecoverEpoch(failed FenceToken) (FenceToken, error) {
	if failed.Epoch <= 0 || failed.Token == "" {
		return FenceToken{}, errBindingRecoveryRequired
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fence.Epoch != 0 || s.fence.Token != "" {
		if s.fence.Epoch == failed.Epoch+1 && s.prevEpoch == failed.Epoch && s.prevToken == failed.Token {
			return s.fence, nil
		}
		return FenceToken{}, ErrStaleBindingEpoch
	}
	// Recovery replaces a missing fence only for the writer that last owned
	// the durable generation and token; a different token at the same epoch
	// belongs to another writer and must not be fenced out.
	if s.maxEpoch == failed.Epoch && s.lastToken == failed.Token {
		if s.maxTerm != "" && (failed.Term == "" || s.maxTerm > failed.Term) {
			return FenceToken{}, ErrStaleElectionTerm
		}
		if s.mode != "" && s.mode != "standalone" {
			return FenceToken{}, ErrBindingModeChanged
		}
		token, err := newFenceToken()
		if err != nil {
			return FenceToken{}, err
		}
		nextEpoch := s.maxEpoch + 1
		nextMaxTerm := s.maxTerm
		if failed.Term > nextMaxTerm {
			nextMaxTerm = failed.Term
		}
		s.mode = "standalone"
		s.fenceTerm = ""
		s.maxTerm = nextMaxTerm
		s.maxEpoch = nextEpoch
		s.lastToken = token
		s.prevEpoch = failed.Epoch
		s.prevToken = failed.Token
		s.fence = FenceToken{Epoch: nextEpoch, Token: token, Term: nextMaxTerm}
		return s.fence, nil
	}
	// The committed recovery's reply was lost and its replacement fence was
	// lost too. Durable state still records this failed token as the
	// predecessor of the installed replacement, so restore it until an ordinary
	// allocation clears the predecessor.
	if s.maxEpoch == failed.Epoch+1 && s.prevEpoch == failed.Epoch && s.prevToken == failed.Token && s.lastToken != "" {
		if s.maxTerm != failed.Term {
			return FenceToken{}, ErrStaleElectionTerm
		}
		if s.mode != "" && s.mode != "standalone" {
			return FenceToken{}, ErrBindingModeChanged
		}
		s.fence = FenceToken{Epoch: s.maxEpoch, Token: s.lastToken, Term: s.maxTerm}
		return s.fence, nil
	}
	return FenceToken{}, ErrStaleBindingEpoch
}

// checkFenceLocked verifies a write token against the current acquisition.
// The zero token matches the zero fence so a store that never allocated a
// token keeps its pre-fencing behavior.
func (s *InMemoryBindingStore) checkFenceLocked(token FenceToken) error {
	if token == s.fence {
		return nil
	}
	if token.Epoch > s.fence.Epoch {
		return fmt.Errorf("binding store epoch %d is ahead of current fence %d", token.Epoch, s.fence.Epoch)
	}
	return ErrStaleBindingEpoch
}

func newFenceToken() (string, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate binding fence token: %w", err)
	}
	return hex.EncodeToString(raw), nil
}

func (s *InMemoryBindingStore) Record(sandboxID string, node Node, now time.Time, token FenceToken) error {
	sandboxID = strings.TrimSpace(sandboxID)
	if sandboxID == "" {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkFenceLocked(token); err != nil {
		return err
	}
	s.upsertLocked(sandboxID, node, now)
	return nil
}

func (s *InMemoryBindingStore) ReconcileNode(node Node, sandboxIDs []string, now time.Time, token FenceToken) error {
	normalized := make(map[string]struct{}, len(sandboxIDs))
	for _, sandboxID := range sandboxIDs {
		sandboxID = strings.TrimSpace(sandboxID)
		if sandboxID == "" {
			continue
		}
		normalized[sandboxID] = struct{}{}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkFenceLocked(token); err != nil {
		return err
	}

	if len(normalized) == 0 {
		if bindings, ok := s.nodeBinding[node.ID]; ok {
			for sandboxID := range bindings {
				s.deleteLocked(sandboxID)
			}
		}
		return nil
	}

	expiresAt := now.Add(s.bindingTTL)
	for sandboxID := range normalized {
		s.upsertLockedWithExpiry(sandboxID, node, expiresAt)
	}

	current := s.nodeBinding[node.ID]
	if len(current) == 0 {
		return nil
	}

	for sandboxID := range current {
		if _, ok := normalized[sandboxID]; ok {
			continue
		}
		s.deleteLocked(sandboxID)
	}
	return nil
}

func (s *InMemoryBindingStore) upsertLocked(sandboxID string, node Node, now time.Time) {
	s.upsertLockedWithExpiry(sandboxID, node, now.Add(s.bindingTTL))
}

func (s *InMemoryBindingStore) upsertLockedWithExpiry(sandboxID string, node Node, expiresAt time.Time) {
	if existing, ok := s.bindings[sandboxID]; ok && existing.node.ID != node.ID {
		s.removeNodeBindingLocked(existing.node.ID, sandboxID)
	}

	if _, ok := s.nodeBinding[node.ID]; !ok {
		s.nodeBinding[node.ID] = make(map[string]struct{})
	}
	s.nodeBinding[node.ID][sandboxID] = struct{}{}
	s.bindings[sandboxID] = bindingRecord{
		node:      node,
		expiresAt: expiresAt,
	}
}

func (s *InMemoryBindingStore) deleteLocked(sandboxID string) {
	record, ok := s.bindings[sandboxID]
	if !ok {
		return
	}
	delete(s.bindings, sandboxID)
	s.removeNodeBindingLocked(record.node.ID, sandboxID)
}

func (s *InMemoryBindingStore) removeNodeBindingLocked(nodeID string, sandboxID string) {
	bindings, ok := s.nodeBinding[nodeID]
	if !ok {
		return
	}
	delete(bindings, sandboxID)
	if len(bindings) == 0 {
		delete(s.nodeBinding, nodeID)
	}
}

type artifactIndexKey struct {
	clusterID string
	backend   string
	key       string
}

type InMemoryArtifactStore struct {
	mu       sync.RWMutex
	entries  map[artifactIndexKey]map[string]struct{}
	nodeKeys map[string]map[artifactIndexKey]struct{}
	lru      *lru.Cache[artifactIndexKey, struct{}]
}

func NewInMemoryArtifactStore(capacity int) *InMemoryArtifactStore {
	if capacity <= 0 {
		capacity = defaultArtifactStoreCapacity
	}

	store := &InMemoryArtifactStore{
		entries:  make(map[artifactIndexKey]map[string]struct{}),
		nodeKeys: make(map[string]map[artifactIndexKey]struct{}),
	}
	cache, err := lru.NewWithEvict(capacity, store.evictLocked)
	if err != nil {
		panic(err)
	}
	store.lru = cache
	return store
}

func (s *InMemoryArtifactStore) Record(clusterID string, backend string, key string, nodeID string) {
	indexKey, ok := normalizeArtifactIndexKey(clusterID, backend, key)
	nodeID = strings.TrimSpace(nodeID)
	if !ok || nodeID == "" {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.entries[indexKey]; !ok {
		s.entries[indexKey] = make(map[string]struct{})
	}
	s.entries[indexKey][nodeID] = struct{}{}

	if _, ok := s.nodeKeys[nodeID]; !ok {
		s.nodeKeys[nodeID] = make(map[artifactIndexKey]struct{})
	}
	s.nodeKeys[nodeID][indexKey] = struct{}{}
	s.lru.Add(indexKey, struct{}{})
}

func (s *InMemoryArtifactStore) Forget(clusterID string, backend string, key string, nodeID string) {
	indexKey, ok := normalizeArtifactIndexKey(clusterID, backend, key)
	nodeID = strings.TrimSpace(nodeID)
	if !ok || nodeID == "" {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.forgetLocked(indexKey, nodeID)
}

func (s *InMemoryArtifactStore) Lookup(clusterID string, backend string, key string) iter.Seq[string] {
	indexKey, ok := normalizeArtifactIndexKey(clusterID, backend, key)
	return func(yield func(string) bool) {
		if !ok {
			return
		}

		s.mu.RLock()
		defer s.mu.RUnlock()
		nodes := s.entries[indexKey]
		if len(nodes) == 0 {
			return
		}
		s.lru.Get(indexKey)
		for nodeID := range nodes {
			if !yield(nodeID) {
				return
			}
		}
	}
}

func (s *InMemoryArtifactStore) ForgetNode(nodeID string) {
	nodeID = strings.TrimSpace(nodeID)
	if nodeID == "" {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	keys := s.nodeKeys[nodeID]
	for indexKey := range keys {
		if nodes := s.entries[indexKey]; len(nodes) > 0 {
			delete(nodes, nodeID)
			if len(nodes) == 0 {
				s.removeArtifactKeyLocked(indexKey)
			}
		}
	}
	delete(s.nodeKeys, nodeID)
}

func (s *InMemoryArtifactStore) forgetLocked(indexKey artifactIndexKey, nodeID string) {
	if nodes := s.entries[indexKey]; len(nodes) > 0 {
		delete(nodes, nodeID)
		if len(nodes) == 0 {
			s.removeArtifactKeyLocked(indexKey)
		}
	}

	if keys := s.nodeKeys[nodeID]; len(keys) > 0 {
		delete(keys, indexKey)
		if len(keys) == 0 {
			delete(s.nodeKeys, nodeID)
		}
	}
}

func (s *InMemoryArtifactStore) removeArtifactKeyLocked(indexKey artifactIndexKey) {
	delete(s.entries, indexKey)
	s.lru.Remove(indexKey)
}

// evictLocked runs from LRU callbacks while callers hold s.mu's write lock.
func (s *InMemoryArtifactStore) evictLocked(indexKey artifactIndexKey, _ struct{}) {
	nodes := s.entries[indexKey]
	delete(s.entries, indexKey)
	for nodeID := range nodes {
		if keys := s.nodeKeys[nodeID]; len(keys) > 0 {
			delete(keys, indexKey)
			if len(keys) == 0 {
				delete(s.nodeKeys, nodeID)
			}
		}
	}
}

func normalizeArtifactIndexKey(clusterID string, backend string, key string) (artifactIndexKey, bool) {
	indexKey := artifactIndexKey{
		clusterID: strings.TrimSpace(clusterID),
		backend:   strings.TrimSpace(backend),
		key:       strings.TrimSpace(key),
	}
	return indexKey, indexKey.clusterID != "" && indexKey.backend != "" && indexKey.key != ""
}
