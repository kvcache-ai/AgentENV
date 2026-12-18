package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"go.uber.org/zap"
)

const maxCursorSandboxID = "ffffffff-ffff-ffff-ffff-ffffffffffff"

// clusterListCursorTimeFormat matches the node API, which always writes nine
// fraction digits in UTC.
const clusterListCursorTimeFormat = "2006-01-02T15:04:05.000000000Z07:00"

const (
	// headerAllowPartial is the request header with which the caller of a
	// cluster list accepts a list without the sandboxes of the nodes that
	// did not answer. Its value is "true" or "false".
	headerAllowPartial = "x-agentenv-allow-partial"
	// headerUnreachableNodeCount and headerUnreachableNodes mark a partial
	// cluster list. A complete list carries neither. The count is exact. The
	// node IDs are percent-encoded, separated by commas, and at most
	// maxUnreachableNodeIDs of them are listed, so that the header stays
	// small when many nodes fail at once.
	headerUnreachableNodeCount = "x-agentenv-unreachable-node-count"
	headerUnreachableNodes     = "x-agentenv-unreachable-nodes"
	maxUnreachableNodeIDs      = 32
)

type listedSandbox struct {
	payload   json.RawMessage
	sandboxID string
	startedAt time.Time
	state     string
}

type listedSandboxIndex struct {
	SandboxID string    `json:"sandboxID"`
	StartedAt time.Time `json:"startedAt"`
	State     string    `json:"state"`
}

func (s *listedSandbox) UnmarshalJSON(data []byte) error {
	var index listedSandboxIndex
	if err := json.Unmarshal(data, &index); err != nil {
		return err
	}

	// Keep the node response opaque so additive API fields survive aggregation.
	s.payload = append(s.payload[:0], data...)
	s.sandboxID = index.SandboxID
	s.startedAt = index.StartedAt
	s.state = index.State
	return nil
}

func (s listedSandbox) MarshalJSON() ([]byte, error) {
	if len(s.payload) == 0 {
		return nil, errors.New("listed sandbox payload is empty")
	}
	return s.payload, nil
}

type clusterListResult struct {
	nodeID string
	items  []listedSandbox
	err    error
}

type clusterListStatusError struct {
	statusCode int
	message    string
}

func (e *clusterListStatusError) Error() string {
	return e.message
}

func isClusterListRequest(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	switch canonicalClusterListPath(r.URL.Path) {
	case "/sandboxes", "/v2/sandboxes":
		return true
	default:
		return false
	}
}

func canonicalClusterListPath(path string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(path), "/")
	if trimmed == "" {
		return "/"
	}
	return trimmed
}

func (s *Server) handleClusterList(w http.ResponseWriter, r *http.Request, routingCtx context.Context) {
	allowPartial, err := parseClusterListAllowPartial(r)
	if err != nil {
		http.Error(w, fmt.Sprintf("invalid %s: %v", headerAllowPartial, err), http.StatusBadRequest)
		return
	}

	descending := true
	var limit *int
	var nextToken string
	if canonicalClusterListPath(r.URL.Path) == "/v2/sandboxes" {
		var err error
		descending, err = parseClusterListOrder(r)
		if err != nil {
			http.Error(w, fmt.Sprintf("invalid order: %v", err), http.StatusBadRequest)
			return
		}
		limit, err = parseClusterListLimit(r)
		if err != nil {
			http.Error(w, fmt.Sprintf("invalid limit: %v", err), http.StatusBadRequest)
			return
		}
		nextToken = r.URL.Query().Get("nextToken")
		if strings.TrimSpace(nextToken) != "" {
			if _, _, err := parseClusterListNextToken(nextToken, descending); err != nil {
				http.Error(w, fmt.Sprintf("invalid next token: %v", err), http.StatusBadRequest)
				return
			}
		}
	}

	rpcStart := time.Now()
	resp, err := s.scheduler.ListNodes(routingCtx, &schedulerv1.ListNodesRequest{})
	recordGatewaySchedulerRPC("ListNodes", rpcStart, err)
	if err != nil {
		s.writeSchedulerError(w, err)
		return
	}

	items, unreachable, err := s.fetchClusterList(routingCtx, r, resp.GetNodes(), descending, allowPartial)
	if err != nil {
		if statusErr, ok := clusterListRequestError(err); ok {
			http.Error(w, statusErr.message, statusErr.statusCode)
			return
		}

		s.logger.Warn("cluster sandbox list failed",
			zap.Error(err),
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
		)
		http.Error(w, "cluster list unavailable", http.StatusBadGateway)
		return
	}
	unreachableIDs := unreachableNodeIDs(unreachable)
	if len(unreachableIDs) > 0 {
		s.logger.Warn("cluster sandbox list is partial",
			zap.Int("unreachable_node_count", len(unreachableIDs)),
			zap.Strings("unreachable_nodes", unreachableIDs[:min(len(unreachableIDs), maxUnreachableNodeIDs)]),
			zap.NamedError("first_error", unreachable[0].err),
			zap.String("method", r.Method),
			zap.String("path", r.URL.Path),
		)
	}

	w.Header().Set("Content-Type", "application/json")
	if canonicalClusterListPath(r.URL.Path) != "/v2/sandboxes" {
		setUnreachableNodeHeaders(w.Header(), unreachableIDs)
		s.writeJSON(w, http.StatusOK, items)
		return
	}

	page, nextToken, err := paginateListedSandboxes(items, nextToken, limit, descending)
	if err != nil {
		http.Error(w, fmt.Sprintf("invalid next token: %v", err), http.StatusBadRequest)
		return
	}
	if nextToken != "" {
		w.Header().Set("x-next-token", nextToken)
	}
	if clusterListIncludesRunning(r) {
		w.Header().Set("x-total-running", strconv.Itoa(runningSandboxCount(items)))
	}
	setUnreachableNodeHeaders(w.Header(), unreachableIDs)
	s.writeJSON(w, http.StatusOK, page)
}

// fetchClusterList asks every node for its sandboxes and merges the answers.
//
// Without allowPartial the first node that fails ends the list with its
// error. With allowPartial a failed node is left out of the list and returned
// in unreachable, sorted by node ID: a node that cannot be reached, that
// passes the time limit of a node call, that answers 5xx, or whose body does
// not decode. Two kinds of failure end the list with an error in both modes:
// a node that answers 4xx, because the request itself is then wrong, and a
// list that no node answered, because nothing is left to return.
func (s *Server) fetchClusterList(ctx context.Context, incoming *http.Request, nodes []*schedulerv1.Node, descending, allowPartial bool) (items []listedSandbox, unreachable []clusterListResult, err error) {
	if len(nodes) == 0 {
		return nil, nil, fmt.Errorf("no scheduler nodes available")
	}

	callerCtx := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make(chan clusterListResult, len(nodes))
	var wg sync.WaitGroup

	for _, node := range nodes {
		node := node
		wg.Add(1)
		go func() {
			defer wg.Done()
			items, err := s.fetchNodeClusterList(ctx, incoming, node)
			if err != nil {
				// Send the failure before canceled peers can report their errors.
				results <- clusterListResult{
					nodeID: node.GetNodeId(),
					err:    fmt.Errorf("node %s list failed: %w", node.GetNodeId(), err),
				}
				if _, requestError := clusterListRequestError(err); requestError || !allowPartial {
					cancel()
				}
				return
			}
			results <- clusterListResult{items: items}
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	merged := make([]listedSandbox, 0)
	var failed []clusterListResult
	for result := range results {
		if result.err != nil {
			failed = append(failed, result)
			continue
		}
		merged = append(merged, result.items...)
	}
	if len(failed) > 0 {
		// A caller that has left reads no answer, and the calls it canceled
		// say nothing about their nodes.
		callerLeft := errors.Is(callerCtx.Err(), context.Canceled)
		if !allowPartial || callerLeft {
			return nil, nil, failed[0].err
		}
		for _, result := range failed {
			if _, requestError := clusterListRequestError(result.err); requestError {
				return nil, nil, result.err
			}
		}
		if len(failed) == len(nodes) {
			return nil, nil, failed[0].err
		}
		sort.Slice(failed, func(i, j int) bool { return failed[i].nodeID < failed[j].nodeID })
	}

	sortListedSandboxes(merged, descending)
	return dedupListedSandboxes(merged), failed, nil
}

// fetchNodeClusterList reads the sandbox list of one node. The call, the read
// of the body included, ends after clusterListNodeTimeout.
func (s *Server) fetchNodeClusterList(ctx context.Context, incoming *http.Request, node *schedulerv1.Node) ([]listedSandbox, error) {
	if s.clusterListNodeTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.clusterListNodeTimeout)
		defer cancel()
	}

	target, err := joinUpstream(
		node.GetEndpoint(),
		incoming.URL.Path,
		requestEscapedPath(incoming),
		clusterListRawQuery(incoming),
	)
	if err != nil {
		return nil, fmt.Errorf("build upstream url: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, fmt.Errorf("build upstream request: %w", err)
	}
	req.Header = incoming.Header.Clone()
	req.Host = incoming.Host
	injectForwardedHeaders(req.Header, incoming)

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("perform upstream request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &clusterListStatusError{
			statusCode: resp.StatusCode,
			message:    http.StatusText(resp.StatusCode),
		}
	}

	items := make([]listedSandbox, 0)
	if err := json.NewDecoder(resp.Body).Decode(&items); err != nil {
		return nil, fmt.Errorf("decode upstream response: %w", err)
	}
	return items, nil
}

// clusterListRequestError returns the 4xx answer of a node that err holds, if
// any. A 4xx means that the request is wrong, so it fails the whole list in
// every mode and the caller gets the node's status.
func clusterListRequestError(err error) (*clusterListStatusError, bool) {
	var statusErr *clusterListStatusError
	if errors.As(err, &statusErr) && statusErr.statusCode >= 400 && statusErr.statusCode < 500 {
		return statusErr, true
	}
	return nil, false
}

func parseClusterListAllowPartial(r *http.Request) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(r.Header.Get(headerAllowPartial))) {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("must be true or false")
	}
}

func unreachableNodeIDs(unreachable []clusterListResult) []string {
	nodeIDs := make([]string, len(unreachable))
	for i, result := range unreachable {
		nodeIDs[i] = result.nodeID
	}
	return nodeIDs
}

// setUnreachableNodeHeaders marks a list that lacks the sandboxes of nodeIDs.
// A complete list, which has no such node, gets no header.
func setUnreachableNodeHeaders(h http.Header, nodeIDs []string) {
	if len(nodeIDs) == 0 {
		return
	}
	h.Set(headerUnreachableNodeCount, strconv.Itoa(len(nodeIDs)))
	listed := nodeIDs[:min(len(nodeIDs), maxUnreachableNodeIDs)]
	escaped := make([]string, len(listed))
	for i, nodeID := range listed {
		// A node ID is a free string. Escaping keeps commas and bytes that a
		// header value cannot hold out of the list.
		escaped[i] = url.PathEscape(nodeID)
	}
	h.Set(headerUnreachableNodes, strings.Join(escaped, ","))
}

func clusterListRawQuery(r *http.Request) string {
	if canonicalClusterListPath(r.URL.Path) != "/v2/sandboxes" {
		return r.URL.RawQuery
	}

	query := r.URL.Query()
	query.Del("nextToken")
	query.Del("limit")
	return query.Encode()
}

func parseClusterListLimit(r *http.Request) (*int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("limit"))
	if raw == "" {
		return nil, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil {
		return nil, err
	}
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("must be between 1 and 100")
	}
	return &limit, nil
}

func parseClusterListOrder(r *http.Request) (bool, error) {
	switch r.URL.Query().Get("order") {
	case "", "desc":
		return true, nil
	case "asc":
		return false, nil
	default:
		return false, fmt.Errorf("must be asc or desc")
	}
}

func clusterListIncludesRunning(r *http.Request) bool {
	states := strings.Split(r.URL.Query().Get("state"), ",")
	return len(states) != 1 || states[0] != "paused"
}

func runningSandboxCount(items []listedSandbox) int {
	count := 0
	for _, item := range items {
		if item.state == "running" {
			count++
		}
	}
	return count
}

func sortListedSandboxes(items []listedSandbox, descending bool) {
	sort.Slice(items, func(i, j int) bool {
		if items[i].startedAt.Equal(items[j].startedAt) {
			if descending {
				return items[i].sandboxID < items[j].sandboxID
			}
			return items[i].sandboxID > items[j].sandboxID
		}
		if descending {
			return items[i].startedAt.After(items[j].startedAt)
		}
		return items[i].startedAt.Before(items[j].startedAt)
	})
}

func dedupListedSandboxes(items []listedSandbox) []listedSandbox {
	if len(items) < 2 {
		return items
	}

	// TODO: When sandbox migration is supported, replace this "keep first" fallback
	// with a deterministic winner based on authoritative ownership or versioning.
	seen := make(map[string]struct{}, len(items))
	deduped := make([]listedSandbox, 0, len(items))
	for _, item := range items {
		if _, ok := seen[item.sandboxID]; ok {
			continue
		}
		seen[item.sandboxID] = struct{}{}
		deduped = append(deduped, item)
	}
	return deduped
}

func paginateListedSandboxes(items []listedSandbox, nextToken string, limit *int, descending bool) ([]listedSandbox, string, error) {
	cursorTime, cursorID, err := parseClusterListNextToken(nextToken, descending)
	if err != nil {
		return nil, "", err
	}

	page := make([]listedSandbox, 0, len(items))
	for _, item := range items {
		pastCursor := item.startedAt.Before(cursorTime)
		pastID := item.sandboxID > cursorID
		if !descending {
			pastCursor = item.startedAt.After(cursorTime)
			pastID = item.sandboxID < cursorID
		}
		if pastCursor || (item.startedAt.Equal(cursorTime) && pastID) {
			page = append(page, item)
		}
	}

	if limit == nil || *limit >= len(page) {
		return page, "", nil
	}
	if *limit <= 0 {
		return page[:0], "", nil
	}
	// Like the node API, issue a next token only when more items remain.
	page = page[:*limit]
	return page, encodeClusterListToken(page[len(page)-1], descending), nil
}

func parseClusterListNextToken(token string, descending bool) (time.Time, string, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		if descending {
			return time.Now(), maxCursorSandboxID, nil
		}
		return time.Unix(0, 0).UTC(), "00000000-0000-0000-0000-000000000000", nil
	}

	decoded, err := base64.URLEncoding.DecodeString(token)
	if err != nil {
		return time.Time{}, "", fmt.Errorf("error decoding cursor: %w", err)
	}

	parts := strings.Split(string(decoded), "__")
	if len(parts) != 2 && len(parts) != 3 {
		return time.Time{}, "", fmt.Errorf("invalid cursor format")
	}
	tokenDescending := true
	if len(parts) == 3 {
		if parts[2] != "asc" {
			return time.Time{}, "", fmt.Errorf("invalid cursor direction: %s", parts[2])
		}
		tokenDescending = false
	}
	if tokenDescending != descending {
		return time.Time{}, "", fmt.Errorf("cursor order does not match request")
	}

	cursorTime, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return time.Time{}, "", fmt.Errorf("invalid timestamp format in cursor: %w", err)
	}
	if !isValidSandboxID(parts[1]) {
		return time.Time{}, "", fmt.Errorf("invalid sandbox id in cursor: %s", parts[1])
	}

	return cursorTime.UTC(), parts[1], nil
}

func encodeClusterListToken(last listedSandbox, descending bool) string {
	raw := fmt.Sprintf("%s__%s", last.startedAt.UTC().Format(clusterListCursorTimeFormat), last.sandboxID)
	if !descending {
		raw += "__asc"
	}
	return base64.URLEncoding.EncodeToString([]byte(raw))
}

func isValidSandboxID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i, ch := range id {
		switch i {
		case 8, 13, 18, 23:
			if ch != '-' {
				return false
			}
		default:
			if !isHexDigit(ch) {
				return false
			}
		}
	}
	return true
}

func isHexDigit(ch rune) bool {
	return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')
}
