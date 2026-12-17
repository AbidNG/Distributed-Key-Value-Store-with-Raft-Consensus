package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/raft"
	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/storage"
)

// Server exposes the HTTP REST API for key-value operations, cluster introspection,
// Prometheus metrics, and the built-in monitoring dashboard.
type Server struct {
	self       raft.PeerConfig
	peers      []raft.PeerConfig
	peerHTTP   map[string]string
	rf         *raft.Raft
	sm         *StateMachine
	store      *storage.BoltStore
	metrics    *Metrics
	logger     *slog.Logger
	httpClient *http.Client

	mu       sync.Mutex
	httpSrv  *http.Server
	listener net.Listener
}

// NewServer constructs an HTTP server wired to the Raft consensus node and BoltDB store.
func NewServer(self raft.PeerConfig, peers []raft.PeerConfig, rf *raft.Raft, sm *StateMachine, store *storage.BoltStore, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	peerHTTP := make(map[string]string, len(peers)+1)
	peerHTTP[self.ID] = self.HTTPAddr
	for _, p := range peers {
		peerHTTP[p.ID] = p.HTTPAddr
	}

	return &Server{
		self:     self,
		peers:    peers,
		peerHTTP: peerHTTP,
		rf:       rf,
		sm:       sm,
		store:    store,
		metrics:  &Metrics{},
		logger:   logger.With("component", "http"),
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     30 * time.Second,
			},
		},
	}
}

// Handler returns the configured HTTP handler (useful for httptest or embedding).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/kv/", s.handleKVItem)
	mux.HandleFunc("/kv", s.handleKVList)
	mux.HandleFunc("/cluster/status", s.handleClusterStatus)
	mux.HandleFunc("/cluster/leader", s.handleClusterLeader)
	mux.HandleFunc("/cluster/nodes", s.handleClusterNodes)
	mux.HandleFunc("/cluster/node", s.handleLocalNode)
	mux.HandleFunc("/cluster/snapshot", s.handleSnapshot)
	mux.HandleFunc("/health", s.handleHealth)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/dashboard", s.handleDashboard)
	mux.HandleFunc("/", s.handleRoot)
	return s.withCORS(mux)
}

// Start binds and serves HTTP traffic on listenAddr.
func (s *Server) Start(listenAddr string) error {
	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen http %s: %w", listenAddr, err)
	}
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	s.mu.Lock()
	s.listener = lis
	s.httpSrv = srv
	s.mu.Unlock()

	go func() {
		if err := srv.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error("http server error", "err", err)
		}
	}()
	return nil
}

// Addr returns the bound HTTP address.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.self.HTTPAddr
}

// Stop gracefully shuts down the HTTP server.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	srv := s.httpSrv
	s.httpSrv = nil
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

func (s *Server) withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, PUT, POST, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleRoot(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
		return
	}
	s.handleDashboard(w, r)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	st := s.rf.Status()
	writeJSON(w, http.StatusOK, map[string]any{
		"status":    "ok",
		"node_id":   st.ID,
		"role":      st.Role,
		"term":      st.Term,
		"leader_id": st.LeaderID,
	})
}

func (s *Server) handleKVItem(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		if r.Method == http.MethodGet {
			s.handleKVList(w, r)
			return
		}
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "key must not be empty"})
		return
	}

	switch r.Method {
	case http.MethodPut, http.MethodPost:
		s.handlePutKV(w, r, key)
	case http.MethodGet:
		s.handleGetKV(w, r, key)
	case http.MethodDelete:
		s.handleDeleteKV(w, r, key)
	default:
		w.Header().Set("Allow", "GET, PUT, POST, DELETE")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
	}
}

func (s *Server) handlePutKV(w http.ResponseWriter, r *http.Request, key string) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
		return
	}

	if handled := s.maybeForwardToLeader(w, r, body); handled {
		return
	}

	var req struct {
		Value string `json:"value"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body, expected {\"value\": \"...\"}"})
		return
	}

	payload, err := json.Marshal(CommandPayload{Key: key, Value: req.Value})
	if err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	idx, term, err := s.rf.Propose(ctx, raft.CommandSet, payload)
	if err != nil {
		s.metrics.FailedRequests.Add(1)
		s.writeRaftError(w, err)
		return
	}
	if err := s.sm.WaitApplied(ctx, idx); err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	s.metrics.SuccessfulWrites.Add(1)
	w.Header().Set("X-Raft-Leader", s.self.ID)
	writeJSON(w, http.StatusOK, map[string]any{
		"key":       key,
		"value":     req.Value,
		"index":     idx,
		"term":      term,
		"leader_id": s.self.ID,
	})
}

func (s *Server) handleGetKV(w http.ResponseWriter, r *http.Request, key string) {
	if r.URL.Query().Get("local") != "true" {
		if handled := s.maybeForwardToLeader(w, r, nil); handled {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		readIdx, err := s.rf.ReadIndex(ctx)
		if err != nil {
			s.metrics.FailedRequests.Add(1)
			s.writeRaftError(w, err)
			return
		}
		if err := s.sm.WaitApplied(ctx, readIdx); err != nil {
			s.metrics.FailedRequests.Add(1)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
	}

	val, found, err := s.store.GetKV(key)
	if err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if !found {
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "key not found",
			"key":   key,
		})
		return
	}

	s.metrics.SuccessfulReads.Add(1)
	writeJSON(w, http.StatusOK, map[string]string{
		"key":   key,
		"value": val,
	})
}

func (s *Server) handleDeleteKV(w http.ResponseWriter, r *http.Request, key string) {
	if handled := s.maybeForwardToLeader(w, r, nil); handled {
		return
	}

	payload, err := json.Marshal(CommandPayload{Key: key})
	if err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	idx, term, err := s.rf.Propose(ctx, raft.CommandDelete, payload)
	if err != nil {
		s.metrics.FailedRequests.Add(1)
		s.writeRaftError(w, err)
		return
	}
	if err := s.sm.WaitApplied(ctx, idx); err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	s.metrics.SuccessfulDelete.Add(1)
	w.Header().Set("X-Raft-Leader", s.self.ID)
	writeJSON(w, http.StatusOK, map[string]any{
		"key":       key,
		"deleted":   true,
		"index":     idx,
		"term":      term,
		"leader_id": s.self.ID,
	})
}

func (s *Server) handleKVList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", "GET")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}

	if r.URL.Query().Get("local") != "true" {
		if handled := s.maybeForwardToLeader(w, r, nil); handled {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		readIdx, err := s.rf.ReadIndex(ctx)
		if err != nil {
			s.metrics.FailedRequests.Add(1)
			s.writeRaftError(w, err)
			return
		}
		_ = s.sm.WaitApplied(ctx, readIdx)
	}

	items, err := s.store.ListKV()
	if err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	keys := make([]string, 0, len(items))
	for k := range items {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	s.metrics.SuccessfulReads.Add(1)
	writeJSON(w, http.StatusOK, map[string]any{
		"keys":  keys,
		"items": items,
		"count": len(keys),
	})
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	applied, data, err := s.store.DumpKVSnapshot()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if err := s.rf.Snapshot(applied, data); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	st := s.rf.Status()
	writeJSON(w, http.StatusOK, map[string]any{
		"snapshot_index": st.SnapshotIndex,
		"snapshot_term":  st.SnapshotTerm,
	})
}

// NodeInfo represents the live status of a cluster member for /cluster/* endpoints.
type NodeInfo struct {
	ID                string                          `json:"id"`
	Status            string                          `json:"status"` // Leader, Follower, Candidate, Offline
	Online            bool                            `json:"online"`
	Term              uint64                          `json:"term"`
	LeaderID          string                          `json:"leader_id"`
	VotedFor          string                          `json:"voted_for"`
	CommitIndex       uint64                          `json:"commit_index"`
	LastApplied       uint64                          `json:"last_applied"`
	LastLogIndex      uint64                          `json:"last_log_index"`
	SnapshotIndex     uint64                          `json:"snapshot_index"`
	KeyCount          int                             `json:"key_count"`
	SuccessfulWrites  uint64                          `json:"successful_writes"`
	FailedRequests    uint64                          `json:"failed_requests"`
	HTTPAddr          string                          `json:"http_addr"`
	RaftAddr          string                          `json:"raft_addr"`
	PeerReplication   map[string]raft.PeerReplication `json:"peer_replication,omitempty"`
}

func (s *Server) buildLocalNodeInfo() NodeInfo {
	st := s.rf.Status()
	m := s.metrics.Snapshot()
	kc, _ := s.store.KeyCount()
	return NodeInfo{
		ID:               st.ID,
		Status:           st.Role,
		Online:           true,
		Term:             st.Term,
		LeaderID:         st.LeaderID,
		VotedFor:         st.VotedFor,
		CommitIndex:      st.CommitIndex,
		LastApplied:      st.LastApplied,
		LastLogIndex:     st.LastLogIndex,
		SnapshotIndex:    st.SnapshotIndex,
		KeyCount:         kc,
		SuccessfulWrites: m.SuccessfulWrites,
		FailedRequests:   m.FailedRequests,
		HTTPAddr:         s.self.HTTPAddr,
		RaftAddr:         s.self.RaftAddr,
		PeerReplication:  st.Peers,
	}
}

func (s *Server) handleLocalNode(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.buildLocalNodeInfo())
}

func (s *Server) gatherAllNodes(ctx context.Context) []NodeInfo {
	nodes := make([]NodeInfo, 0, len(s.peers)+1)
	nodes = append(nodes, s.buildLocalNodeInfo())

	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, peer := range s.peers {
		wg.Add(1)
		go func(p raft.PeerConfig) {
			defer wg.Done()
			info := s.fetchPeerNodeInfo(ctx, p)
			mu.Lock()
			nodes = append(nodes, info)
			mu.Unlock()
		}(peer)
	}
	wg.Wait()

	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].ID < nodes[j].ID
	})
	return nodes
}

func (s *Server) fetchPeerNodeInfo(ctx context.Context, p raft.PeerConfig) NodeInfo {
	reqCtx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()

	url := fmt.Sprintf("http://%s/cluster/node", p.HTTPAddr)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return NodeInfo{ID: p.ID, Status: "Offline", Online: false, HTTPAddr: p.HTTPAddr, RaftAddr: p.RaftAddr}
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return NodeInfo{ID: p.ID, Status: "Offline", Online: false, HTTPAddr: p.HTTPAddr, RaftAddr: p.RaftAddr}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return NodeInfo{ID: p.ID, Status: "Offline", Online: false, HTTPAddr: p.HTTPAddr, RaftAddr: p.RaftAddr}
	}
	var info NodeInfo
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return NodeInfo{ID: p.ID, Status: "Offline", Online: false, HTTPAddr: p.HTTPAddr, RaftAddr: p.RaftAddr}
	}
	info.Online = true
	return info
}

func (s *Server) handleClusterStatus(w http.ResponseWriter, r *http.Request) {
	nodes := s.gatherAllNodes(r.Context())
	local := s.rf.Status()

	onlineCount := 0
	currentLeader := local.LeaderID
	var totalWrites, totalFailed uint64
	var highestTerm uint64 = local.Term

	for _, n := range nodes {
		if n.Online {
			onlineCount++
			totalWrites += n.SuccessfulWrites
			totalFailed += n.FailedRequests
			if n.Term > highestTerm {
				highestTerm = n.Term
			}
			if n.Status == raft.Leader.String() {
				currentLeader = n.ID
			}
		}
	}

	majority := len(nodes)/2 + 1
	health := "unhealthy"
	if currentLeader != "" && onlineCount >= majority {
		if onlineCount == len(nodes) {
			health = "healthy"
		} else {
			health = "degraded"
		}
	}

	keyCount, _ := s.store.KeyCount()
	writeJSON(w, http.StatusOK, map[string]any{
		"cluster_health":    health,
		"total_nodes":       len(nodes),
		"online_nodes":      onlineCount,
		"quorum_size":       majority,
		"current_leader":    currentLeader,
		"node_id":           local.ID,
		"role":              local.Role,
		"term":              highestTerm,
		"commit_index":      local.CommitIndex,
		"last_applied":      local.LastApplied,
		"last_log_index":    local.LastLogIndex,
		"snapshot_index":    local.SnapshotIndex,
		"total_keys":        keyCount,
		"successful_writes": totalWrites,
		"failed_requests":   totalFailed,
		"nodes":             nodes,
	})
}

func (s *Server) handleClusterLeader(w http.ResponseWriter, r *http.Request) {
	st := s.rf.Status()
	leaderID := st.LeaderID
	term := st.Term

	// If local node doesn't know the leader yet, check peers.
	if leaderID == "" {
		for _, n := range s.gatherAllNodes(r.Context()) {
			if n.Online && n.Status == raft.Leader.String() && n.Term >= term {
				leaderID = n.ID
				term = n.Term
			}
		}
	}

	if leaderID == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error": "no leader currently elected",
			"term":  term,
		})
		return
	}

	httpAddr := s.peerHTTP[leaderID]
	raftAddr := ""
	if leaderID == s.self.ID {
		raftAddr = s.self.RaftAddr
	} else {
		for _, p := range s.peers {
			if p.ID == leaderID {
				raftAddr = p.RaftAddr
				break
			}
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"leader_id": leaderID,
		"http_addr": httpAddr,
		"raft_addr": raftAddr,
		"term":      term,
	})
}

func (s *Server) handleClusterNodes(w http.ResponseWriter, r *http.Request) {
	nodes := s.gatherAllNodes(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"total_nodes": len(nodes),
		"nodes":       nodes,
	})
}

// maybeForwardToLeader forwards client requests to the current leader when called on a follower.
// Returns true if the response has already been written (either forwarded or errored).
func (s *Server) maybeForwardToLeader(w http.ResponseWriter, r *http.Request, body []byte) bool {
	isLeader, _, leaderID := s.rf.IsLeader()
	if isLeader {
		return false
	}

	if r.Header.Get("X-Raft-Forwarded") == "true" {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "not leader after request forwarding",
		})
		return true
	}

	if leaderID == "" {
		// Briefly check peers in case leader heartbeat hasn't updated local leaderID yet.
		for _, n := range s.gatherAllNodes(r.Context()) {
			if n.Online && n.Status == raft.Leader.String() {
				leaderID = n.ID
				break
			}
		}
	}

	leaderAddr, ok := s.peerHTTP[leaderID]
	if !ok || leaderID == "" || leaderID == s.self.ID {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "no leader currently elected",
		})
		return true
	}

	if r.URL.Query().Get("redirect") == "true" {
		target := fmt.Sprintf("http://%s%s", leaderAddr, r.URL.RequestURI())
		w.Header().Set("Location", target)
		w.Header().Set("X-Raft-Leader", leaderID)
		writeJSON(w, http.StatusTemporaryRedirect, map[string]string{
			"leader_id": leaderID,
			"location":  target,
		})
		return true
	}

	targetURL := fmt.Sprintf("http://%s%s", leaderAddr, r.URL.RequestURI())
	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}
	fwdReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, bodyReader)
	if err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return true
	}
	fwdReq.Header.Set("Content-Type", r.Header.Get("Content-Type"))
	fwdReq.Header.Set("X-Raft-Forwarded", "true")
	fwdReq.Header.Set("X-Raft-Forwarded-By", s.self.ID)

	resp, err := s.httpClient.Do(fwdReq)
	if err != nil {
		s.metrics.FailedRequests.Add(1)
		writeJSON(w, http.StatusBadGateway, map[string]string{
			"error":     fmt.Sprintf("failed to forward to leader %s: %v", leaderID, err),
			"leader_id": leaderID,
		})
		return true
	}
	defer resp.Body.Close()

	s.metrics.ForwardedReqs.Add(1)
	respBody, _ := io.ReadAll(resp.Body)
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.Header().Set("X-Raft-Leader", leaderID)
	w.Header().Set("X-Raft-Forwarded-By", s.self.ID)
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
	return true
}

func (s *Server) writeRaftError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost):
		_, _, leaderID := s.rf.IsLeader()
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error":     err.Error(),
			"leader_id": leaderID,
		})
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, raft.ErrTimeout):
		writeJSON(w, http.StatusGatewayTimeout, map[string]string{"error": err.Error()})
	default:
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
