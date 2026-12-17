package kv

import (
	"fmt"
	"net/http"
	"sync/atomic"

	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/raft"
)

// Metrics tracks runtime operational counters exposed via /cluster/status and /metrics.
type Metrics struct {
	SuccessfulWrites atomic.Uint64
	SuccessfulReads  atomic.Uint64
	SuccessfulDelete atomic.Uint64
	FailedRequests   atomic.Uint64
	ForwardedReqs    atomic.Uint64
}

// Snapshot returns a plain struct copy of current counter values.
type MetricsSnapshot struct {
	SuccessfulWrites  uint64 `json:"successful_writes"`
	SuccessfulReads   uint64 `json:"successful_reads"`
	SuccessfulDeletes uint64 `json:"successful_deletes"`
	FailedRequests    uint64 `json:"failed_requests"`
	ForwardedRequests uint64 `json:"forwarded_requests"`
}

// Snapshot returns current counter values atomically.
func (m *Metrics) Snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		SuccessfulWrites:  m.SuccessfulWrites.Load(),
		SuccessfulReads:   m.SuccessfulReads.Load(),
		SuccessfulDeletes: m.SuccessfulDelete.Load(),
		FailedRequests:    m.FailedRequests.Load(),
		ForwardedRequests: m.ForwardedReqs.Load(),
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	st := s.rf.Status()
	m := s.metrics.Snapshot()
	keyCount, _ := s.store.KeyCount()

	isLeader := 0
	if st.Role == raft.Leader.String() {
		isLeader = 1
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintf(w,
		"# HELP raft_term Current Raft term.\n"+
			"# TYPE raft_term gauge\n"+
			"raft_term{node=%q} %d\n"+
			"# HELP raft_is_leader 1 if this node is the Raft leader, 0 otherwise.\n"+
			"# TYPE raft_is_leader gauge\n"+
			"raft_is_leader{node=%q} %d\n"+
			"# HELP raft_commit_index Highest Raft log index known to be committed.\n"+
			"# TYPE raft_commit_index gauge\n"+
			"raft_commit_index{node=%q} %d\n"+
			"# HELP raft_last_applied Highest Raft log index applied to the state machine.\n"+
			"# TYPE raft_last_applied gauge\n"+
			"raft_last_applied{node=%q} %d\n"+
			"# HELP raft_last_log_index Last Raft log index on this node.\n"+
			"# TYPE raft_last_log_index gauge\n"+
			"raft_last_log_index{node=%q} %d\n"+
			"# HELP raft_snapshot_index Last log index included in the latest snapshot.\n"+
			"# TYPE raft_snapshot_index gauge\n"+
			"raft_snapshot_index{node=%q} %d\n"+
			"# HELP kv_keys_total Current number of keys stored in BoltDB.\n"+
			"# TYPE kv_keys_total gauge\n"+
			"kv_keys_total{node=%q} %d\n"+
			"# HELP kv_writes_success_total Total successful KV PUT operations.\n"+
			"# TYPE kv_writes_success_total counter\n"+
			"kv_writes_success_total{node=%q} %d\n"+
			"# HELP kv_reads_success_total Total successful KV GET operations.\n"+
			"# TYPE kv_reads_success_total counter\n"+
			"kv_reads_success_total{node=%q} %d\n"+
			"# HELP kv_deletes_success_total Total successful KV DELETE operations.\n"+
			"# TYPE kv_deletes_success_total counter\n"+
			"kv_deletes_success_total{node=%q} %d\n"+
			"# HELP kv_requests_failed_total Total failed KV requests.\n"+
			"# TYPE kv_requests_failed_total counter\n"+
			"kv_requests_failed_total{node=%q} %d\n",
		st.ID, st.Term,
		st.ID, isLeader,
		st.ID, st.CommitIndex,
		st.ID, st.LastApplied,
		st.ID, st.LastLogIndex,
		st.ID, st.SnapshotIndex,
		st.ID, keyCount,
		st.ID, m.SuccessfulWrites,
		st.ID, m.SuccessfulReads,
		st.ID, m.SuccessfulDeletes,
		st.ID, m.FailedRequests,
	)
}
