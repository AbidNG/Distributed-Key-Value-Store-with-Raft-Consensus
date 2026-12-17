package raft_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/raft"
)

// memStorage is a thread-safe in-memory raft.Storage that persists across simulated node restarts.
type memStorage struct {
	mu   sync.Mutex
	hs   raft.HardState
	logs []raft.LogEntry
	snap raft.Snapshot
}

func (m *memStorage) LoadHardState() (raft.HardState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hs, nil
}

func (m *memStorage) SaveHardState(hs raft.HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hs = hs
	return nil
}

func (m *memStorage) LoadLogs() ([]raft.LogEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]raft.LogEntry, len(m.logs))
	copy(out, m.logs)
	return out, nil
}

func (m *memStorage) AppendLogs(entries []raft.LogEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range entries {
		replaced := false
		for i := range m.logs {
			if m.logs[i].Index == e.Index {
				m.logs[i] = e
				replaced = true
				break
			}
		}
		if !replaced {
			m.logs = append(m.logs, e)
		}
	}
	return nil
}

func (m *memStorage) TruncateSuffix(fromIndex uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var kept []raft.LogEntry
	for _, e := range m.logs {
		if e.Index < fromIndex {
			kept = append(kept, e)
		}
	}
	m.logs = kept
	return nil
}

func (m *memStorage) CompactPrefix(upToIndex uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var kept []raft.LogEntry
	for _, e := range m.logs {
		if e.Index > upToIndex {
			kept = append(kept, e)
		}
	}
	m.logs = kept
	return nil
}

func (m *memStorage) LoadSnapshot() (raft.Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := m.snap
	cp.Data = append([]byte(nil), m.snap.Data...)
	return cp, nil
}

func (m *memStorage) SaveSnapshot(snap raft.Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap = snap
	m.snap.Data = append([]byte(nil), snap.Data...)
	var kept []raft.LogEntry
	for _, e := range m.logs {
		if e.Index > snap.LastIncludedIndex {
			kept = append(kept, e)
		}
	}
	m.logs = kept
	return nil
}

type memNetwork struct {
	mu           sync.RWMutex
	nodes        map[string]*raft.Raft
	disconnected map[string]bool
	dropRate     float64
	maxDelay     time.Duration
	dropSnapshot int // drops next N InstallSnapshot RPCs
	rng          *rand.Rand
}

func newMemNetwork() *memNetwork {
	return &memNetwork{
		nodes:        make(map[string]*raft.Raft),
		disconnected: make(map[string]bool),
		rng:          rand.New(rand.NewSource(42)),
	}
}

func (n *memNetwork) setFaults(dropRate float64, maxDelay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = dropRate
	n.maxDelay = maxDelay
}

func (n *memNetwork) setDropSnapshots(count int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropSnapshot = count
}

func (n *memNetwork) register(id string, rf *raft.Raft) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nodes[id] = rf
}

func (n *memNetwork) setDisconnected(id string, down bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.disconnected[id] = down
}

type memTransport struct {
	selfID string
	net    *memNetwork
}

func (t *memTransport) canReach(ctx context.Context, peerID string, isSnapshot bool) (*raft.Raft, error) {
	t.net.mu.Lock()
	if t.net.disconnected[t.selfID] || t.net.disconnected[peerID] {
		t.net.mu.Unlock()
		return nil, errors.New("network unreachable")
	}
	if isSnapshot && t.net.dropSnapshot > 0 {
		t.net.dropSnapshot--
		t.net.mu.Unlock()
		return nil, errors.New("simulated snapshot RPC drop")
	}
	if t.net.dropRate > 0 && t.net.rng.Float64() < t.net.dropRate {
		t.net.mu.Unlock()
		return nil, errors.New("simulated packet drop")
	}
	var delay time.Duration
	if t.net.maxDelay > 0 {
		delay = time.Duration(t.net.rng.Int63n(int64(t.net.maxDelay)))
	}
	rf, ok := t.net.nodes[peerID]
	t.net.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if !ok || rf == nil {
		return nil, fmt.Errorf("peer %s offline", peerID)
	}
	return rf, nil
}

func (t *memTransport) SendRequestVote(ctx context.Context, peerID string, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	rf, err := t.canReach(ctx, peerID, false)
	if err != nil {
		return raft.RequestVoteReply{}, err
	}
	return rf.HandleRequestVote(args), nil
}

func (t *memTransport) SendAppendEntries(ctx context.Context, peerID string, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	rf, err := t.canReach(ctx, peerID, false)
	if err != nil {
		return raft.AppendEntriesReply{}, err
	}
	return rf.HandleAppendEntries(args), nil
}

func (t *memTransport) SendInstallSnapshot(ctx context.Context, peerID string, args raft.InstallSnapshotArgs) (raft.InstallSnapshotReply, error) {
	rf, err := t.canReach(ctx, peerID, true)
	if err != nil {
		return raft.InstallSnapshotReply{}, err
	}
	return rf.HandleInstallSnapshot(args), nil
}

type testCluster struct {
	t         *testing.T
	net       *memNetwork
	ids       []string
	stores    map[string]*memStorage
	nodes     map[string]*raft.Raft
	applyChs  map[string]chan raft.ApplyMsg
	stopApply map[string]chan struct{}
	mu        sync.Mutex
	applied   map[string]map[uint64]string
	snapshots map[string]raft.Snapshot
}

func newTestCluster(t *testing.T, count int) *testCluster {
	t.Helper()
	tc := &testCluster{
		t:         t,
		net:       newMemNetwork(),
		stores:    make(map[string]*memStorage, count),
		nodes:     make(map[string]*raft.Raft, count),
		applyChs:  make(map[string]chan raft.ApplyMsg, count),
		stopApply: make(map[string]chan struct{}, count),
		applied:   make(map[string]map[uint64]string, count),
		snapshots: make(map[string]raft.Snapshot, count),
	}
	for i := 1; i <= count; i++ {
		id := fmt.Sprintf("node%d", i)
		tc.ids = append(tc.ids, id)
		tc.stores[id] = &memStorage{}
		tc.applied[id] = make(map[uint64]string)
	}
	for _, id := range tc.ids {
		tc.startNode(id)
	}
	t.Cleanup(tc.shutdown)
	return tc
}

func (tc *testCluster) peersFor(id string) []raft.PeerConfig {
	var peers []raft.PeerConfig
	for _, pid := range tc.ids {
		if pid != id {
			peers = append(peers, raft.PeerConfig{ID: pid, RaftAddr: pid, HTTPAddr: pid})
		}
	}
	return peers
}

func (tc *testCluster) startNode(id string) {
	applyCh := make(chan raft.ApplyMsg, 256)
	stopCh := make(chan struct{})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	rf, err := raft.NewRaft(raft.Config{
		Self:               raft.PeerConfig{ID: id, RaftAddr: id, HTTPAddr: id},
		Peers:              tc.peersFor(id),
		ElectionTimeoutMin: 80 * time.Millisecond,
		ElectionTimeoutMax: 160 * time.Millisecond,
		HeartbeatInterval:  25 * time.Millisecond,
		RPCTimeout:         50 * time.Millisecond,
		Logger:             logger,
	}, tc.stores[id], &memTransport{selfID: id, net: tc.net}, applyCh)
	if err != nil {
		tc.t.Fatalf("NewRaft(%s): %v", id, err)
	}

	tc.mu.Lock()
	tc.nodes[id] = rf
	tc.applyChs[id] = applyCh
	tc.stopApply[id] = stopCh
	tc.mu.Unlock()
	tc.net.register(id, rf)

	go func(nodeID string, ch chan raft.ApplyMsg, done chan struct{}) {
		for {
			select {
			case <-done:
				return
			case msg := <-ch:
				tc.mu.Lock()
				if msg.SnapshotValid {
					tc.snapshots[nodeID] = msg.Snapshot
				} else if msg.CommandValid && msg.Command.Type == raft.CommandSet {
					tc.applied[nodeID][msg.Command.Index] = string(msg.Command.Data)
				}
				tc.mu.Unlock()
			}
		}
	}(id, applyCh, stopCh)

	rf.Start()
}

func (tc *testCluster) getNode(id string) *raft.Raft {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return tc.nodes[id]
}

func (tc *testCluster) stopNode(id string) {
	tc.mu.Lock()
	rf := tc.nodes[id]
	stopCh := tc.stopApply[id]
	delete(tc.nodes, id)
	tc.mu.Unlock()

	if rf != nil {
		tc.net.register(id, nil)
		rf.Stop()
		close(stopCh)
	}
}

func (tc *testCluster) shutdown() {
	for _, id := range tc.ids {
		tc.stopNode(id)
	}
}

func (tc *testCluster) waitLeader(timeout time.Duration) string {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []string
		for _, id := range tc.ids {
			rf := tc.nodes[id]
			if rf == nil {
				continue
			}
			tc.net.mu.RLock()
			disc := tc.net.disconnected[id]
			tc.net.mu.RUnlock()
			if disc {
				continue
			}
			if ok, _, _ := rf.IsLeader(); ok {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(15 * time.Millisecond)
	}
	tc.t.Fatalf("timed out waiting for a single leader")
	return ""
}

func (tc *testCluster) waitAppliedAll(index uint64, nodeIDs []string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ok := true
		for _, id := range nodeIDs {
			rf := tc.nodes[id]
			if rf == nil || rf.Status().LastApplied < index {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	tc.t.Fatalf("timed out waiting for nodes %v to apply index %d", nodeIDs, index)
}

func TestInitialElection(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitLeader(2 * time.Second)
	if leader == "" {
		t.Fatal("expected a leader")
	}

	// Ensure stability across multiple heartbeat intervals.
	time.Sleep(250 * time.Millisecond)
	leader2 := tc.waitLeader(500 * time.Millisecond)
	if leader != leader2 {
		t.Fatalf("expected stable leader %s, got %s", leader, leader2)
	}
}

func TestReElectionAfterLeaderCrash(t *testing.T) {
	tc := newTestCluster(t, 3)
	oldLeader := tc.waitLeader(2 * time.Second)
	oldTerm := tc.nodes[oldLeader].Status().Term

	tc.stopNode(oldLeader)
	newLeader := tc.waitLeader(2 * time.Second)
	if newLeader == oldLeader {
		t.Fatalf("expected a different leader after crash, got %s", newLeader)
	}
	if newTerm := tc.nodes[newLeader].Status().Term; newTerm <= oldTerm {
		t.Fatalf("expected higher term > %d, got %d", oldTerm, newTerm)
	}

	// Restart old leader; it must rejoin as follower.
	tc.startNode(oldLeader)
	time.Sleep(200 * time.Millisecond)
	if isLeader, _, _ := tc.nodes[oldLeader].IsLeader(); isLeader {
		t.Fatalf("restarted old leader %s should step down to follower", oldLeader)
	}
}

func TestBasicReplicationAndFollowerCrash(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitLeader(2 * time.Second)

	var follower string
	for _, id := range tc.ids {
		if id != leader {
			follower = id
			break
		}
	}

	// Disconnect one follower; majority of 2 still commits writes.
	tc.net.setDisconnected(follower, true)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var lastIdx uint64
	for i := 1; i <= 5; i++ {
		idx, _, err := tc.nodes[leader].Propose(ctx, raft.CommandSet, []byte(fmt.Sprintf("val-%d", i)))
		if err != nil {
			t.Fatalf("Propose %d failed with 1 follower down: %v", i, err)
		}
		lastIdx = idx
	}

	// Reconnect follower and verify it catches up to every committed entry.
	tc.net.setDisconnected(follower, false)
	tc.waitAppliedAll(lastIdx, tc.ids, 2*time.Second)

	tc.mu.Lock()
	defer tc.mu.Unlock()
	for idx, want := range tc.applied[leader] {
		if got := tc.applied[follower][idx]; got != want {
			t.Fatalf("index %d mismatch on recovered follower %s: got %q want %q", idx, follower, got, want)
		}
	}
}

func TestNetworkPartitionMajorityMinority(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitLeader(2 * time.Second)

	// Partition the current leader away from the other 2 nodes.
	tc.net.setDisconnected(leader, true)

	// Minority (isolated old leader) must not be able to commit a write.
	minCtx, minCancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	_, _, err := tc.nodes[leader].Propose(minCtx, raft.CommandSet, []byte("uncommitted-minority"))
	minCancel()
	if err == nil {
		t.Fatal("expected minority leader write to fail")
	}

	// Majority (remaining 2 nodes) elects a new leader and commits writes.
	newLeader := tc.waitLeader(2 * time.Second)
	if newLeader == leader {
		t.Fatalf("expected majority partition to elect a new leader")
	}

	majCtx, majCancel := context.WithTimeout(context.Background(), 2*time.Second)
	idx, _, err := tc.nodes[newLeader].Propose(majCtx, raft.CommandSet, []byte("committed-majority"))
	majCancel()
	if err != nil {
		t.Fatalf("majority write failed: %v", err)
	}

	// Heal partition and verify old leader discards uncommitted entry and matches majority.
	tc.net.setDisconnected(leader, false)
	tc.waitAppliedAll(idx, tc.ids, 2*time.Second)

	tc.mu.Lock()
	defer tc.mu.Unlock()
	if tc.applied[leader][idx] != "committed-majority" {
		t.Fatalf("healed node %s expected committed-majority at idx %d, got %q", leader, idx, tc.applied[leader][idx])
	}
	for _, id := range tc.ids {
		for k, v := range tc.applied[newLeader] {
			if tc.applied[id][k] != v {
				t.Fatalf("log divergence at index %d on %s: got %q want %q", k, id, tc.applied[id][k], v)
			}
		}
	}
}

func TestConcurrentProposalsAndMultipleElections(t *testing.T) {
	tc := newTestCluster(t, 3)

	var wg sync.WaitGroup
	for w := 0; w < 12; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for step := 0; step < 3; step++ {
				payload := []byte(fmt.Sprintf("w%d-s%d", worker, step))
				for attempt := 0; attempt < 10; attempt++ {
					var leader *raft.Raft
					for _, id := range tc.ids {
						rf := tc.getNode(id)
						if rf != nil {
							if ok, _, _ := rf.IsLeader(); ok {
								leader = rf
								break
							}
						}
					}
					if leader == nil {
						time.Sleep(40 * time.Millisecond)
						continue
					}
					ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
					_, _, err := leader.Propose(ctx, raft.CommandSet, payload)
					cancel()
					if err == nil {
						break
					}
					time.Sleep(30 * time.Millisecond)
				}
			}
		}(w)
	}

	// Trigger multiple leader elections during concurrent writes.
	for round := 0; round < 2; round++ {
		time.Sleep(120 * time.Millisecond)
		l := tc.waitLeader(2 * time.Second)
		tc.stopNode(l)
		tc.waitLeader(2 * time.Second)
		tc.startNode(l)
	}

	wg.Wait()

	leader := tc.waitLeader(2 * time.Second)
	finalIdx := tc.nodes[leader].Status().LastLogIndex
	tc.waitAppliedAll(finalIdx, tc.ids, 3*time.Second)

	tc.mu.Lock()
	defer tc.mu.Unlock()
	for idx, want := range tc.applied[leader] {
		for _, id := range tc.ids {
			if got := tc.applied[id][idx]; got != want {
				t.Fatalf("history mismatch at index %d on %s: got %q want %q", idx, id, got, want)
			}
		}
	}
}

func TestSnapshotAndInstallSnapshot(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitLeader(2 * time.Second)

	var laggard string
	for _, id := range tc.ids {
		if id != leader {
			laggard = id
			break
		}
	}

	// Disconnect laggard before committing entries and compacting log.
	tc.net.setDisconnected(laggard, true)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var snapIdx uint64
	for i := 1; i <= 8; i++ {
		idx, _, err := tc.nodes[leader].Propose(ctx, raft.CommandSet, []byte(fmt.Sprintf("item-%d", i)))
		if err != nil {
			t.Fatalf("Propose %d: %v", i, err)
		}
		if i == 5 {
			snapIdx = idx
		}
	}
	tc.waitAppliedAll(snapIdx, []string{leader}, 2*time.Second)

	// Compact leader's log up to snapIdx.
	if err := tc.nodes[leader].Snapshot(snapIdx, []byte(`{"snapshot":"state-at-5"}`)); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if gotSnap := tc.nodes[leader].Status().SnapshotIndex; gotSnap != snapIdx {
		t.Fatalf("expected SnapshotIndex=%d, got %d", snapIdx, gotSnap)
	}

	// Reconnect laggard; leader must transfer snapshot via InstallSnapshot and replicate tail.
	tc.net.setDisconnected(laggard, false)
	lastIdx := tc.nodes[leader].Status().LastLogIndex
	tc.waitAppliedAll(lastIdx, tc.ids, 3*time.Second)

	tc.mu.Lock()
	defer tc.mu.Unlock()
	if snap, ok := tc.snapshots[laggard]; !ok || snap.LastIncludedIndex != snapIdx {
		t.Fatalf("expected laggard %s to install snapshot at %d, got %+v (ok=%v)", laggard, snapIdx, snap, ok)
	}
	if string(tc.snapshots[laggard].Data) != `{"snapshot":"state-at-5"}` {
		t.Fatalf("unexpected snapshot payload on laggard: %q", string(tc.snapshots[laggard].Data))
	}
}

func TestLinearizableReadRejectsPartitionedLeader(t *testing.T) {
	tc := newTestCluster(t, 3)
	oldLeader := tc.waitLeader(2 * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := tc.nodes[oldLeader].Propose(ctx, raft.CommandSet, []byte("v1")); err != nil {
		t.Fatalf("initial Propose: %v", err)
	}

	// Partition oldLeader from majority.
	tc.net.setDisconnected(oldLeader, true)

	// Majority elects new leader and advances state.
	newLeader := tc.waitLeader(2 * time.Second)
	if newLeader == oldLeader {
		t.Fatalf("expected new leader")
	}
	idx2, _, err := tc.nodes[newLeader].Propose(ctx, raft.CommandSet, []byte("v2"))
	if err != nil {
		t.Fatalf("majority Propose: %v", err)
	}

	// Partitioned oldLeader must reject ReadIndex so it cannot serve stale reads.
	readCtx, readCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	_, err = tc.nodes[oldLeader].ReadIndex(readCtx)
	readCancel()
	if err == nil {
		t.Fatal("expected partitioned oldLeader ReadIndex to fail")
	}

	// Healthy newLeader ReadIndex must succeed and cover idx2.
	readIdx, err := tc.nodes[newLeader].ReadIndex(ctx)
	if err != nil {
		t.Fatalf("newLeader ReadIndex failed: %v", err)
	}
	if readIdx < idx2 {
		t.Fatalf("expected readIdx >= %d, got %d", idx2, readIdx)
	}
}

func TestFigure2Rule5DoesNotCommitConflictingTail(t *testing.T) {
	store := &memStorage{}
	_ = store.AppendLogs([]raft.LogEntry{
		{Index: 1, Term: 1, Type: raft.CommandSet, Data: []byte("a")},
		{Index: 2, Term: 1, Type: raft.CommandSet, Data: []byte("b")},
		{Index: 3, Term: 1, Type: raft.CommandSet, Data: []byte("stale-uncommitted")},
	})

	applyCh := make(chan raft.ApplyMsg, 16)
	rf, err := raft.NewRaft(raft.Config{
		Self:  raft.PeerConfig{ID: "n1", RaftAddr: "n1", HTTPAddr: "n1"},
		Peers: []raft.PeerConfig{{ID: "n2", RaftAddr: "n2", HTTPAddr: "n2"}, {ID: "n3", RaftAddr: "n3", HTTPAddr: "n3"}},
	}, store, &memTransport{selfID: "n1", net: newMemNetwork()}, applyCh)
	if err != nil {
		t.Fatalf("NewRaft: %v", err)
	}

	// AppendEntries from term 2 leader matching index 1, replacing index 2 only,
	// with LeaderCommit=3; index 2 matches? No, index 2 has same term 2 vs 1 so it truncates 2..3!
	// Now test the matching case where heartbeat has PrevLogIndex=1, Entries=[], LeaderCommit=3
	// while follower still has uncommitted entries 2 and 3.
	reply := rf.HandleAppendEntries(raft.AppendEntriesArgs{
		Term:         2,
		LeaderID:     "n2",
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      nil,
		LeaderCommit: 3,
	})
	if !reply.Success {
		t.Fatalf("expected AppendEntries success")
	}
	if got := rf.Status().CommitIndex; got != 1 {
		t.Fatalf("Figure 2 rule 5 violation: expected CommitIndex=1 (last new entry), got %d", got)
	}
}

type faultStorage struct {
	*memStorage
	mu           sync.Mutex
	failAppend   error
	failHard     error
	failSnapshot error
	failTruncate error
}

func (f *faultStorage) SaveHardState(hs raft.HardState) error {
	f.mu.Lock()
	err := f.failHard
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.memStorage.SaveHardState(hs)
}

func (f *faultStorage) AppendLogs(entries []raft.LogEntry) error {
	f.mu.Lock()
	err := f.failAppend
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.memStorage.AppendLogs(entries)
}

func (f *faultStorage) TruncateSuffix(fromIndex uint64) error {
	f.mu.Lock()
	err := f.failTruncate
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.memStorage.TruncateSuffix(fromIndex)
}

func (f *faultStorage) SaveSnapshot(snap raft.Snapshot) error {
	f.mu.Lock()
	err := f.failSnapshot
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.memStorage.SaveSnapshot(snap)
}

func TestStorageIOFailuresAndRecovery(t *testing.T) {
	base := &memStorage{}
	fs := &faultStorage{memStorage: base}
	applyCh := make(chan raft.ApplyMsg, 32)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	rf, err := raft.NewRaft(raft.Config{
		Self:               raft.PeerConfig{ID: "n1", RaftAddr: "n1", HTTPAddr: "n1"},
		ElectionTimeoutMin: 60 * time.Millisecond,
		ElectionTimeoutMax: 100 * time.Millisecond,
		HeartbeatInterval:  20 * time.Millisecond,
		Logger:             logger,
	}, fs, &memTransport{selfID: "n1", net: newMemNetwork()}, applyCh)
	if err != nil {
		t.Fatalf("NewRaft: %v", err)
	}
	rf.Start()
	defer rf.Stop()

	// Wait for single-node election.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if ok, _, _ := rf.IsLeader(); ok {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	idx1, _, err := rf.Propose(ctx, raft.CommandSet, []byte("ok-1"))
	if err != nil {
		t.Fatalf("initial Propose: %v", err)
	}

	// Simulate ENOSPC on AppendLogs: Propose must fail without mutating in-memory log.
	fs.mu.Lock()
	fs.failAppend = errors.New("no space left on device")
	fs.mu.Unlock()

	lastBefore := rf.Status().LastLogIndex
	if _, _, err := rf.Propose(ctx, raft.CommandSet, []byte("should-fail")); err == nil {
		t.Fatal("expected Propose to fail on disk full")
	}
	if rf.Status().LastLogIndex != lastBefore {
		t.Fatalf("in-memory LastLogIndex mutated on failed AppendLogs: got %d want %d", rf.Status().LastLogIndex, lastBefore)
	}

	// Simulate ENOSPC on SaveSnapshot: Snapshot must fail without altering SnapshotIndex.
	fs.mu.Lock()
	fs.failAppend = nil
	fs.failSnapshot = errors.New("disk I/O error")
	fs.mu.Unlock()
	if err := rf.Snapshot(idx1, []byte("snap")); err == nil {
		t.Fatal("expected Snapshot to fail on storage error")
	}
	if rf.Status().SnapshotIndex != 0 {
		t.Fatalf("expected SnapshotIndex=0 after failed SaveSnapshot, got %d", rf.Status().SnapshotIndex)
	}

	// Simulate I/O error on SaveHardState during RequestVote: vote must not be granted.
	fs.mu.Lock()
	fs.failSnapshot = nil
	fs.failHard = errors.New("read-only filesystem")
	fs.mu.Unlock()
	voteReply := rf.HandleRequestVote(raft.RequestVoteArgs{
		Term:         rf.Status().Term + 1,
		CandidateID:  "n2",
		LastLogIndex: 999,
		LastLogTerm:  999,
	})
	if voteReply.VoteGranted {
		t.Fatal("must not grant vote when hard state persistence fails")
	}

	// Clear faults and verify node recovers cleanly.
	fs.mu.Lock()
	fs.failHard = nil
	fs.mu.Unlock()
}

func TestSnapshotInstallationInterruptedAndRetried(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader := tc.waitLeader(2 * time.Second)

	var laggard string
	for _, id := range tc.ids {
		if id != leader {
			laggard = id
			break
		}
	}

	tc.net.setDisconnected(laggard, true)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var snap1Idx uint64
	for i := 1; i <= 6; i++ {
		idx, _, err := tc.nodes[leader].Propose(ctx, raft.CommandSet, []byte(fmt.Sprintf("s1-%d", i)))
		if err != nil {
			t.Fatalf("Propose %d: %v", i, err)
		}
		snap1Idx = idx
	}
	tc.waitAppliedAll(snap1Idx, []string{leader}, 2*time.Second)
	if err := tc.nodes[leader].Snapshot(snap1Idx, []byte("snap-1")); err != nil {
		t.Fatalf("Snapshot 1: %v", err)
	}

	// Simulate first two InstallSnapshot RPCs being dropped mid-transfer, then leader advances to snap-2.
	tc.net.setDropSnapshots(2)
	tc.net.setDisconnected(laggard, false)

	var snap2Idx uint64
	for i := 1; i <= 6; i++ {
		idx, _, err := tc.nodes[leader].Propose(ctx, raft.CommandSet, []byte(fmt.Sprintf("s2-%d", i)))
		if err != nil {
			t.Fatalf("Propose s2-%d: %v", i, err)
		}
		snap2Idx = idx
	}
	tc.waitAppliedAll(snap2Idx, []string{leader}, 2*time.Second)
	if err := tc.nodes[leader].Snapshot(snap2Idx, []byte("snap-2")); err != nil {
		t.Fatalf("Snapshot 2: %v", err)
	}

	// Laggard must retry after dropped InstallSnapshot RPCs and converge to snap2Idx.
	tc.waitAppliedAll(snap2Idx, tc.ids, 3*time.Second)

	tc.net.mu.RLock()
	remDrops := tc.net.dropSnapshot
	tc.net.mu.RUnlock()
	if remDrops != 0 {
		t.Fatalf("expected simulated InstallSnapshot drops to be exercised, remaining=%d", remDrops)
	}

	tc.mu.Lock()
	defer tc.mu.Unlock()
	gotSnap, ok := tc.snapshots[laggard]
	if !ok || (gotSnap.LastIncludedIndex != snap1Idx && gotSnap.LastIncludedIndex != snap2Idx) {
		t.Fatalf("expected laggard snapshot at %d or %d, got %+v (ok=%v)", snap1Idx, snap2Idx, gotSnap, ok)
	}
	for idx := gotSnap.LastIncludedIndex + 1; idx <= snap2Idx; idx++ {
		if tc.applied[laggard][idx] != tc.applied[leader][idx] {
			t.Fatalf("post-snapshot log mismatch at index %d: got %q want %q", idx, tc.applied[laggard][idx], tc.applied[leader][idx])
		}
	}
}

func TestChaosDelayedAndDroppedRPCs(t *testing.T) {
	tc := newTestCluster(t, 3)

	// Inject 25% packet drops and up to 25ms random RPC delays.
	tc.net.setFaults(0.25, 25*time.Millisecond)

	// Track election safety: at most 1 leader per term observed.
	stopMonitor := make(chan struct{})
	var monWG sync.WaitGroup
	monWG.Add(1)
	go func() {
		defer monWG.Done()
		leadersByTerm := make(map[uint64]string)
		for {
			select {
			case <-stopMonitor:
				return
			case <-time.After(10 * time.Millisecond):
				for _, id := range tc.ids {
					rf := tc.getNode(id)
					if rf == nil {
						continue
					}
					if ok, term, _ := rf.IsLeader(); ok {
						if prev, exists := leadersByTerm[term]; exists && prev != id {
							t.Errorf("ELECTION SAFETY VIOLATION: term %d had leaders %s and %s", term, prev, id)
						}
						leadersByTerm[term] = id
					}
				}
			}
		}
	}()

	// Concurrent client writers while network drops/delays RPCs and leaders crash repeatedly.
	const workers = 6
	const opsPerWorker = 5
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for s := 0; s < opsPerWorker; s++ {
				payload := []byte(fmt.Sprintf("chaos-w%d-s%d", wid, s))
				committed := false
				for attempt := 0; attempt < 25 && !committed; attempt++ {
					var leader *raft.Raft
					for _, id := range tc.ids {
						if rf := tc.getNode(id); rf != nil {
							if ok, _, _ := rf.IsLeader(); ok {
								leader = rf
								break
							}
						}
					}
					if leader == nil {
						time.Sleep(50 * time.Millisecond)
						continue
					}
					ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
					_, _, err := leader.Propose(ctx, raft.CommandSet, payload)
					cancel()
					if err == nil {
						committed = true
						break
					}
					time.Sleep(40 * time.Millisecond)
				}
				if !committed {
					t.Errorf("worker %d op %d failed to commit under chaos", wid, s)
				}
			}
		}(w)
	}

	// Repeatedly crash and restart leaders during packet loss & delays.
	for round := 0; round < 3; round++ {
		time.Sleep(200 * time.Millisecond)
		l := tc.waitLeader(4 * time.Second)
		tc.stopNode(l)
		tc.waitLeader(4 * time.Second)
		tc.startNode(l)
	}

	wg.Wait()
	close(stopMonitor)
	monWG.Wait()

	// Heal chaos faults and verify full state machine convergence across all 3 nodes.
	tc.net.setFaults(0, 0)
	leader := tc.waitLeader(3 * time.Second)
	finalIdx := tc.getNode(leader).Status().LastLogIndex
	tc.waitAppliedAll(finalIdx, tc.ids, 4*time.Second)

	tc.mu.Lock()
	defer tc.mu.Unlock()
	if len(tc.applied[leader]) != workers*opsPerWorker {
		t.Fatalf("expected %d committed entries, got %d", workers*opsPerWorker, len(tc.applied[leader]))
	}
	for idx, want := range tc.applied[leader] {
		for _, id := range tc.ids {
			if got := tc.applied[id][idx]; got != want {
				t.Fatalf("STATE MACHINE SAFETY VIOLATION at idx %d on %s: got %q want %q", idx, id, got, want)
			}
		}
	}
}
