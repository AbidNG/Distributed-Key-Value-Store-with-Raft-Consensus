package cluster_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/kv"
	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/raft"
	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/storage"
	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/transport"
)

type clusterNode struct {
	cfg   raft.PeerConfig
	db    string
	store *storage.BoltStore
	tr    *transport.GRPCTransport
	rf    *raft.Raft
	sm    *kv.StateMachine
	srv   *kv.Server
}

type e2eCluster struct {
	t                 *testing.T
	ids               []string
	configs           map[string]raft.PeerConfig
	dbPaths           map[string]string
	nodes             map[string]*clusterNode
	snapshotThreshold uint64
	client            *http.Client
}

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

func newE2ECluster(t *testing.T, snapshotThreshold uint64) *e2eCluster {
	t.Helper()
	dir := t.TempDir()
	c := &e2eCluster{
		t:                 t,
		ids:               []string{"node1", "node2", "node3"},
		configs:           make(map[string]raft.PeerConfig, 3),
		dbPaths:           make(map[string]string, 3),
		nodes:             make(map[string]*clusterNode, 3),
		snapshotThreshold: snapshotThreshold,
		client:            &http.Client{Timeout: 8 * time.Second},
	}

	for _, id := range c.ids {
		c.configs[id] = raft.PeerConfig{
			ID:       id,
			RaftAddr: freeAddr(t),
			HTTPAddr: freeAddr(t),
		}
		c.dbPaths[id] = filepath.Join(dir, id+".db")
	}

	for _, id := range c.ids {
		c.startNode(id)
	}
	t.Cleanup(c.shutdownAll)
	return c
}

func (c *e2eCluster) remotePeers(id string) []raft.PeerConfig {
	var peers []raft.PeerConfig
	for _, pid := range c.ids {
		if pid != id {
			peers = append(peers, c.configs[pid])
		}
	}
	return peers
}

func (c *e2eCluster) startNode(id string) {
	if c.nodes[id] != nil {
		return
	}
	store, err := storage.NewBoltStore(c.dbPaths[id], storage.Options{NoSync: true})
	if err != nil {
		c.t.Fatalf("NewBoltStore(%s): %v", id, err)
	}

	self := c.configs[id]
	peers := c.remotePeers(id)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	tr := transport.NewGRPCTransport(id, self.RaftAddr, peers)
	applyCh := make(chan raft.ApplyMsg, 256)

	rf, err := raft.NewRaft(raft.Config{
		Self:               self,
		Peers:              peers,
		ElectionTimeoutMin: 120 * time.Millisecond,
		ElectionTimeoutMax: 240 * time.Millisecond,
		HeartbeatInterval:  35 * time.Millisecond,
		RPCTimeout:         80 * time.Millisecond,
		SnapshotThreshold:  c.snapshotThreshold,
		Logger:             logger,
	}, store, tr, applyCh)
	if err != nil {
		_ = store.Close()
		c.t.Fatalf("NewRaft(%s): %v", id, err)
	}
	tr.SetHandler(rf)

	sm, err := kv.NewStateMachine(rf, store, applyCh, c.snapshotThreshold, logger)
	if err != nil {
		_ = store.Close()
		c.t.Fatalf("NewStateMachine(%s): %v", id, err)
	}

	srv := kv.NewServer(self, peers, rf, sm, store, logger)

	if err := tr.Start(); err != nil {
		_ = store.Close()
		c.t.Fatalf("tr.Start(%s): %v", id, err)
	}
	sm.Start()
	rf.Start()
	if err := srv.Start(self.HTTPAddr); err != nil {
		rf.Stop()
		sm.Stop()
		tr.Stop()
		_ = store.Close()
		c.t.Fatalf("srv.Start(%s): %v", id, err)
	}

	c.nodes[id] = &clusterNode{
		cfg:   self,
		db:    c.dbPaths[id],
		store: store,
		tr:    tr,
		rf:    rf,
		sm:    sm,
		srv:   srv,
	}
}

func (c *e2eCluster) stopNode(id string) {
	n := c.nodes[id]
	if n == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = n.srv.Stop(ctx)
	cancel()
	n.rf.Stop()
	n.sm.Stop()
	n.tr.Stop()
	_ = n.store.Close()
	delete(c.nodes, id)
}

func (c *e2eCluster) shutdownAll() {
	for _, id := range c.ids {
		c.stopNode(id)
	}
}

func (c *e2eCluster) waitLeader(timeout time.Duration) string {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []string
		for _, id := range c.ids {
			n := c.nodes[id]
			if n == nil {
				continue
			}
			if ok, _, _ := n.rf.IsLeader(); ok {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for single leader")
	return ""
}

func (c *e2eCluster) putKV(nodeID, key, value string) (int, map[string]any) {
	body, _ := json.Marshal(map[string]string{"value": value})
	req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("http://%s/kv/%s", c.configs[nodeID].HTTPAddr, key), bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("PUT %s on %s: %v", key, nodeID, err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (c *e2eCluster) getKV(nodeID, key string, local bool) (int, map[string]any) {
	q := ""
	if local {
		q = "?local=true"
	}
	resp, err := c.client.Get(fmt.Sprintf("http://%s/kv/%s%s", c.configs[nodeID].HTTPAddr, key, q))
	if err != nil {
		c.t.Fatalf("GET %s on %s: %v", key, nodeID, err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (c *e2eCluster) deleteKV(nodeID, key string) (int, map[string]any) {
	req, _ := http.NewRequest(http.MethodDelete, fmt.Sprintf("http://%s/kv/%s", c.configs[nodeID].HTTPAddr, key), nil)
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("DELETE %s on %s: %v", key, nodeID, err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func (c *e2eCluster) waitKeyOnAllNodes(key, want string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		allMatch := true
		for _, id := range c.ids {
			if c.nodes[id] == nil {
				allMatch = false
				break
			}
			val, found, err := c.nodes[id].store.GetKV(key)
			if err != nil || !found || val != want {
				allMatch = false
				break
			}
		}
		if allMatch {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for %s=%q across all nodes", key, want)
}

func TestClusterNormalWriteReadUpdateDeleteAndForwarding(t *testing.T) {
	c := newE2ECluster(t, 0)
	leader := c.waitLeader(3 * time.Second)

	var follower string
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}

	// Write via follower -> transparently forwarded to leader.
	code, _ := c.putKV(follower, "user:1", "Abid")
	if code != http.StatusOK {
		t.Fatalf("expected 200 on follower PUT, got %d", code)
	}

	// Read from leader and verify exact JSON schema.
	code, body := c.getKV(leader, "user:1", false)
	if code != http.StatusOK || body["key"] != "user:1" || body["value"] != "Abid" {
		t.Fatalf("unexpected GET response: code=%d body=%+v", code, body)
	}
	c.waitKeyOnAllNodes("user:1", "Abid", 2*time.Second)

	// Update via leader.
	code, _ = c.putKV(leader, "user:1", "Abid-Updated")
	if code != http.StatusOK {
		t.Fatalf("expected 200 on update PUT, got %d", code)
	}
	c.waitKeyOnAllNodes("user:1", "Abid-Updated", 2*time.Second)

	// List keys via follower.
	resp, err := c.client.Get(fmt.Sprintf("http://%s/kv", c.configs[follower].HTTPAddr))
	if err != nil {
		t.Fatalf("GET /kv: %v", err)
	}
	var listResp struct {
		Keys  []string          `json:"keys"`
		Items map[string]string `json:"items"`
		Count int               `json:"count"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listResp)
	_ = resp.Body.Close()
	if listResp.Count != 1 || listResp.Items["user:1"] != "Abid-Updated" {
		t.Fatalf("unexpected list response: %+v", listResp)
	}

	// Delete via follower.
	code, _ = c.deleteKV(follower, "user:1")
	if code != http.StatusOK {
		t.Fatalf("expected 200 on DELETE, got %d", code)
	}
	code, _ = c.getKV(leader, "user:1", false)
	if code != http.StatusNotFound {
		t.Fatalf("expected 404 after delete, got %d", code)
	}

	// Check /cluster/status, /cluster/leader, /cluster/nodes, /metrics.
	for _, ep := range []string{"/cluster/status", "/cluster/leader", "/cluster/nodes", "/metrics"} {
		r, err := c.client.Get(fmt.Sprintf("http://%s%s", c.configs[follower].HTTPAddr, ep))
		if err != nil {
			t.Fatalf("GET %s: %v", ep, err)
		}
		_ = r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d", ep, r.StatusCode)
		}
	}
}

func TestClusterLeaderCrashAndRecovery(t *testing.T) {
	c := newE2ECluster(t, 0)
	oldLeader := c.waitLeader(3 * time.Second)

	if code, _ := c.putKV(oldLeader, "before_crash", "v1"); code != http.StatusOK {
		t.Fatalf("initial write failed: %d", code)
	}

	// Kill leader.
	c.stopNode(oldLeader)
	newLeader := c.waitLeader(3 * time.Second)
	if newLeader == oldLeader {
		t.Fatalf("expected new leader different from %s", oldLeader)
	}

	// Continue writing to new leader while old leader is down.
	if code, _ := c.putKV(newLeader, "during_outage", "v2"); code != http.StatusOK {
		t.Fatalf("write during leader outage failed: %d", code)
	}

	// Restart old leader; it must rejoin as follower and synchronize missing entries.
	c.startNode(oldLeader)
	c.waitKeyOnAllNodes("before_crash", "v1", 3*time.Second)
	c.waitKeyOnAllNodes("during_outage", "v2", 3*time.Second)

	if isLeader, _, _ := c.nodes[oldLeader].rf.IsLeader(); isLeader {
		t.Fatalf("restarted old leader %s must rejoin as follower", oldLeader)
	}
}

func TestClusterFollowerCrashAndCatchup(t *testing.T) {
	c := newE2ECluster(t, 0)
	leader := c.waitLeader(3 * time.Second)

	var follower string
	for _, id := range c.ids {
		if id != leader {
			follower = id
			break
		}
	}

	c.stopNode(follower)

	for i := 1; i <= 5; i++ {
		if code, _ := c.putKV(leader, fmt.Sprintf("k%d", i), fmt.Sprintf("val%d", i)); code != http.StatusOK {
			t.Fatalf("PUT k%d failed with follower down: %d", i, code)
		}
	}

	c.startNode(follower)
	for i := 1; i <= 5; i++ {
		c.waitKeyOnAllNodes(fmt.Sprintf("k%d", i), fmt.Sprintf("val%d", i), 3*time.Second)
	}
}

func TestClusterNetworkPartition(t *testing.T) {
	c := newE2ECluster(t, 0)
	oldLeader := c.waitLeader(3 * time.Second)

	var others []string
	for _, id := range c.ids {
		if id != oldLeader {
			others = append(others, id)
		}
	}

	// Partition oldLeader from both peers on gRPC transport.
	for _, other := range others {
		c.nodes[oldLeader].tr.SetBlocked(other, true)
		c.nodes[other].tr.SetBlocked(oldLeader, true)
	}

	// Minority side cannot commit writes (must return non-200 / error).
	minCtx, minCancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer minCancel()
	minBody, _ := json.Marshal(map[string]string{"value": "should_fail"})
	minReq, _ := http.NewRequestWithContext(minCtx, http.MethodPut, fmt.Sprintf("http://%s/kv/minority_key", c.configs[oldLeader].HTTPAddr), bytes.NewReader(minBody))
	minReq.Header.Set("Content-Type", "application/json")
	if resp, err := c.client.Do(minReq); err == nil {
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Fatalf("expected minority write to fail, got 200")
		}
	}

	// Majority side elects a new leader and serves writes.
	deadline := time.Now().Add(3 * time.Second)
	var majLeader string
	for time.Now().Before(deadline) {
		for _, id := range others {
			if ok, _, _ := c.nodes[id].rf.IsLeader(); ok {
				majLeader = id
				break
			}
		}
		if majLeader != "" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if majLeader == "" {
		t.Fatal("majority partition did not elect a new leader")
	}

	if code, _ := c.putKV(majLeader, "majority_key", "ok"); code != http.StatusOK {
		t.Fatalf("majority write failed with status %d", code)
	}

	// Heal partition and confirm all 3 nodes converge.
	for _, other := range others {
		c.nodes[oldLeader].tr.SetBlocked(other, false)
		c.nodes[other].tr.SetBlocked(oldLeader, false)
	}
	c.waitKeyOnAllNodes("majority_key", "ok", 3*time.Second)

	if code, _ := c.getKV(oldLeader, "minority_key", true); code != http.StatusNotFound {
		t.Fatalf("expected uncommitted minority_key not to exist, got %d", code)
	}
}

func TestClusterMultipleElectionsAndConsistency(t *testing.T) {
	c := newE2ECluster(t, 0)

	for round := 1; round <= 3; round++ {
		leader := c.waitLeader(3 * time.Second)
		key := fmt.Sprintf("election:%d", round)
		val := fmt.Sprintf("term-round-%d", round)
		if code, _ := c.putKV(leader, key, val); code != http.StatusOK {
			t.Fatalf("round %d PUT failed: %d", round, code)
		}

		// Crash current leader, wait for a new election, then restart crashed node.
		c.stopNode(leader)
		nextLeader := c.waitLeader(3 * time.Second)
		if nextLeader == leader {
			t.Fatalf("round %d expected new leader", round)
		}
		c.startNode(leader)
	}

	for round := 1; round <= 3; round++ {
		c.waitKeyOnAllNodes(fmt.Sprintf("election:%d", round), fmt.Sprintf("term-round-%d", round), 3*time.Second)
	}
}

func TestClusterConcurrentWrites(t *testing.T) {
	c := newE2ECluster(t, 0)
	leader := c.waitLeader(3 * time.Second)

	const total = 24
	var wg sync.WaitGroup
	errs := make(chan error, total)

	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			target := c.ids[n%len(c.ids)]
			key := fmt.Sprintf("conc:%02d", n)
			val := fmt.Sprintf("v-%02d", n)
			body, _ := json.Marshal(map[string]string{"value": val})
			req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("http://%s/kv/%s", c.configs[target].HTTPAddr, key), bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			resp, err := c.client.Do(req)
			if err != nil {
				errs <- err
				return
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				errs <- fmt.Errorf("status %d for %s via %s", resp.StatusCode, key, target)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent write error: %v", err)
	}

	_ = leader
	for i := 0; i < total; i++ {
		c.waitKeyOnAllNodes(fmt.Sprintf("conc:%02d", i), fmt.Sprintf("v-%02d", i), 3*time.Second)
	}
}

func TestClusterDataPersistenceAcrossFullRestart(t *testing.T) {
	c := newE2ECluster(t, 0)
	leader := c.waitLeader(3 * time.Second)

	if code, _ := c.putKV(leader, "persist:a", "alpha"); code != http.StatusOK {
		t.Fatalf("put persist:a failed: %d", code)
	}
	if code, _ := c.putKV(leader, "persist:b", "beta"); code != http.StatusOK {
		t.Fatalf("put persist:b failed: %d", code)
	}
	c.waitKeyOnAllNodes("persist:b", "beta", 2*time.Second)

	// Shut down all 3 nodes completely.
	c.shutdownAll()

	// Restart all 3 nodes from their existing BoltDB files.
	for _, id := range c.ids {
		c.startNode(id)
	}
	newLeader := c.waitLeader(3 * time.Second)

	code, body := c.getKV(newLeader, "persist:a", false)
	if code != http.StatusOK || body["value"] != "alpha" {
		t.Fatalf("expected persist:a=alpha after restart, got %d %+v", code, body)
	}
	code, body = c.getKV(newLeader, "persist:b", false)
	if code != http.StatusOK || body["value"] != "beta" {
		t.Fatalf("expected persist:b=beta after restart, got %d %+v", code, body)
	}
}

func TestClusterSnapshotCompactionAndLaggingNodeRecovery(t *testing.T) {
	// Compact every 8 applied entries.
	c := newE2ECluster(t, 8)
	leader := c.waitLeader(3 * time.Second)

	var laggard string
	for _, id := range c.ids {
		if id != leader {
			laggard = id
			break
		}
	}

	// Stop laggard while leader commits 20 writes and compacts its log.
	c.stopNode(laggard)

	for i := 1; i <= 20; i++ {
		if code, _ := c.putKV(leader, fmt.Sprintf("snap:%02d", i), fmt.Sprintf("val-%02d", i)); code != http.StatusOK {
			t.Fatalf("PUT snap:%02d failed: %d", i, code)
		}
	}

	// Wait until leader has compacted its log.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c.nodes[leader].rf.Status().SnapshotIndex >= 8 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if snapIdx := c.nodes[leader].rf.Status().SnapshotIndex; snapIdx < 8 {
		t.Fatalf("expected leader SnapshotIndex >= 8, got %d", snapIdx)
	}

	// Restart laggard; it must recover via InstallSnapshot + log tail.
	c.startNode(laggard)
	for i := 1; i <= 20; i++ {
		c.waitKeyOnAllNodes(fmt.Sprintf("snap:%02d", i), fmt.Sprintf("val-%02d", i), 4*time.Second)
	}
}

func TestClusterLinearizableReadsDuringPartitionAndLeaderChange(t *testing.T) {
	c := newE2ECluster(t, 0)
	oldLeader := c.waitLeader(3 * time.Second)

	if code, _ := c.putKV(oldLeader, "lin_key", "v1"); code != http.StatusOK {
		t.Fatalf("initial put failed: %d", code)
	}
	c.waitKeyOnAllNodes("lin_key", "v1", 2*time.Second)

	var others []string
	for _, id := range c.ids {
		if id != oldLeader {
			others = append(others, id)
		}
	}

	// Partition oldLeader away from majority.
	for _, other := range others {
		c.nodes[oldLeader].tr.SetBlocked(other, true)
		c.nodes[other].tr.SetBlocked(oldLeader, true)
	}

	// Majority elects newLeader and updates lin_key -> v2.
	deadline := time.Now().Add(3 * time.Second)
	var newLeader string
	for time.Now().Before(deadline) {
		for _, id := range others {
			if ok, _, _ := c.nodes[id].rf.IsLeader(); ok {
				newLeader = id
				break
			}
		}
		if newLeader != "" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if newLeader == "" {
		t.Fatal("majority failed to elect new leader")
	}

	if code, _ := c.putKV(newLeader, "lin_key", "v2"); code != http.StatusOK {
		t.Fatalf("majority update failed: %d", code)
	}

	// Linearizable read directed at partitioned oldLeader MUST NOT return stale "v1".
	reqCtx, reqCancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer reqCancel()
	req, _ := http.NewRequestWithContext(reqCtx, http.MethodGet, fmt.Sprintf("http://%s/kv/lin_key", c.configs[oldLeader].HTTPAddr), nil)
	if resp, err := c.client.Do(req); err == nil {
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Fatalf("STALE READ VIOLATION: partitioned oldLeader returned 200 %+v", body)
		}
	}

	// Heal partition and verify all nodes return v2.
	for _, other := range others {
		c.nodes[oldLeader].tr.SetBlocked(other, false)
		c.nodes[other].tr.SetBlocked(oldLeader, false)
	}
	c.waitKeyOnAllNodes("lin_key", "v2", 3*time.Second)

	code, body := c.getKV(oldLeader, "lin_key", false)
	if code != http.StatusOK || body["value"] != "v2" {
		t.Fatalf("expected linearizable read v2 after heal, got %d %+v", code, body)
	}
}

func TestClusterInterruptedSnapshotRecovery(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "interrupted_snap.db")
	store, err := storage.NewBoltStore(dbPath, storage.Options{NoSync: true})
	if err != nil {
		t.Fatalf("NewBoltStore: %v", err)
	}

	// Simulate node had applied KV state up to index 3.
	if err := store.ApplyKVSet(1, "k1", "stale-v1"); err != nil {
		t.Fatalf("ApplyKVSet: %v", err)
	}
	if err := store.ApplyKVSet(3, "k_old", "should-be-removed"); err != nil {
		t.Fatalf("ApplyKVSet 3: %v", err)
	}

	// Simulate crash right after Raft persisted snapshot at index 25,
	// before StateMachine could run RestoreKVSnapshot.
	snapPayload, _ := json.Marshal(map[string]string{
		"k1": "snap-v2",
		"k2": "recovered-from-snapshot",
	})
	if err := store.SaveSnapshot(raft.Snapshot{
		LastIncludedIndex: 25,
		LastIncludedTerm:  4,
		Data:              snapPayload,
	}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	_ = store.Close()

	// Reopen store and start Raft + StateMachine; KV bucket must recover to snapshot at 25.
	reopened, err := storage.NewBoltStore(dbPath, storage.Options{NoSync: true})
	if err != nil {
		t.Fatalf("reopen BoltStore: %v", err)
	}
	defer reopened.Close()

	applyCh := make(chan raft.ApplyMsg, 16)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	self := raft.PeerConfig{ID: "node1", RaftAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0"}
	rf, err := raft.NewRaft(raft.Config{Self: self, Logger: logger}, reopened, transport.NewGRPCTransport("node1", "127.0.0.1:0", nil), applyCh)
	if err != nil {
		t.Fatalf("NewRaft: %v", err)
	}
	defer rf.Stop()

	sm, err := kv.NewStateMachine(rf, reopened, applyCh, 0, logger)
	if err != nil {
		t.Fatalf("NewStateMachine: %v", err)
	}
	sm.Start()
	defer sm.Stop()

	lastApplied, err := reopened.LastAppliedKV()
	if err != nil || lastApplied != 25 {
		t.Fatalf("expected recovered kv last_applied=25, got %d (err=%v)", lastApplied, err)
	}
	if v, ok, _ := reopened.GetKV("k1"); !ok || v != "snap-v2" {
		t.Fatalf("expected k1=snap-v2, got %q (ok=%v)", v, ok)
	}
	if v, ok, _ := reopened.GetKV("k2"); !ok || v != "recovered-from-snapshot" {
		t.Fatalf("expected k2=recovered-from-snapshot, got %q (ok=%v)", v, ok)
	}
	if _, ok, _ := reopened.GetKV("k_old"); ok {
		t.Fatalf("expected stale k_old to be cleared by snapshot recovery")
	}
}

func TestClusterSimultaneousWritesDuringLeaderChanges(t *testing.T) {
	c := newE2ECluster(t, 0)
	_ = c.waitLeader(3 * time.Second)

	const writers = 6
	const opsPerWriter = 6
	var (
		mu       sync.Mutex
		acked    = make(map[string]string)
		wg       sync.WaitGroup
		stopFlag = make(chan struct{})
	)

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for s := 0; s < opsPerWriter; s++ {
				select {
				case <-stopFlag:
					return
				default:
				}
				key := fmt.Sprintf("sim:w%d:s%d", wid, s)
				val := fmt.Sprintf("val-%d-%d", wid, s)
				for attempt := 0; attempt < 15; attempt++ {
					target := c.ids[(wid+attempt)%len(c.ids)]
					body, _ := json.Marshal(map[string]string{"value": val})
					req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("http://%s/kv/%s", c.configs[target].HTTPAddr, key), bytes.NewReader(body))
					req.Header.Set("Content-Type", "application/json")
					resp, err := c.client.Do(req)
					if err == nil {
						_ = resp.Body.Close()
						if resp.StatusCode == http.StatusOK {
							mu.Lock()
							acked[key] = val
							mu.Unlock()
							break
						}
					}
					time.Sleep(60 * time.Millisecond)
				}
			}
		}(w)
	}

	// Kill and restart leaders twice while simultaneous writes are in flight.
	for round := 0; round < 2; round++ {
		time.Sleep(150 * time.Millisecond)
		l := c.waitLeader(3 * time.Second)
		c.stopNode(l)
		c.waitLeader(3 * time.Second)
		c.startNode(l)
	}

	wg.Wait()
	close(stopFlag)

	mu.Lock()
	defer mu.Unlock()
	if len(acked) < writers*opsPerWriter/2 {
		t.Fatalf("too few writes acknowledged during leader changes: %d", len(acked))
	}
	for k, v := range acked {
		c.waitKeyOnAllNodes(k, v, 4*time.Second)
	}
}

func TestClusterDuplicateClientRequestsAndRetries(t *testing.T) {
	c := newE2ECluster(t, 0)
	leader := c.waitLeader(3 * time.Second)

	// Send duplicate PUT requests concurrently across leader and followers.
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			target := c.ids[idx%len(c.ids)]
			code, _ := c.putKV(target, "dup:key", "idempotent-val")
			if code != http.StatusOK {
				t.Errorf("duplicate PUT on %s returned %d", target, code)
			}
		}(i)
	}
	wg.Wait()
	c.waitKeyOnAllNodes("dup:key", "idempotent-val", 2*time.Second)

	// Retry DELETE multiple times; all retries remain idempotent.
	for _, target := range c.ids {
		code, _ := c.deleteKV(target, "dup:key")
		if code != http.StatusOK {
			t.Fatalf("DELETE retry on %s returned %d", target, code)
		}
	}
	code, _ := c.getKV(leader, "dup:key", false)
	if code != http.StatusNotFound {
		t.Fatalf("expected 404 after retried DELETE, got %d", code)
	}
}

func TestClusterGracefulShutdownAndRestartEveryNode(t *testing.T) {
	c := newE2ECluster(t, 0)
	_ = c.waitLeader(3 * time.Second)

	// Gracefully stop and restart each node one at a time while writing.
	for i, id := range c.ids {
		key := fmt.Sprintf("graceful:%s", id)
		val := fmt.Sprintf("step-%d", i)

		c.stopNode(id)
		// Write via another surviving node.
		other := c.ids[(i+1)%len(c.ids)]
		leader := c.waitLeader(3 * time.Second)
		_ = other
		if code, _ := c.putKV(leader, key, val); code != http.StatusOK {
			t.Fatalf("write while %s stopped failed: %d", id, code)
		}
		c.startNode(id)
		c.waitKeyOnAllNodes(key, val, 3*time.Second)
	}

	// Gracefully shut down the entire cluster and restart all 3 nodes.
	c.shutdownAll()
	for _, id := range c.ids {
		c.startNode(id)
	}
	_ = c.waitLeader(3 * time.Second)

	for i, id := range c.ids {
		c.waitKeyOnAllNodes(fmt.Sprintf("graceful:%s", id), fmt.Sprintf("step-%d", i), 3*time.Second)
	}
}

func TestClusterSnapshotsUnderConcurrentWrites(t *testing.T) {
	// Frequent compaction every 6 entries while concurrent writes and manual snapshots run.
	c := newE2ECluster(t, 6)
	leader := c.waitLeader(3 * time.Second)

	const workers = 6
	const keysPerWorker = 8
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for k := 0; k < keysPerWorker; k++ {
				key := fmt.Sprintf("csnap:w%d:k%d", wid, k)
				val := fmt.Sprintf("v-%d-%d", wid, k)
				for attempt := 0; attempt < 5; attempt++ {
					target := c.ids[(wid+k+attempt)%len(c.ids)]
					code, _ := c.putKV(target, key, val)
					if code == http.StatusOK {
						break
					}
					time.Sleep(30 * time.Millisecond)
				}
			}
		}(w)
	}

	// Trigger manual snapshot concurrently on the leader mid-load.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 3; i++ {
			time.Sleep(60 * time.Millisecond)
			resp, err := c.client.Post(fmt.Sprintf("http://%s/cluster/snapshot", c.configs[leader].HTTPAddr), "application/json", nil)
			if err == nil {
				_ = resp.Body.Close()
			}
		}
	}()

	wg.Wait()

	if snapIdx := c.nodes[leader].rf.Status().SnapshotIndex; snapIdx == 0 {
		t.Fatalf("expected non-zero SnapshotIndex after concurrent writes, got 0")
	}
	for w := 0; w < workers; w++ {
		for k := 0; k < keysPerWorker; k++ {
			c.waitKeyOnAllNodes(fmt.Sprintf("csnap:w%d:k%d", w, k), fmt.Sprintf("v-%d-%d", w, k), 4*time.Second)
		}
	}
}
