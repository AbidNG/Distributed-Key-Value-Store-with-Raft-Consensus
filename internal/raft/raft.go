package raft

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"
)

type proposalWaiter struct {
	term uint64
	ch   chan error
}

// Raft implements the Raft consensus state machine: leader election,
// log replication, safety checks, snapshots, and log compaction.
type Raft struct {
	mu sync.Mutex

	cfg       Config
	store     Storage
	transport Transport
	applyCh   chan ApplyMsg
	logger    *slog.Logger

	// Persistent state on all servers (mirrored in Storage).
	currentTerm uint64
	votedFor    string
	log         []LogEntry // log[0] is always the snapshot sentinel {Index: snapshotIndex, Term: snapshotTerm}

	snapshotIndex uint64
	snapshotTerm  uint64

	// Volatile state on all servers.
	commitIndex uint64
	lastApplied uint64
	state       Role
	leaderID    string

	// Volatile state on leaders.
	nextIndex     map[string]uint64
	matchIndex    map[string]uint64
	peerContact   map[string]time.Time
	peerReachable map[string]bool

	// Election & replication coordination.
	electionDeadline time.Time
	rng              *rand.Rand
	waiters          map[uint64]proposalWaiter
	pendingSnapshot  *Snapshot

	applyNotify      chan struct{}
	replicateTrigger chan struct{}
	stopCh           chan struct{}
	stopped          bool
	wg               sync.WaitGroup
}

// NewRaft constructs and restores a Raft node from durable Storage.
// Call Start() to begin background election, replication, and apply loops.
func NewRaft(cfg Config, store Storage, transport Transport, applyCh chan ApplyMsg) (*Raft, error) {
	if cfg.Self.ID == "" {
		return nil, fmt.Errorf("raft: self ID must not be empty")
	}
	seen := map[string]bool{cfg.Self.ID: true}
	for _, p := range cfg.Peers {
		if p.ID == "" {
			return nil, fmt.Errorf("raft: peer ID must not be empty")
		}
		if seen[p.ID] {
			return nil, fmt.Errorf("raft: duplicate node ID %q", p.ID)
		}
		seen[p.ID] = true
	}
	cfg.applyDefaults()

	hs, err := store.LoadHardState()
	if err != nil {
		return nil, fmt.Errorf("raft: load hard state: %w", err)
	}
	snap, err := store.LoadSnapshot()
	if err != nil {
		return nil, fmt.Errorf("raft: load snapshot: %w", err)
	}
	logs, err := store.LoadLogs()
	if err != nil {
		return nil, fmt.Errorf("raft: load logs: %w", err)
	}

	inMemLog := make([]LogEntry, 1, 1+len(logs))
	inMemLog[0] = LogEntry{
		Index: snap.LastIncludedIndex,
		Term:  snap.LastIncludedTerm,
	}
	for _, entry := range logs {
		if entry.Index > snap.LastIncludedIndex {
			inMemLog = append(inMemLog, entry)
		}
	}

	rf := &Raft{
		cfg:              cfg,
		store:            store,
		transport:        transport,
		applyCh:          applyCh,
		logger:           cfg.Logger.With("node_id", cfg.Self.ID),
		currentTerm:      hs.CurrentTerm,
		votedFor:         hs.VotedFor,
		log:              inMemLog,
		snapshotIndex:    snap.LastIncludedIndex,
		snapshotTerm:     snap.LastIncludedTerm,
		commitIndex:      snap.LastIncludedIndex,
		lastApplied:      snap.LastIncludedIndex,
		state:            Follower,
		nextIndex:        make(map[string]uint64, len(cfg.Peers)),
		matchIndex:       make(map[string]uint64, len(cfg.Peers)),
		peerContact:      make(map[string]time.Time, len(cfg.Peers)),
		peerReachable:    make(map[string]bool, len(cfg.Peers)),
		rng:              rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(len(cfg.Self.ID)*7919))),
		waiters:          make(map[uint64]proposalWaiter),
		applyNotify:      make(chan struct{}, 1),
		replicateTrigger: make(chan struct{}, 1),
		stopCh:           make(chan struct{}),
	}
	rf.resetElectionTimerLocked()
	return rf, nil
}

// Start launches the Raft background goroutines (election timer, heartbeat/replication, applier).
func (rf *Raft) Start() {
	rf.wg.Add(3)
	go rf.electionLoop()
	go rf.replicationLoop()
	go rf.applyLoop()
}

// Stop gracefully shuts down all Raft background loops and fails pending client proposals.
func (rf *Raft) Stop() {
	rf.mu.Lock()
	if rf.stopped {
		rf.mu.Unlock()
		return
	}
	rf.stopped = true
	rf.failAllWaitersLocked(ErrShutdown)
	close(rf.stopCh)
	rf.mu.Unlock()

	rf.wg.Wait()
}

// Status returns a point-in-time snapshot of the node's Raft state.
func (rf *Raft) Status() Status {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	peers := make(map[string]PeerReplication, len(rf.cfg.Peers))
	for _, p := range rf.cfg.Peers {
		peers[p.ID] = PeerReplication{
			NextIndex:   rf.nextIndex[p.ID],
			MatchIndex:  rf.matchIndex[p.ID],
			LastContact: rf.peerContact[p.ID],
			Reachable:   rf.peerReachable[p.ID],
		}
	}

	return Status{
		ID:            rf.cfg.Self.ID,
		Role:          rf.state.String(),
		Term:          rf.currentTerm,
		LeaderID:      rf.leaderID,
		VotedFor:      rf.votedFor,
		CommitIndex:   rf.commitIndex,
		LastApplied:   rf.lastApplied,
		LastLogIndex:  rf.lastLogIndexLocked(),
		LastLogTerm:   rf.lastLogTermLocked(),
		SnapshotIndex: rf.snapshotIndex,
		SnapshotTerm:  rf.snapshotTerm,
		Peers:         peers,
	}
}

// IsLeader reports whether this node currently believes it is the cluster leader, along with its term and leaderID.
func (rf *Raft) IsLeader() (bool, uint64, string) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.state == Leader && !rf.stopped, rf.currentTerm, rf.leaderID
}

// Propose submits a command to the Raft log and blocks until it is committed and applied
// to the state machine, leadership is lost, or ctx expires.
func (rf *Raft) Propose(ctx context.Context, cmdType CommandType, data []byte) (uint64, uint64, error) {
	rf.mu.Lock()
	if rf.stopped {
		rf.mu.Unlock()
		return 0, 0, ErrShutdown
	}
	if rf.state != Leader {
		rf.mu.Unlock()
		return 0, 0, ErrNotLeader
	}

	entry := LogEntry{
		Index: rf.lastLogIndexLocked() + 1,
		Term:  rf.currentTerm,
		Type:  cmdType,
		Data:  append([]byte(nil), data...),
	}
	if err := rf.store.AppendLogs([]LogEntry{entry}); err != nil {
		rf.mu.Unlock()
		return 0, 0, fmt.Errorf("persist log entry: %w", err)
	}
	rf.log = append(rf.log, entry)

	waitCh := make(chan error, 1)
	rf.waiters[entry.Index] = proposalWaiter{term: entry.Term, ch: waitCh}

	if len(rf.cfg.Peers) == 0 {
		rf.advanceCommitIndexLocked()
	} else {
		rf.triggerReplication()
	}
	rf.mu.Unlock()

	select {
	case err := <-waitCh:
		if err != nil {
			return 0, 0, err
		}
		return entry.Index, entry.Term, nil
	case <-ctx.Done():
		rf.mu.Lock()
		if w, ok := rf.waiters[entry.Index]; ok && w.term == entry.Term {
			delete(rf.waiters, entry.Index)
		}
		rf.mu.Unlock()
		return 0, 0, ctx.Err()
	case <-rf.stopCh:
		return 0, 0, ErrShutdown
	}
}

// VerifyLeadership confirms with a quorum of peers that this node is still the active
// leader in its current term, ensuring linearizable reads.
func (rf *Raft) VerifyLeadership(ctx context.Context) error {
	_, err := rf.ReadIndex(ctx)
	return err
}

// ReadIndex confirms quorum leadership in the current term and returns a linearizable
// commit index that the caller's state machine must apply before serving a read.
func (rf *Raft) ReadIndex(ctx context.Context) (uint64, error) {
	rf.mu.Lock()
	if rf.stopped {
		rf.mu.Unlock()
		return 0, ErrShutdown
	}
	if rf.state != Leader {
		rf.mu.Unlock()
		return 0, ErrNotLeader
	}
	savedTerm := rf.currentTerm
	peers := append([]PeerConfig(nil), rf.cfg.Peers...)
	rf.mu.Unlock()

	if len(peers) == 0 {
		if err := rf.waitForCurrentTermCommit(ctx, savedTerm); err != nil {
			return 0, err
		}
		rf.mu.Lock()
		readIdx := rf.commitIndex
		rf.mu.Unlock()
		return readIdx, nil
	}

	// Ensure the leader has committed an entry (e.g. its initial no-op) in savedTerm
	// before choosing readIndex, per Raft §6.4.
	if err := rf.waitForCurrentTermCommit(ctx, savedTerm); err != nil {
		return 0, err
	}

	rf.mu.Lock()
	if rf.stopped {
		rf.mu.Unlock()
		return 0, ErrShutdown
	}
	if rf.state != Leader || rf.currentTerm != savedTerm {
		rf.mu.Unlock()
		return 0, ErrLeadershipLost
	}
	readIndex := rf.commitIndex
	rf.mu.Unlock()

	majority := (len(peers)+1)/2 + 1
	acks := make(chan bool, len(peers))

	for _, p := range peers {
		go func(peerID string) {
			rf.mu.Lock()
			if rf.stopped || rf.state != Leader || rf.currentTerm != savedTerm {
				rf.mu.Unlock()
				acks <- false
				return
			}
			next := rf.nextIndex[peerID]
			prevIdx := uint64(0)
			if next > 0 {
				prevIdx = next - 1
			}
			if prevIdx < rf.snapshotIndex {
				prevIdx = rf.snapshotIndex
			}
			if prevIdx > rf.lastLogIndexLocked() {
				prevIdx = rf.lastLogIndexLocked()
			}
			args := AppendEntriesArgs{
				Term:         savedTerm,
				LeaderID:     rf.cfg.Self.ID,
				PrevLogIndex: prevIdx,
				PrevLogTerm:  rf.entryTermLocked(prevIdx),
				LeaderCommit: rf.commitIndex,
			}
			rf.mu.Unlock()

			rpcCtx, cancel := context.WithTimeout(ctx, rf.cfg.RPCTimeout)
			reply, err := rf.transport.SendAppendEntries(rpcCtx, peerID, args)
			cancel()

			rf.mu.Lock()
			if err == nil {
				rf.peerContact[peerID] = time.Now()
				rf.peerReachable[peerID] = true
				if reply.Term > rf.currentTerm {
					rf.becomeFollowerLocked(reply.Term, "")
					rf.mu.Unlock()
					acks <- false
					return
				}
			} else {
				rf.peerReachable[peerID] = false
			}
			stillLeader := !rf.stopped && rf.state == Leader && rf.currentTerm == savedTerm
			rf.mu.Unlock()

			acks <- (err == nil && stillLeader)
		}(p.ID)
	}

	granted := 1 // count self
	responses := 0
	for responses < len(peers) {
		select {
		case ok := <-acks:
			responses++
			if ok {
				granted++
				if granted >= majority {
					rf.mu.Lock()
					okLeader := !rf.stopped && rf.state == Leader && rf.currentTerm == savedTerm
					rf.mu.Unlock()
					if !okLeader {
						return 0, ErrLeadershipLost
					}
					return readIndex, nil
				}
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-rf.stopCh:
			return 0, ErrShutdown
		}
	}

	return 0, ErrLeadershipLost
}

func (rf *Raft) waitForCurrentTermCommit(ctx context.Context, savedTerm uint64) error {
	deadline := time.NewTimer(rf.cfg.RPCTimeout * 2)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		rf.mu.Lock()
		if rf.stopped {
			rf.mu.Unlock()
			return ErrShutdown
		}
		if rf.state != Leader || rf.currentTerm != savedTerm {
			rf.mu.Unlock()
			return ErrLeadershipLost
		}
		if rf.commitIndex > 0 && rf.entryTermLocked(rf.commitIndex) == savedTerm && rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			return nil
		}
		rf.mu.Unlock()

		select {
		case <-ticker.C:
		case <-deadline.C:
			return ErrTimeout
		case <-ctx.Done():
			return ctx.Err()
		case <-rf.stopCh:
			return ErrShutdown
		}
	}
}

// Snapshot compacts the Raft log up through index, storing the serialized state machine snapshot.
func (rf *Raft) Snapshot(index uint64, data []byte) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if index <= rf.snapshotIndex || index > rf.commitIndex || index > rf.lastApplied || index > rf.lastLogIndexLocked() {
		return nil
	}

	term := rf.entryTermLocked(index)
	snap := Snapshot{
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
		Data:              append([]byte(nil), data...),
	}
	if err := rf.store.SaveSnapshot(snap); err != nil {
		return fmt.Errorf("save snapshot: %w", err)
	}

	offset := int(index - rf.snapshotIndex)
	suffix := make([]LogEntry, len(rf.log)-offset)
	copy(suffix, rf.log[offset:])
	suffix[0] = LogEntry{Index: index, Term: term}

	rf.log = suffix
	rf.snapshotIndex = index
	rf.snapshotTerm = term
	rf.logger.Info("compacted log with snapshot", "snapshot_index", index, "snapshot_term", term, "remaining_log", len(rf.log)-1)
	return nil
}

// HandleRequestVote processes an incoming RequestVote RPC from a candidate.
func (rf *Raft) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.stopped {
		return RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}
	}

	if args.Term < rf.currentTerm {
		return RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term, "")
	}

	lastIdx := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()
	upToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)

	if (rf.votedFor == "" || rf.votedFor == args.CandidateID) && upToDate {
		prevVote := rf.votedFor
		rf.votedFor = args.CandidateID
		if err := rf.persistHardStateLocked(); err != nil {
			rf.votedFor = prevVote
			rf.logger.Error("failed to persist vote", "err", err)
			return RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}
		}
		rf.resetElectionTimerLocked()
		rf.logger.Debug("granted vote", "candidate", args.CandidateID, "term", rf.currentTerm)
		return RequestVoteReply{Term: rf.currentTerm, VoteGranted: true}
	}

	return RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}
}

// HandleAppendEntries processes an incoming AppendEntries RPC (heartbeat or log replication).
func (rf *Raft) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.stopped {
		return AppendEntriesReply{Term: rf.currentTerm, Success: false}
	}

	if args.Term < rf.currentTerm {
		return AppendEntriesReply{Term: rf.currentTerm, Success: false}
	}

	if args.Term > rf.currentTerm || rf.state != Follower {
		rf.becomeFollowerLocked(args.Term, args.LeaderID)
	} else {
		rf.leaderID = args.LeaderID
	}
	rf.resetElectionTimerLocked()

	lastIdx := rf.lastLogIndexLocked()

	// If PrevLogIndex precedes our snapshot, advance past already-snapshotted entries.
	entries := args.Entries
	prevIndex := args.PrevLogIndex
	prevTerm := args.PrevLogTerm

	if prevIndex < rf.snapshotIndex {
		diff := rf.snapshotIndex - prevIndex
		if uint64(len(entries)) <= diff {
			return AppendEntriesReply{Term: rf.currentTerm, Success: true}
		}
		entries = entries[diff:]
		prevIndex = rf.snapshotIndex
		prevTerm = rf.snapshotTerm
	}

	// Consistency check: log must contain an entry at prevIndex with prevTerm.
	if prevIndex > lastIdx {
		return AppendEntriesReply{
			Term:          rf.currentTerm,
			Success:       false,
			ConflictIndex: lastIdx + 1,
			ConflictTerm:  0,
		}
	}

	if rf.entryTermLocked(prevIndex) != prevTerm {
		conflictTerm := rf.entryTermLocked(prevIndex)
		conflictIndex := prevIndex
		for conflictIndex > rf.snapshotIndex+1 && rf.entryTermLocked(conflictIndex-1) == conflictTerm {
			conflictIndex--
		}
		return AppendEntriesReply{
			Term:          rf.currentTerm,
			Success:       false,
			ConflictIndex: conflictIndex,
			ConflictTerm:  conflictTerm,
		}
	}

	// Append new entries, truncating any conflicting suffix first.
	for i, entry := range entries {
		idx := prevIndex + 1 + uint64(i)
		if idx <= rf.lastLogIndexLocked() {
			if rf.entryTermLocked(idx) != entry.Term {
				if err := rf.store.TruncateSuffix(idx); err != nil {
					rf.logger.Error("failed to truncate log suffix", "index", idx, "err", err)
					return AppendEntriesReply{Term: rf.currentTerm, Success: false}
				}
				rf.log = rf.log[:idx-rf.snapshotIndex]
				remaining := entries[i:]
				if err := rf.store.AppendLogs(remaining); err != nil {
					rf.logger.Error("failed to append log entries", "err", err)
					return AppendEntriesReply{Term: rf.currentTerm, Success: false}
				}
				rf.log = append(rf.log, remaining...)
				break
			}
		} else {
			remaining := entries[i:]
			if err := rf.store.AppendLogs(remaining); err != nil {
				rf.logger.Error("failed to append log entries", "err", err)
				return AppendEntriesReply{Term: rf.currentTerm, Success: false}
			}
			rf.log = append(rf.log, remaining...)
			break
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		// Per Raft Figure 2 (AppendEntries rule 5): clamp to the index of the
		// last new entry so uncommitted conflicting tail entries are never committed.
		lastNewEntry := prevIndex + uint64(len(entries))
		newCommit := minUint64(args.LeaderCommit, lastNewEntry)
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.signalApply()
		}
	}

	return AppendEntriesReply{Term: rf.currentTerm, Success: true}
}

// HandleInstallSnapshot processes an incoming InstallSnapshot RPC from the leader.
func (rf *Raft) HandleInstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.stopped {
		return InstallSnapshotReply{Term: rf.currentTerm}
	}

	if args.Term < rf.currentTerm {
		return InstallSnapshotReply{Term: rf.currentTerm}
	}

	if args.Term > rf.currentTerm || rf.state != Follower {
		rf.becomeFollowerLocked(args.Term, args.LeaderID)
	} else {
		rf.leaderID = args.LeaderID
	}
	rf.resetElectionTimerLocked()

	if args.LastIncludedIndex <= rf.snapshotIndex || args.LastIncludedIndex <= rf.commitIndex {
		return InstallSnapshotReply{Term: rf.currentTerm}
	}

	snap := Snapshot{
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
		Data:              append([]byte(nil), args.Data...),
	}
	if err := rf.store.SaveSnapshot(snap); err != nil {
		rf.logger.Error("failed to persist installed snapshot", "err", err)
		return InstallSnapshotReply{Term: rf.currentTerm}
	}

	if args.LastIncludedIndex <= rf.lastLogIndexLocked() &&
		rf.entryTermLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
		offset := int(args.LastIncludedIndex - rf.snapshotIndex)
		suffix := make([]LogEntry, len(rf.log)-offset)
		copy(suffix, rf.log[offset:])
		suffix[0] = LogEntry{Index: snap.LastIncludedIndex, Term: snap.LastIncludedTerm}
		rf.log = suffix
	} else {
		rf.log = []LogEntry{{Index: snap.LastIncludedIndex, Term: snap.LastIncludedTerm}}
	}

	rf.snapshotIndex = snap.LastIncludedIndex
	rf.snapshotTerm = snap.LastIncludedTerm
	rf.commitIndex = snap.LastIncludedIndex
	rf.pendingSnapshot = &snap
	rf.signalApply()

	rf.logger.Info("installed snapshot from leader",
		"leader", args.LeaderID,
		"last_included_index", snap.LastIncludedIndex,
		"last_included_term", snap.LastIncludedTerm,
	)

	return InstallSnapshotReply{Term: rf.currentTerm}
}

func (rf *Raft) electionLoop() {
	defer rf.wg.Done()
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-rf.stopCh:
			return
		case <-ticker.C:
			rf.mu.Lock()
			if !rf.stopped && rf.state != Leader && time.Now().After(rf.electionDeadline) {
				rf.startElectionLocked()
			}
			rf.mu.Unlock()
		}
	}
}

func (rf *Raft) startElectionLocked() {
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.cfg.Self.ID
	rf.leaderID = ""
	if err := rf.persistHardStateLocked(); err != nil {
		rf.logger.Error("failed to persist election hard state", "err", err)
		rf.state = Follower
		return
	}
	rf.resetElectionTimerLocked()

	savedTerm := rf.currentTerm
	lastIdx := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()
	peers := append([]PeerConfig(nil), rf.cfg.Peers...)

	rf.logger.Info("starting election", "term", savedTerm, "last_log_index", lastIdx, "last_log_term", lastTerm)

	// Single-node cluster wins immediately.
	if len(peers) == 0 {
		rf.becomeLeaderLocked()
		return
	}

	majority := (len(peers)+1)/2 + 1
	votes := 1

	for _, peer := range peers {
		go func(peerID string) {
			ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout)
			reply, err := rf.transport.SendRequestVote(ctx, peerID, RequestVoteArgs{
				Term:         savedTerm,
				CandidateID:  rf.cfg.Self.ID,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			})
			cancel()

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if err != nil {
				rf.peerReachable[peerID] = false
				return
			}
			rf.peerContact[peerID] = time.Now()
			rf.peerReachable[peerID] = true

			if rf.stopped || rf.state != Candidate || rf.currentTerm != savedTerm {
				return
			}

			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term, "")
				return
			}

			if reply.VoteGranted {
				votes++
				if votes >= majority && rf.state == Candidate {
					rf.becomeLeaderLocked()
				}
			}
		}(peer.ID)
	}
}

func (rf *Raft) becomeFollowerLocked(term uint64, leaderID string) {
	wasLeader := rf.state == Leader
	termChanged := term > rf.currentTerm

	rf.state = Follower
	rf.leaderID = leaderID
	if termChanged {
		rf.currentTerm = term
		rf.votedFor = ""
		if err := rf.persistHardStateLocked(); err != nil {
			rf.logger.Error("failed to persist follower term", "err", err)
		}
	}
	if wasLeader {
		rf.failAllWaitersLocked(ErrLeadershipLost)
		rf.logger.Info("stepped down from leader", "term", rf.currentTerm, "new_leader", leaderID)
	}
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = Leader
	rf.leaderID = rf.cfg.Self.ID
	nextIdx := rf.lastLogIndexLocked() + 1
	for _, p := range rf.cfg.Peers {
		rf.nextIndex[p.ID] = nextIdx
		rf.matchIndex[p.ID] = 0
	}

	// Append a no-op entry in the new term so entries from earlier terms can be
	// committed promptly and linearizable reads can verify current-term commitment.
	noop := LogEntry{
		Index: rf.lastLogIndexLocked() + 1,
		Term:  rf.currentTerm,
		Type:  CommandNoop,
	}
	if err := rf.store.AppendLogs([]LogEntry{noop}); err != nil {
		rf.logger.Error("failed to append leader no-op entry", "err", err)
	} else {
		rf.log = append(rf.log, noop)
	}

	if len(rf.cfg.Peers) == 0 {
		rf.advanceCommitIndexLocked()
	}

	rf.logger.Info("became leader", "term", rf.currentTerm, "last_log_index", rf.lastLogIndexLocked())
	rf.triggerReplication()
}

func (rf *Raft) replicationLoop() {
	defer rf.wg.Done()
	ticker := time.NewTicker(rf.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-rf.stopCh:
			return
		case <-rf.replicateTrigger:
			rf.broadcastAppendEntries()
		case <-ticker.C:
			rf.broadcastAppendEntries()
		}
	}
}

func (rf *Raft) broadcastAppendEntries() {
	rf.mu.Lock()
	if rf.stopped || rf.state != Leader {
		rf.mu.Unlock()
		return
	}
	savedTerm := rf.currentTerm
	peers := append([]PeerConfig(nil), rf.cfg.Peers...)
	rf.mu.Unlock()

	for _, p := range peers {
		go rf.replicateToPeer(p.ID, savedTerm)
	}
}

func (rf *Raft) replicateToPeer(peerID string, savedTerm uint64) {
	rf.mu.Lock()
	if rf.stopped || rf.state != Leader || rf.currentTerm != savedTerm {
		rf.mu.Unlock()
		return
	}

	nextIdx := rf.nextIndex[peerID]
	if nextIdx <= rf.snapshotIndex {
		snap, err := rf.store.LoadSnapshot()
		if err != nil {
			rf.logger.Error("failed to load snapshot for replication", "peer", peerID, "err", err)
			rf.mu.Unlock()
			return
		}
		args := InstallSnapshotArgs{
			Term:              savedTerm,
			LeaderID:          rf.cfg.Self.ID,
			LastIncludedIndex: snap.LastIncludedIndex,
			LastIncludedTerm:  snap.LastIncludedTerm,
			Data:              snap.Data,
		}
		rf.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout*4)
		reply, err := rf.transport.SendInstallSnapshot(ctx, peerID, args)
		cancel()

		rf.mu.Lock()
		defer rf.mu.Unlock()

		if err != nil {
			rf.peerReachable[peerID] = false
			return
		}
		rf.peerContact[peerID] = time.Now()
		rf.peerReachable[peerID] = true

		if reply.Term > rf.currentTerm {
			rf.becomeFollowerLocked(reply.Term, "")
			return
		}
		if rf.stopped || rf.state != Leader || rf.currentTerm != savedTerm {
			return
		}
		if args.LastIncludedIndex > rf.matchIndex[peerID] {
			rf.matchIndex[peerID] = args.LastIncludedIndex
		}
		if args.LastIncludedIndex+1 > rf.nextIndex[peerID] {
			rf.nextIndex[peerID] = args.LastIncludedIndex + 1
		}
		rf.advanceCommitIndexLocked()
		return
	}

	prevIdx := nextIdx - 1
	prevTerm := rf.entryTermLocked(prevIdx)
	entriesToSend := rf.entriesFromLocked(nextIdx)
	args := AppendEntriesArgs{
		Term:         savedTerm,
		LeaderID:     rf.cfg.Self.ID,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entriesToSend,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), rf.cfg.RPCTimeout)
	reply, err := rf.transport.SendAppendEntries(ctx, peerID, args)
	cancel()

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if err != nil {
		rf.peerReachable[peerID] = false
		return
	}
	rf.peerContact[peerID] = time.Now()
	rf.peerReachable[peerID] = true

	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term, "")
		return
	}
	if rf.stopped || rf.state != Leader || rf.currentTerm != savedTerm {
		return
	}

	if reply.Success {
		sentLast := prevIdx + uint64(len(entriesToSend))
		if sentLast > rf.matchIndex[peerID] {
			rf.matchIndex[peerID] = sentLast
		}
		if sentLast+1 > rf.nextIndex[peerID] {
			rf.nextIndex[peerID] = sentLast + 1
		}
		rf.advanceCommitIndexLocked()
		return
	}

	// Ignore stale rejections for log positions already confirmed replicated.
	if prevIdx < rf.matchIndex[peerID] {
		return
	}

	// Fast rollback using conflict hints from the follower.
	if reply.ConflictTerm == 0 {
		if reply.ConflictIndex > 0 {
			rf.nextIndex[peerID] = reply.ConflictIndex
		}
	} else {
		lastWithTerm := uint64(0)
		for i := len(rf.log) - 1; i >= 1; i-- {
			if rf.log[i].Term == reply.ConflictTerm {
				lastWithTerm = rf.log[i].Index
				break
			}
			if rf.log[i].Term < reply.ConflictTerm {
				break
			}
		}
		if lastWithTerm > 0 {
			rf.nextIndex[peerID] = lastWithTerm + 1
		} else if reply.ConflictIndex > 0 {
			rf.nextIndex[peerID] = reply.ConflictIndex
		}
	}
	if rf.nextIndex[peerID] <= rf.matchIndex[peerID] {
		rf.nextIndex[peerID] = rf.matchIndex[peerID] + 1
	}
	if rf.nextIndex[peerID] < 1 {
		rf.nextIndex[peerID] = 1
	}
}

func (rf *Raft) advanceCommitIndexLocked() {
	majority := (len(rf.cfg.Peers)+1)/2 + 1
	lastIdx := rf.lastLogIndexLocked()

	for n := lastIdx; n > rf.commitIndex; n-- {
		if rf.entryTermLocked(n) != rf.currentTerm {
			// Per Raft §5.4.2, a leader never commits entries from prior terms
			// directly by counting replicas; committing a current-term entry
			// commits all preceding entries indirectly.
			continue
		}
		count := 1 // self
		for _, p := range rf.cfg.Peers {
			if rf.matchIndex[p.ID] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			rf.signalApply()
			break
		}
	}
}

func (rf *Raft) applyLoop() {
	defer rf.wg.Done()

	for {
		rf.mu.Lock()
		for !rf.stopped && rf.pendingSnapshot == nil && rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			select {
			case <-rf.stopCh:
				return
			case <-rf.applyNotify:
				rf.mu.Lock()
			}
		}
		if rf.stopped {
			rf.mu.Unlock()
			return
		}

		// Deliver pending snapshot first if present.
		if rf.pendingSnapshot != nil {
			snap := *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			rf.mu.Unlock()

			select {
			case rf.applyCh <- ApplyMsg{SnapshotValid: true, Snapshot: snap}:
			case <-rf.stopCh:
				return
			}

			rf.mu.Lock()
			if snap.LastIncludedIndex > rf.lastApplied {
				rf.lastApplied = snap.LastIncludedIndex
			}
			rf.mu.Unlock()
			continue
		}

		// Gather committed entries that have not been applied yet.
		start := rf.lastApplied + 1
		if start <= rf.snapshotIndex {
			start = rf.snapshotIndex + 1
		}
		var toApply []LogEntry
		for idx := start; idx <= rf.commitIndex; idx++ {
			offset := int(idx - rf.snapshotIndex)
			if offset >= 1 && offset < len(rf.log) {
				toApply = append(toApply, rf.log[offset])
			}
		}
		rf.mu.Unlock()

		for _, entry := range toApply {
			select {
			case rf.applyCh <- ApplyMsg{CommandValid: true, Command: entry}:
			case <-rf.stopCh:
				return
			}

			rf.mu.Lock()
			if entry.Index > rf.lastApplied {
				rf.lastApplied = entry.Index
			}
			if w, ok := rf.waiters[entry.Index]; ok {
				delete(rf.waiters, entry.Index)
				if w.term == entry.Term {
					w.ch <- nil
				} else {
					w.ch <- ErrLeadershipLost
				}
			}
			rf.mu.Unlock()
		}
	}
}

func (rf *Raft) persistHardStateLocked() error {
	return rf.store.SaveHardState(HardState{
		CurrentTerm: rf.currentTerm,
		VotedFor:    rf.votedFor,
	})
}

func (rf *Raft) lastLogIndexLocked() uint64 {
	return rf.log[len(rf.log)-1].Index
}

func (rf *Raft) lastLogTermLocked() uint64 {
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) entryTermLocked(index uint64) uint64 {
	if index < rf.snapshotIndex || index > rf.lastLogIndexLocked() {
		return 0
	}
	return rf.log[index-rf.snapshotIndex].Term
}

func (rf *Raft) entriesFromLocked(startIndex uint64) []LogEntry {
	if startIndex <= rf.snapshotIndex || startIndex > rf.lastLogIndexLocked() {
		return nil
	}
	src := rf.log[startIndex-rf.snapshotIndex:]
	out := make([]LogEntry, len(src))
	for i, e := range src {
		out[i] = LogEntry{
			Index: e.Index,
			Term:  e.Term,
			Type:  e.Type,
			Data:  append([]byte(nil), e.Data...),
		}
	}
	return out
}

func (rf *Raft) resetElectionTimerLocked() {
	span := rf.cfg.ElectionTimeoutMax - rf.cfg.ElectionTimeoutMin
	jitter := time.Duration(0)
	if span > 0 {
		jitter = time.Duration(rf.rng.Int63n(int64(span)))
	}
	rf.electionDeadline = time.Now().Add(rf.cfg.ElectionTimeoutMin + jitter)
}

func (rf *Raft) failAllWaitersLocked(err error) {
	for idx, w := range rf.waiters {
		w.ch <- err
		delete(rf.waiters, idx)
	}
}

func (rf *Raft) signalApply() {
	select {
	case rf.applyNotify <- struct{}{}:
	default:
	}
}

func (rf *Raft) triggerReplication() {
	select {
	case rf.replicateTrigger <- struct{}{}:
	default:
	}
}

func minUint64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}
