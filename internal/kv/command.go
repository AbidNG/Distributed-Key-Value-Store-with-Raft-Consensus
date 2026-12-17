package kv

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"

	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/raft"
	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/storage"
)

// CommandPayload is the JSON-serialized payload stored in Raft log entries.
type CommandPayload struct {
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// StateMachine consumes committed Raft ApplyMsg events and applies them
// deterministically to the BoltDB KV store.
type StateMachine struct {
	rf                *raft.Raft
	store             *storage.BoltStore
	applyCh           <-chan raft.ApplyMsg
	snapshotThreshold uint64
	logger            *slog.Logger

	mu                sync.Mutex
	appliedIdx        uint64
	lastSnapshotIndex uint64
	waiters           map[uint64][]chan struct{}

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewStateMachine initializes a StateMachine backed by BoltStore and a Raft node.
func NewStateMachine(rf *raft.Raft, store *storage.BoltStore, applyCh <-chan raft.ApplyMsg, snapshotThreshold uint64, logger *slog.Logger) (*StateMachine, error) {
	lastApplied, err := store.LastAppliedKV()
	if err != nil {
		return nil, fmt.Errorf("load last applied kv index: %w", err)
	}
	snap, err := store.LoadSnapshot()
	if err != nil {
		return nil, fmt.Errorf("load snapshot metadata: %w", err)
	}
	if logger == nil {
		logger = slog.Default()
	}

	// Recover from interrupted snapshot installation: if Raft persisted a snapshot
	// before the node crashed prior to applying it to the KV bucket, restore it now.
	if snap.LastIncludedIndex > lastApplied {
		if err := store.RestoreKVSnapshot(snap.LastIncludedIndex, snap.Data); err != nil {
			return nil, fmt.Errorf("restore pending snapshot %d: %w", snap.LastIncludedIndex, err)
		}
		lastApplied = snap.LastIncludedIndex
	}

	return &StateMachine{
		rf:                rf,
		store:             store,
		applyCh:           applyCh,
		snapshotThreshold: snapshotThreshold,
		logger:            logger,
		appliedIdx:        lastApplied,
		lastSnapshotIndex: snap.LastIncludedIndex,
		waiters:           make(map[uint64][]chan struct{}),
		stopCh:            make(chan struct{}),
	}, nil
}

// Start runs the background apply loop until Stop is called.
func (sm *StateMachine) Start() {
	sm.wg.Add(1)
	go sm.run()
}

// Stop stops the state machine apply loop and waits for it to exit.
func (sm *StateMachine) Stop() {
	close(sm.stopCh)
	sm.wg.Wait()
}

// WaitApplied blocks until the state machine has applied at least index to BoltDB,
// or until ctx is canceled or the state machine stops.
func (sm *StateMachine) WaitApplied(ctx context.Context, index uint64) error {
	if index == 0 {
		return nil
	}
	sm.mu.Lock()
	if sm.appliedIdx >= index {
		sm.mu.Unlock()
		return nil
	}
	ch := make(chan struct{})
	sm.waiters[index] = append(sm.waiters[index], ch)
	sm.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		sm.mu.Lock()
		if waiters := sm.waiters[index]; len(waiters) > 0 {
			filtered := waiters[:0]
			for _, w := range waiters {
				if w != ch {
					filtered = append(filtered, w)
				}
			}
			if len(filtered) == 0 {
				delete(sm.waiters, index)
			} else {
				sm.waiters[index] = filtered
			}
		}
		sm.mu.Unlock()
		return ctx.Err()
	case <-sm.stopCh:
		return raft.ErrShutdown
	}
}

func (sm *StateMachine) run() {
	defer sm.wg.Done()
	for {
		select {
		case <-sm.stopCh:
			return
		case msg, ok := <-sm.applyCh:
			if !ok {
				return
			}
			if msg.SnapshotValid {
				sm.applySnapshot(msg.Snapshot)
			} else if msg.CommandValid {
				sm.applyCommand(msg.Command)
			}
		}
	}
}

func (sm *StateMachine) applyCommand(entry raft.LogEntry) {
	var err error
	switch entry.Type {
	case raft.CommandNoop:
		err = sm.store.ApplyKVNoop(entry.Index)
	case raft.CommandSet:
		var cmd CommandPayload
		if uErr := json.Unmarshal(entry.Data, &cmd); uErr != nil {
			sm.logger.Error("invalid SET command payload", "index", entry.Index, "err", uErr)
			return
		}
		err = sm.store.ApplyKVSet(entry.Index, cmd.Key, cmd.Value)
	case raft.CommandDelete:
		var cmd CommandPayload
		if uErr := json.Unmarshal(entry.Data, &cmd); uErr != nil {
			sm.logger.Error("invalid DELETE command payload", "index", entry.Index, "err", uErr)
			return
		}
		err = sm.store.ApplyKVDelete(entry.Index, cmd.Key)
	default:
		sm.logger.Warn("unknown raft command type", "type", entry.Type, "index", entry.Index)
		err = sm.store.ApplyKVNoop(entry.Index)
	}

	if err != nil {
		sm.logger.Error("failed to apply entry to boltdb", "index", entry.Index, "err", err)
		return
	}

	sm.markApplied(entry.Index)

	if sm.snapshotThreshold > 0 && entry.Index > sm.lastSnapshotIndex && entry.Index-sm.lastSnapshotIndex >= sm.snapshotThreshold {
		sm.maybeCompact(entry.Index)
	}
}

func (sm *StateMachine) applySnapshot(snap raft.Snapshot) {
	if err := sm.store.RestoreKVSnapshot(snap.LastIncludedIndex, snap.Data); err != nil {
		sm.logger.Error("failed to restore kv snapshot", "index", snap.LastIncludedIndex, "err", err)
		return
	}
	sm.mu.Lock()
	if snap.LastIncludedIndex > sm.lastSnapshotIndex {
		sm.lastSnapshotIndex = snap.LastIncludedIndex
	}
	sm.mu.Unlock()
	sm.markApplied(snap.LastIncludedIndex)
}

func (sm *StateMachine) maybeCompact(upToIndex uint64) {
	applied, data, err := sm.store.DumpKVSnapshot()
	if err != nil {
		sm.logger.Error("failed to dump kv snapshot", "err", err)
		return
	}
	if applied == 0 || applied > upToIndex {
		applied = upToIndex
	}
	if err := sm.rf.Snapshot(applied, data); err != nil {
		sm.logger.Error("failed to trigger raft snapshot", "index", applied, "err", err)
		return
	}
	sm.mu.Lock()
	if applied > sm.lastSnapshotIndex {
		sm.lastSnapshotIndex = applied
	}
	sm.mu.Unlock()
}

func (sm *StateMachine) markApplied(index uint64) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if index > sm.appliedIdx {
		sm.appliedIdx = index
	}
	for idx, chs := range sm.waiters {
		if idx <= sm.appliedIdx {
			for _, ch := range chs {
				close(ch)
			}
			delete(sm.waiters, idx)
		}
	}
}
