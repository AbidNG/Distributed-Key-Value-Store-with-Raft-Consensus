package storage

import (
	"path/filepath"
	"testing"

	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/raft"
)

func TestBoltStoreHardStateAndLogsPersistence(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "node.db")
	store, err := NewBoltStore(dbPath, Options{NoSync: true})
	if err != nil {
		t.Fatalf("NewBoltStore: %v", err)
	}

	if err := store.SaveHardState(raft.HardState{CurrentTerm: 4, VotedFor: "node-2"}); err != nil {
		t.Fatalf("SaveHardState: %v", err)
	}

	entries := []raft.LogEntry{
		{Index: 1, Term: 1, Type: raft.CommandNoop},
		{Index: 2, Term: 2, Type: raft.CommandSet, Data: []byte(`{"key":"a","value":"1"}`)},
		{Index: 3, Term: 4, Type: raft.CommandSet, Data: []byte(`{"key":"b","value":"2"}`)},
	}
	if err := store.AppendLogs(entries); err != nil {
		t.Fatalf("AppendLogs: %v", err)
	}
	if err := store.TruncateSuffix(3); err != nil {
		t.Fatalf("TruncateSuffix: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewBoltStore(dbPath, Options{NoSync: true})
	if err != nil {
		t.Fatalf("reopen NewBoltStore: %v", err)
	}
	defer reopened.Close()

	hs, err := reopened.LoadHardState()
	if err != nil {
		t.Fatalf("LoadHardState: %v", err)
	}
	if hs.CurrentTerm != 4 || hs.VotedFor != "node-2" {
		t.Fatalf("unexpected hard state: %+v", hs)
	}

	logs, err := reopened.LoadLogs()
	if err != nil {
		t.Fatalf("LoadLogs: %v", err)
	}
	if len(logs) != 2 || logs[0].Index != 1 || logs[1].Index != 2 {
		t.Fatalf("unexpected logs after truncate + reopen: %+v", logs)
	}
}

func TestBoltStoreSnapshotAndKVState(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "snap.db")
	store, err := NewBoltStore(dbPath, Options{NoSync: true})
	if err != nil {
		t.Fatalf("NewBoltStore: %v", err)
	}
	defer store.Close()

	if err := store.AppendLogs([]raft.LogEntry{
		{Index: 1, Term: 1, Type: raft.CommandSet},
		{Index: 2, Term: 1, Type: raft.CommandSet},
		{Index: 3, Term: 2, Type: raft.CommandSet},
	}); err != nil {
		t.Fatalf("AppendLogs: %v", err)
	}

	if err := store.ApplyKVSet(1, "user:1", "Abid"); err != nil {
		t.Fatalf("ApplyKVSet 1: %v", err)
	}
	if err := store.ApplyKVSet(2, "user:2", "Alice"); err != nil {
		t.Fatalf("ApplyKVSet 2: %v", err)
	}
	// Idempotent replay of index 2 should not fail or regress.
	if err := store.ApplyKVSet(2, "user:2", "Alice"); err != nil {
		t.Fatalf("idempotent ApplyKVSet: %v", err)
	}
	if err := store.ApplyKVDelete(3, "user:2"); err != nil {
		t.Fatalf("ApplyKVDelete: %v", err)
	}

	applied, snapBytes, err := store.DumpKVSnapshot()
	if err != nil {
		t.Fatalf("DumpKVSnapshot: %v", err)
	}
	if applied != 3 {
		t.Fatalf("expected applied=3, got %d", applied)
	}

	if err := store.SaveSnapshot(raft.Snapshot{
		LastIncludedIndex: 2,
		LastIncludedTerm:  1,
		Data:              snapBytes,
	}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	logs, err := store.LoadLogs()
	if err != nil {
		t.Fatalf("LoadLogs: %v", err)
	}
	if len(logs) != 1 || logs[0].Index != 3 {
		t.Fatalf("expected only index 3 after compaction up to 2, got %+v", logs)
	}

	snap, err := store.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if snap.LastIncludedIndex != 2 || snap.LastIncludedTerm != 1 {
		t.Fatalf("unexpected snapshot metadata: %+v", snap)
	}

	// Verify snapshot restore on a fresh store.
	dbPath2 := filepath.Join(t.TempDir(), "restore.db")
	store2, err := NewBoltStore(dbPath2, Options{NoSync: true})
	if err != nil {
		t.Fatalf("NewBoltStore 2: %v", err)
	}
	defer store2.Close()

	if err := store2.RestoreKVSnapshot(5, snapBytes); err != nil {
		t.Fatalf("RestoreKVSnapshot: %v", err)
	}
	val, ok, err := store2.GetKV("user:1")
	if err != nil || !ok || val != "Abid" {
		t.Fatalf("expected user:1=Abid, got val=%q ok=%v err=%v", val, ok, err)
	}
	if _, ok, _ := store2.GetKV("user:2"); ok {
		t.Fatalf("expected user:2 to be deleted")
	}
}
