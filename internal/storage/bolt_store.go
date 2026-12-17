package storage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go.etcd.io/bbolt"

	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/raft"
)

var (
	bucketRaftMeta = []byte("raft_meta")
	bucketRaftLog  = []byte("raft_log")
	bucketKV       = []byte("kv")
	bucketKVMeta   = []byte("kv_meta")

	keyHardState    = []byte("hard_state")
	keySnapshotMeta = []byte("snapshot_meta")
	keySnapshotData = []byte("snapshot_data")
	keyLastApplied  = []byte("last_applied")
)

// BoltStore persists Raft state (hard state, logs, snapshots) and the KV state machine
// inside a single BoltDB database using ACID transactions.
type BoltStore struct {
	db *bbolt.DB
}

// Options configures BoltStore creation.
type Options struct {
	// NoSync skips fsync on BoltDB transactions when true (useful for fast unit tests).
	NoSync bool
}

// NewBoltStore opens or creates a BoltDB database at dbPath and ensures required buckets exist.
func NewBoltStore(dbPath string, opts Options) (*BoltStore, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("create db dir: %w", err)
	}

	db, err := bbolt.Open(dbPath, 0o600, &bbolt.Options{
		Timeout: 5 * time.Second,
		NoSync:  opts.NoSync,
	})
	if err != nil {
		return nil, fmt.Errorf("open bbolt %s: %w", dbPath, err)
	}

	err = db.Update(func(tx *bbolt.Tx) error {
		for _, b := range [][]byte{bucketRaftMeta, bucketRaftLog, bucketKV, bucketKVMeta} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init buckets: %w", err)
	}

	return &BoltStore{db: db}, nil
}

// Close cleanly closes the underlying BoltDB file.
func (s *BoltStore) Close() error {
	return s.db.Close()
}

// LoadHardState retrieves the persisted Raft term and votedFor.
func (s *BoltStore) LoadHardState() (raft.HardState, error) {
	var hs raft.HardState
	err := s.db.View(func(tx *bbolt.Tx) error {
		raw := tx.Bucket(bucketRaftMeta).Get(keyHardState)
		if len(raw) == 0 {
			return nil
		}
		return json.Unmarshal(raw, &hs)
	})
	return hs, err
}

// SaveHardState atomically persists Raft term and votedFor.
func (s *BoltStore) SaveHardState(hs raft.HardState) error {
	raw, err := json.Marshal(hs)
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(bucketRaftMeta).Put(keyHardState, raw)
	})
}

// LoadLogs returns all persisted Raft log entries in ascending index order.
func (s *BoltStore) LoadLogs() ([]raft.LogEntry, error) {
	var entries []raft.LogEntry
	err := s.db.View(func(tx *bbolt.Tx) error {
		c := tx.Bucket(bucketRaftLog).Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if len(k) != 8 || len(v) < 9 {
				return fmt.Errorf("corrupt log record")
			}
			idx := binary.BigEndian.Uint64(k)
			term := binary.BigEndian.Uint64(v[:8])
			cmdType := raft.CommandType(v[8])
			data := make([]byte, len(v)-9)
			copy(data, v[9:])
			entries = append(entries, raft.LogEntry{
				Index: idx,
				Term:  term,
				Type:  cmdType,
				Data:  data,
			})
		}
		return nil
	})
	return entries, err
}

// AppendLogs persists new log entries keyed by big-endian index.
func (s *BoltStore) AppendLogs(entries []raft.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	return s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucketRaftLog)
		var k [8]byte
		for _, e := range entries {
			binary.BigEndian.PutUint64(k[:], e.Index)
			val := make([]byte, 9+len(e.Data))
			binary.BigEndian.PutUint64(val[:8], e.Term)
			val[8] = byte(e.Type)
			copy(val[9:], e.Data)
			if err := b.Put(k[:], val); err != nil {
				return err
			}
		}
		return nil
	})
}

// TruncateSuffix deletes all log entries with Index >= fromIndex.
func (s *BoltStore) TruncateSuffix(fromIndex uint64) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucketRaftLog)
		c := b.Cursor()
		var start [8]byte
		binary.BigEndian.PutUint64(start[:], fromIndex)

		var keys [][]byte
		for k, _ := c.Seek(start[:]); k != nil; k, _ = c.Next() {
			cp := make([]byte, len(k))
			copy(cp, k)
			keys = append(keys, cp)
		}
		for _, k := range keys {
			if err := b.Delete(k); err != nil {
				return err
			}
		}
		return nil
	})
}

// CompactPrefix deletes all log entries with Index <= upToIndex.
func (s *BoltStore) CompactPrefix(upToIndex uint64) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		return compactLogPrefixTx(tx, upToIndex)
	})
}

func compactLogPrefixTx(tx *bbolt.Tx, upToIndex uint64) error {
	b := tx.Bucket(bucketRaftLog)
	c := b.Cursor()
	var keys [][]byte
	for k, _ := c.First(); k != nil; k, _ = c.Next() {
		if len(k) != 8 {
			continue
		}
		if binary.BigEndian.Uint64(k) <= upToIndex {
			cp := make([]byte, len(k))
			copy(cp, k)
			keys = append(keys, cp)
		} else {
			break
		}
	}
	for _, k := range keys {
		if err := b.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

type snapshotMeta struct {
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
}

// LoadSnapshot retrieves the latest persisted snapshot, returning a zero Snapshot if none exists.
func (s *BoltStore) LoadSnapshot() (raft.Snapshot, error) {
	var snap raft.Snapshot
	err := s.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucketRaftMeta)
		metaRaw := b.Get(keySnapshotMeta)
		if len(metaRaw) == 0 {
			return nil
		}
		var meta snapshotMeta
		if err := json.Unmarshal(metaRaw, &meta); err != nil {
			return err
		}
		dataRaw := b.Get(keySnapshotData)
		data := make([]byte, len(dataRaw))
		copy(data, dataRaw)
		snap = raft.Snapshot{
			LastIncludedIndex: meta.LastIncludedIndex,
			LastIncludedTerm:  meta.LastIncludedTerm,
			Data:              data,
		}
		return nil
	})
	return snap, err
}

// SaveSnapshot atomically writes the snapshot metadata/bytes and compacts superseded log entries.
func (s *BoltStore) SaveSnapshot(snap raft.Snapshot) error {
	metaRaw, err := json.Marshal(snapshotMeta{
		LastIncludedIndex: snap.LastIncludedIndex,
		LastIncludedTerm:  snap.LastIncludedTerm,
	})
	if err != nil {
		return err
	}
	return s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucketRaftMeta)
		if err := b.Put(keySnapshotMeta, metaRaw); err != nil {
			return err
		}
		if err := b.Put(keySnapshotData, snap.Data); err != nil {
			return err
		}
		return compactLogPrefixTx(tx, snap.LastIncludedIndex)
	})
}

// LastAppliedKV returns the highest Raft log index applied to the KV state machine.
func (s *BoltStore) LastAppliedKV() (uint64, error) {
	var idx uint64
	err := s.db.View(func(tx *bbolt.Tx) error {
		raw := tx.Bucket(bucketKVMeta).Get(keyLastApplied)
		if len(raw) == 8 {
			idx = binary.BigEndian.Uint64(raw)
		}
		return nil
	})
	return idx, err
}

// ApplyKVSet idempotently applies a SET mutation at the given Raft log index.
func (s *BoltStore) ApplyKVSet(index uint64, key, value string) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		if applied := readLastAppliedTx(tx); index <= applied {
			return nil
		}
		if err := tx.Bucket(bucketKV).Put([]byte(key), []byte(value)); err != nil {
			return err
		}
		return writeLastAppliedTx(tx, index)
	})
}

// ApplyKVDelete idempotently applies a DELETE mutation at the given Raft log index.
func (s *BoltStore) ApplyKVDelete(index uint64, key string) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		if applied := readLastAppliedTx(tx); index <= applied {
			return nil
		}
		if err := tx.Bucket(bucketKV).Delete([]byte(key)); err != nil {
			return err
		}
		return writeLastAppliedTx(tx, index)
	})
}

// ApplyKVNoop records a no-op log entry index in kv_meta.
func (s *BoltStore) ApplyKVNoop(index uint64) error {
	return s.db.Update(func(tx *bbolt.Tx) error {
		if applied := readLastAppliedTx(tx); index <= applied {
			return nil
		}
		return writeLastAppliedTx(tx, index)
	})
}

// DumpKVSnapshot serializes the full KV bucket along with the atomic last_applied index.
func (s *BoltStore) DumpKVSnapshot() (uint64, []byte, error) {
	var applied uint64
	kvMap := make(map[string]string)

	err := s.db.View(func(tx *bbolt.Tx) error {
		applied = readLastAppliedTx(tx)
		c := tx.Bucket(bucketKV).Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			kvMap[string(k)] = string(v)
		}
		return nil
	})
	if err != nil {
		return 0, nil, err
	}

	raw, err := json.Marshal(kvMap)
	if err != nil {
		return 0, nil, err
	}
	return applied, raw, nil
}

// RestoreKVSnapshot atomically replaces the KV bucket contents with a snapshot if newer.
func (s *BoltStore) RestoreKVSnapshot(index uint64, data []byte) error {
	kvMap := make(map[string]string)
	if len(data) > 0 {
		if err := json.Unmarshal(data, &kvMap); err != nil {
			return fmt.Errorf("unmarshal kv snapshot: %w", err)
		}
	}

	return s.db.Update(func(tx *bbolt.Tx) error {
		if applied := readLastAppliedTx(tx); index <= applied {
			return nil
		}
		if err := tx.DeleteBucket(bucketKV); err != nil && err != bbolt.ErrBucketNotFound {
			return err
		}
		b, err := tx.CreateBucket(bucketKV)
		if err != nil {
			return err
		}
		for k, v := range kvMap {
			if err := b.Put([]byte(k), []byte(v)); err != nil {
				return err
			}
		}
		return writeLastAppliedTx(tx, index)
	})
}

// GetKV reads a single key from the committed KV bucket.
func (s *BoltStore) GetKV(key string) (string, bool, error) {
	var val string
	var found bool
	err := s.db.View(func(tx *bbolt.Tx) error {
		raw := tx.Bucket(bucketKV).Get([]byte(key))
		if raw != nil {
			val = string(raw)
			found = true
		}
		return nil
	})
	return val, found, err
}

// ListKV returns a copy of all key-value pairs in the committed KV bucket.
func (s *BoltStore) ListKV() (map[string]string, error) {
	result := make(map[string]string)
	err := s.db.View(func(tx *bbolt.Tx) error {
		c := tx.Bucket(bucketKV).Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			result[string(k)] = string(v)
		}
		return nil
	})
	return result, err
}

// KeyCount returns the number of keys currently stored in the KV bucket.
func (s *BoltStore) KeyCount() (int, error) {
	var count int
	err := s.db.View(func(tx *bbolt.Tx) error {
		count = tx.Bucket(bucketKV).Stats().KeyN
		return nil
	})
	return count, err
}

func readLastAppliedTx(tx *bbolt.Tx) uint64 {
	raw := tx.Bucket(bucketKVMeta).Get(keyLastApplied)
	if len(raw) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(raw)
}

func writeLastAppliedTx(tx *bbolt.Tx, index uint64) error {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], index)
	return tx.Bucket(bucketKVMeta).Put(keyLastApplied, buf[:])
}
