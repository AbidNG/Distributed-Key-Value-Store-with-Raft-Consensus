package raft

// HardState holds the persistent Raft metadata that must survive restarts
// before any RPC response or vote is sent.
type HardState struct {
	CurrentTerm uint64
	VotedFor    string
}

// Storage abstracts durable persistence for Raft metadata, log entries, and snapshots.
type Storage interface {
	// LoadHardState retrieves the persisted term and votedFor values.
	LoadHardState() (HardState, error)
	// SaveHardState atomically persists term and votedFor.
	SaveHardState(HardState) error

	// LoadLogs retrieves all persisted log entries ordered by ascending Index.
	LoadLogs() ([]LogEntry, error)
	// AppendLogs persists new log entries starting at their respective indices.
	AppendLogs(entries []LogEntry) error
	// TruncateSuffix deletes all log entries with Index >= fromIndex.
	TruncateSuffix(fromIndex uint64) error
	// CompactPrefix deletes log entries with Index <= upToIndex after a snapshot is saved.
	CompactPrefix(upToIndex uint64) error

	// LoadSnapshot retrieves the latest persisted snapshot, if any.
	LoadSnapshot() (Snapshot, error)
	// SaveSnapshot atomically persists a snapshot and compacts log entries up to its index.
	SaveSnapshot(Snapshot) error
}
