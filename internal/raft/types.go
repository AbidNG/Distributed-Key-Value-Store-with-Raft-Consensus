package raft

import (
	"errors"
	"log/slog"
	"time"
)

var (
	// ErrNotLeader indicates the node is not currently the Raft leader.
	ErrNotLeader = errors.New("node is not the raft leader")
	// ErrShutdown indicates the Raft node has been stopped.
	ErrShutdown = errors.New("raft node is shut down")
	// ErrLeadershipLost indicates leadership changed before the entry was committed.
	ErrLeadershipLost = errors.New("leadership lost before commit")
	// ErrTimeout indicates a consensus operation timed out.
	ErrTimeout = errors.New("raft operation timed out")
)

// Role represents a node's current Raft state.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// CommandType identifies the kind of operation recorded in a Raft log entry.
type CommandType uint8

const (
	CommandNoop CommandType = iota + 1
	CommandSet
	CommandDelete
)

func (c CommandType) String() string {
	switch c {
	case CommandNoop:
		return "NOOP"
	case CommandSet:
		return "SET"
	case CommandDelete:
		return "DELETE"
	default:
		return "UNKNOWN"
	}
}

// LogEntry is a single entry in the replicated Raft log.
type LogEntry struct {
	Index uint64      `json:"index"`
	Term  uint64      `json:"term"`
	Type  CommandType `json:"type"`
	Data  []byte      `json:"data,omitempty"`
}

// Snapshot captures the compacted state machine at a given log index and term.
type Snapshot struct {
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	Data              []byte `json:"data,omitempty"`
}

// ApplyMsg is emitted by Raft to the state machine once an entry or snapshot is committed.
type ApplyMsg struct {
	CommandValid  bool
	Command       LogEntry
	SnapshotValid bool
	Snapshot      Snapshot
}

// PeerConfig describes addressing information for a cluster member.
type PeerConfig struct {
	ID       string `json:"id"`
	RaftAddr string `json:"raft_addr"`
	HTTPAddr string `json:"http_addr"`
}

// Config configures a Raft node instance.
type Config struct {
	Self               PeerConfig
	Peers              []PeerConfig
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	RPCTimeout         time.Duration
	SnapshotThreshold  uint64
	Logger             *slog.Logger
}

func (c *Config) applyDefaults() {
	if c.ElectionTimeoutMin <= 0 {
		c.ElectionTimeoutMin = 300 * time.Millisecond
	}
	if c.ElectionTimeoutMax <= c.ElectionTimeoutMin {
		c.ElectionTimeoutMax = c.ElectionTimeoutMin * 2
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 100 * time.Millisecond
	}
	if c.RPCTimeout <= 0 {
		c.RPCTimeout = 150 * time.Millisecond
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// PeerReplication tracks the leader's replication progress for a single follower.
type PeerReplication struct {
	NextIndex   uint64    `json:"next_index"`
	MatchIndex  uint64    `json:"match_index"`
	LastContact time.Time `json:"last_contact,omitempty"`
	Reachable   bool      `json:"reachable"`
}

// Status provides an observable snapshot of a Raft node's runtime state.
type Status struct {
	ID            string                     `json:"id"`
	Role          string                     `json:"role"`
	Term          uint64                     `json:"term"`
	LeaderID      string                     `json:"leader_id"`
	VotedFor      string                     `json:"voted_for"`
	CommitIndex   uint64                     `json:"commit_index"`
	LastApplied   uint64                     `json:"last_applied"`
	LastLogIndex  uint64                     `json:"last_log_index"`
	LastLogTerm   uint64                     `json:"last_log_term"`
	SnapshotIndex uint64                     `json:"snapshot_index"`
	SnapshotTerm  uint64                     `json:"snapshot_term"`
	Peers         map[string]PeerReplication `json:"peers,omitempty"`
}
