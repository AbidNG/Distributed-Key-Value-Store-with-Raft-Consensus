package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/kv"
	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/raft"
	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/storage"
	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/transport"
)

func main() {
	nodeID := flag.String("id", envOrDefault("RAFT_NODE_ID", "node1"), "Unique node identifier")
	httpAddr := flag.String("http-addr", envOrDefault("HTTP_ADDR", ":8081"), "HTTP REST listen address")
	raftAddr := flag.String("raft-addr", envOrDefault("RAFT_ADDR", ":9081"), "gRPC Raft listen address")
	peersSpec := flag.String("peers", envOrDefault("RAFT_PEERS", ""), "Comma-separated cluster nodes as id=raftAddr|httpAddr")
	dataDir := flag.String("data-dir", envOrDefault("DATA_DIR", ""), "Directory for BoltDB persistent storage")
	snapshotThreshold := flag.Uint64("snapshot-threshold", envUint64("SNAPSHOT_THRESHOLD", 500), "Compact log after N entries since last snapshot (0 disables)")
	electionMin := flag.Duration("election-min", envDuration("ELECTION_TIMEOUT_MIN", 300*time.Millisecond), "Minimum election timeout")
	electionMax := flag.Duration("election-max", envDuration("ELECTION_TIMEOUT_MAX", 600*time.Millisecond), "Maximum election timeout")
	heartbeat := flag.Duration("heartbeat", envDuration("HEARTBEAT_INTERVAL", 100*time.Millisecond), "Leader heartbeat interval")
	logLevel := flag.String("log-level", envOrDefault("LOG_LEVEL", "info"), "Log level (debug, info, warn, error)")
	noSync := flag.Bool("no-sync", envBool("BOLT_NO_SYNC", false), "Disable fsync on BoltDB transactions (testing only)")
	flag.Parse()

	logger := newLogger(*logLevel).With("node_id", *nodeID)

	selfCfg, remotePeers, err := parseClusterPeers(*nodeID, *raftAddr, *httpAddr, *peersSpec)
	if err != nil {
		logger.Error("invalid cluster peer specification", "err", err)
		os.Exit(1)
	}

	dir := *dataDir
	if dir == "" {
		dir = filepath.Join("data", *nodeID)
	}
	dbPath := filepath.Join(dir, "raftkv.db")

	store, err := storage.NewBoltStore(dbPath, storage.Options{NoSync: *noSync})
	if err != nil {
		logger.Error("failed to initialize boltdb store", "path", dbPath, "err", err)
		os.Exit(1)
	}
	defer func() {
		if err := store.Close(); err != nil {
			logger.Error("error closing boltdb", "err", err)
		}
	}()

	tr := transport.NewGRPCTransport(*nodeID, *raftAddr, remotePeers)
	applyCh := make(chan raft.ApplyMsg, 128)

	rf, err := raft.NewRaft(raft.Config{
		Self:               selfCfg,
		Peers:              remotePeers,
		ElectionTimeoutMin: *electionMin,
		ElectionTimeoutMax: *electionMax,
		HeartbeatInterval:  *heartbeat,
		SnapshotThreshold:  *snapshotThreshold,
		Logger:             logger,
	}, store, tr, applyCh)
	if err != nil {
		logger.Error("failed to create raft node", "err", err)
		os.Exit(1)
	}
	tr.SetHandler(rf)

	sm, err := kv.NewStateMachine(rf, store, applyCh, *snapshotThreshold, logger)
	if err != nil {
		logger.Error("failed to initialize kv state machine", "err", err)
		os.Exit(1)
	}

	srv := kv.NewServer(selfCfg, remotePeers, rf, sm, store, logger)

	if err := tr.Start(); err != nil {
		logger.Error("failed to start gRPC transport", "err", err)
		os.Exit(1)
	}
	sm.Start()
	rf.Start()

	if err := srv.Start(*httpAddr); err != nil {
		logger.Error("failed to start HTTP server", "err", err)
		rf.Stop()
		sm.Stop()
		tr.Stop()
		os.Exit(1)
	}

	logger.Info("raftkv node started",
		"http_listen", *httpAddr,
		"raft_listen", *raftAddr,
		"advertise_http", selfCfg.HTTPAddr,
		"advertise_raft", selfCfg.RaftAddr,
		"peers", len(remotePeers),
		"db_path", dbPath,
	)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	logger.Info("shutting down gracefully", "signal", sig.String())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_ = srv.Stop(ctx)
	rf.Stop()
	sm.Stop()
	tr.Stop()
	logger.Info("node stopped cleanly")
}

// parseClusterPeers parses comma-separated entries of the form "id=raftAddr|httpAddr".
// If selfID appears in spec, its raftAddr/httpAddr are used as advertised addresses.
func parseClusterPeers(selfID, defaultRaft, defaultHTTP, spec string) (raft.PeerConfig, []raft.PeerConfig, error) {
	selfCfg := raft.PeerConfig{
		ID:       selfID,
		RaftAddr: normalizeAdvertiseAddr(defaultRaft),
		HTTPAddr: normalizeAdvertiseAddr(defaultHTTP),
	}
	if strings.TrimSpace(spec) == "" {
		return selfCfg, nil, nil
	}

	var remotes []raft.PeerConfig
	for _, raw := range strings.Split(spec, ",") {
		part := strings.TrimSpace(raw)
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 {
			return selfCfg, nil, fmt.Errorf("expected id=raftAddr|httpAddr, got %q", part)
		}
		id := strings.TrimSpace(part[:eq])
		addrs := strings.Split(part[eq+1:], "|")
		if len(addrs) != 2 || strings.TrimSpace(addrs[0]) == "" || strings.TrimSpace(addrs[1]) == "" {
			return selfCfg, nil, fmt.Errorf("expected raftAddr|httpAddr for %q, got %q", id, part[eq+1:])
		}
		peer := raft.PeerConfig{
			ID:       id,
			RaftAddr: strings.TrimSpace(addrs[0]),
			HTTPAddr: strings.TrimSpace(addrs[1]),
		}
		if id == selfID {
			selfCfg = peer
		} else {
			remotes = append(remotes, peer)
		}
	}
	return selfCfg, remotes, nil
}

func normalizeAdvertiseAddr(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return "localhost" + addr
	}
	return addr
}

func newLogger(levelStr string) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envUint64(key string, def uint64) uint64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}

func envDuration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

func envBool(key string, def bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}
