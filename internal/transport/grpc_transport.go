package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/internal/raft"
	raftv1 "github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus/proto/raft/v1"
)

var errNetworkPartitioned = errors.New("network partitioned: peer unreachable")

// RPCHandler handles inbound Raft RPCs decoded from gRPC.
type RPCHandler interface {
	HandleRequestVote(args raft.RequestVoteArgs) raft.RequestVoteReply
	HandleAppendEntries(args raft.AppendEntriesArgs) raft.AppendEntriesReply
	HandleInstallSnapshot(args raft.InstallSnapshotArgs) raft.InstallSnapshotReply
}

// GRPCTransport implements raft.Transport over gRPC with pooled client connections
// and an embedded gRPC server for inbound Raft RPCs.
type GRPCTransport struct {
	raftv1.UnimplementedRaftServiceServer

	selfID     string
	listenAddr string
	peers      map[string]string // peerID -> raftAddr

	mu      sync.RWMutex
	handler RPCHandler
	conns   map[string]*grpc.ClientConn
	clients map[string]raftv1.RaftServiceClient
	blocked map[string]bool // test-only partition simulation

	server   *grpc.Server
	listener net.Listener
}

// NewGRPCTransport creates a gRPC transport bound to listenAddr with known peer addresses.
func NewGRPCTransport(selfID, listenAddr string, peers []raft.PeerConfig) *GRPCTransport {
	peerMap := make(map[string]string, len(peers))
	for _, p := range peers {
		peerMap[p.ID] = p.RaftAddr
	}
	return &GRPCTransport{
		selfID:     selfID,
		listenAddr: listenAddr,
		peers:      peerMap,
		conns:      make(map[string]*grpc.ClientConn, len(peers)),
		clients:    make(map[string]raftv1.RaftServiceClient, len(peers)),
		blocked:    make(map[string]bool),
	}
}

// SetHandler registers the Raft consensus engine that receives inbound RPCs.
func (t *GRPCTransport) SetHandler(h RPCHandler) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handler = h
}

// Start binds the TCP listener and starts serving Raft gRPC requests.
func (t *GRPCTransport) Start() error {
	lis, err := net.Listen("tcp", t.listenAddr)
	if err != nil {
		return fmt.Errorf("listen grpc %s: %w", t.listenAddr, err)
	}
	srv := grpc.NewServer()
	raftv1.RegisterRaftServiceServer(srv, t)

	t.mu.Lock()
	t.listener = lis
	t.server = srv
	t.mu.Unlock()

	go func() {
		_ = srv.Serve(lis)
	}()
	return nil
}

// Addr returns the bound gRPC address (useful when listenAddr uses port :0 in tests).
func (t *GRPCTransport) Addr() string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.listener != nil {
		return t.listener.Addr().String()
	}
	return t.listenAddr
}

// Stop shuts down the gRPC server and closes outbound client connections.
func (t *GRPCTransport) Stop() {
	t.mu.Lock()
	srv := t.server
	conns := t.conns
	t.server = nil
	t.conns = make(map[string]*grpc.ClientConn)
	t.clients = make(map[string]raftv1.RaftServiceClient)
	t.mu.Unlock()

	if srv != nil {
		srv.Stop()
	}
	for _, c := range conns {
		_ = c.Close()
	}
}

// SetBlocked toggles simulated network reachability for peerID (used in integration tests).
func (t *GRPCTransport) SetBlocked(peerID string, blocked bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if blocked {
		t.blocked[peerID] = true
	} else {
		delete(t.blocked, peerID)
	}
}

func (t *GRPCTransport) isBlocked(peerID string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.blocked[peerID]
}

func (t *GRPCTransport) getClient(peerID string) (raftv1.RaftServiceClient, error) {
	t.mu.RLock()
	if t.blocked[peerID] {
		t.mu.RUnlock()
		return nil, errNetworkPartitioned
	}
	client, ok := t.clients[peerID]
	addr := t.peers[peerID]
	t.mu.RUnlock()
	if ok {
		return client, nil
	}
	if addr == "" {
		return nil, fmt.Errorf("unknown peer %q", peerID)
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.blocked[peerID] {
		return nil, errNetworkPartitioned
	}
	if client, ok := t.clients[peerID]; ok {
		return client, nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("dial peer %s (%s): %w", peerID, addr, err)
	}
	client = raftv1.NewRaftServiceClient(conn)
	t.conns[peerID] = conn
	t.clients[peerID] = client
	return client, nil
}

// SendRequestVote sends a RequestVote RPC to peerID over gRPC.
func (t *GRPCTransport) SendRequestVote(ctx context.Context, peerID string, args raft.RequestVoteArgs) (raft.RequestVoteReply, error) {
	client, err := t.getClient(peerID)
	if err != nil {
		return raft.RequestVoteReply{}, err
	}
	resp, err := client.RequestVote(ctx, &raftv1.RequestVoteRequest{
		Term:         args.Term,
		CandidateId:  args.CandidateID,
		LastLogIndex: args.LastLogIndex,
		LastLogTerm:  args.LastLogTerm,
	})
	if err != nil {
		return raft.RequestVoteReply{}, err
	}
	return raft.RequestVoteReply{
		Term:        resp.GetTerm(),
		VoteGranted: resp.GetVoteGranted(),
	}, nil
}

// SendAppendEntries sends an AppendEntries RPC to peerID over gRPC.
func (t *GRPCTransport) SendAppendEntries(ctx context.Context, peerID string, args raft.AppendEntriesArgs) (raft.AppendEntriesReply, error) {
	client, err := t.getClient(peerID)
	if err != nil {
		return raft.AppendEntriesReply{}, err
	}
	pbEntries := make([]*raftv1.LogEntry, len(args.Entries))
	for i, e := range args.Entries {
		pbEntries[i] = &raftv1.LogEntry{
			Index: e.Index,
			Term:  e.Term,
			Type:  toProtoCommandType(e.Type),
			Data:  e.Data,
		}
	}
	resp, err := client.AppendEntries(ctx, &raftv1.AppendEntriesRequest{
		Term:         args.Term,
		LeaderId:     args.LeaderID,
		PrevLogIndex: args.PrevLogIndex,
		PrevLogTerm:  args.PrevLogTerm,
		Entries:      pbEntries,
		LeaderCommit: args.LeaderCommit,
	})
	if err != nil {
		return raft.AppendEntriesReply{}, err
	}
	return raft.AppendEntriesReply{
		Term:          resp.GetTerm(),
		Success:       resp.GetSuccess(),
		ConflictIndex: resp.GetConflictIndex(),
		ConflictTerm:  resp.GetConflictTerm(),
	}, nil
}

// SendInstallSnapshot sends an InstallSnapshot RPC to peerID over gRPC.
func (t *GRPCTransport) SendInstallSnapshot(ctx context.Context, peerID string, args raft.InstallSnapshotArgs) (raft.InstallSnapshotReply, error) {
	client, err := t.getClient(peerID)
	if err != nil {
		return raft.InstallSnapshotReply{}, err
	}
	resp, err := client.InstallSnapshot(ctx, &raftv1.InstallSnapshotRequest{
		Term:              args.Term,
		LeaderId:          args.LeaderID,
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
		Data:              args.Data,
	})
	if err != nil {
		return raft.InstallSnapshotReply{}, err
	}
	return raft.InstallSnapshotReply{Term: resp.GetTerm()}, nil
}

// RequestVote implements raftv1.RaftServiceServer.
func (t *GRPCTransport) RequestVote(_ context.Context, req *raftv1.RequestVoteRequest) (*raftv1.RequestVoteResponse, error) {
	if t.isBlocked(req.GetCandidateId()) {
		return nil, errNetworkPartitioned
	}
	t.mu.RLock()
	h := t.handler
	t.mu.RUnlock()
	if h == nil {
		return nil, errors.New("raft handler not registered")
	}
	reply := h.HandleRequestVote(raft.RequestVoteArgs{
		Term:         req.GetTerm(),
		CandidateID:  req.GetCandidateId(),
		LastLogIndex: req.GetLastLogIndex(),
		LastLogTerm:  req.GetLastLogTerm(),
	})
	return &raftv1.RequestVoteResponse{
		Term:        reply.Term,
		VoteGranted: reply.VoteGranted,
	}, nil
}

// AppendEntries implements raftv1.RaftServiceServer.
func (t *GRPCTransport) AppendEntries(_ context.Context, req *raftv1.AppendEntriesRequest) (*raftv1.AppendEntriesResponse, error) {
	if t.isBlocked(req.GetLeaderId()) {
		return nil, errNetworkPartitioned
	}
	t.mu.RLock()
	h := t.handler
	t.mu.RUnlock()
	if h == nil {
		return nil, errors.New("raft handler not registered")
	}
	entries := make([]raft.LogEntry, len(req.GetEntries()))
	for i, e := range req.GetEntries() {
		entries[i] = raft.LogEntry{
			Index: e.GetIndex(),
			Term:  e.GetTerm(),
			Type:  fromProtoCommandType(e.GetType()),
			Data:  append([]byte(nil), e.GetData()...),
		}
	}
	reply := h.HandleAppendEntries(raft.AppendEntriesArgs{
		Term:         req.GetTerm(),
		LeaderID:     req.GetLeaderId(),
		PrevLogIndex: req.GetPrevLogIndex(),
		PrevLogTerm:  req.GetPrevLogTerm(),
		Entries:      entries,
		LeaderCommit: req.GetLeaderCommit(),
	})
	return &raftv1.AppendEntriesResponse{
		Term:          reply.Term,
		Success:       reply.Success,
		ConflictIndex: reply.ConflictIndex,
		ConflictTerm:  reply.ConflictTerm,
	}, nil
}

// InstallSnapshot implements raftv1.RaftServiceServer.
func (t *GRPCTransport) InstallSnapshot(_ context.Context, req *raftv1.InstallSnapshotRequest) (*raftv1.InstallSnapshotResponse, error) {
	if t.isBlocked(req.GetLeaderId()) {
		return nil, errNetworkPartitioned
	}
	t.mu.RLock()
	h := t.handler
	t.mu.RUnlock()
	if h == nil {
		return nil, errors.New("raft handler not registered")
	}
	reply := h.HandleInstallSnapshot(raft.InstallSnapshotArgs{
		Term:              req.GetTerm(),
		LeaderID:          req.GetLeaderId(),
		LastIncludedIndex: req.GetLastIncludedIndex(),
		LastIncludedTerm:  req.GetLastIncludedTerm(),
		Data:              append([]byte(nil), req.GetData()...),
	})
	return &raftv1.InstallSnapshotResponse{Term: reply.Term}, nil
}

func toProtoCommandType(t raft.CommandType) raftv1.CommandType {
	switch t {
	case raft.CommandNoop:
		return raftv1.CommandType_COMMAND_TYPE_NOOP
	case raft.CommandSet:
		return raftv1.CommandType_COMMAND_TYPE_SET
	case raft.CommandDelete:
		return raftv1.CommandType_COMMAND_TYPE_DELETE
	default:
		return raftv1.CommandType_COMMAND_TYPE_UNSPECIFIED
	}
}

func fromProtoCommandType(t raftv1.CommandType) raft.CommandType {
	switch t {
	case raftv1.CommandType_COMMAND_TYPE_NOOP:
		return raft.CommandNoop
	case raftv1.CommandType_COMMAND_TYPE_SET:
		return raft.CommandSet
	case raftv1.CommandType_COMMAND_TYPE_DELETE:
		return raft.CommandDelete
	default:
		return 0
	}
}
