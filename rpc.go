package main

import (
	"errors"
	"log"
	"net"
	"net/rpc"
	"slices"
	"sync"
	"time"
)

type rpcService struct {
	node *Node
}

func (s *rpcService) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) (err error) {
	*reply, err = s.node.requestVote(args)
	return err
}

func (s *rpcService) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) (err error) {
	*reply, err = s.node.appendEntries(args)
	return err
}

type SubmitArgs struct {
	Command string
}

type SubmitReply struct {
	Index int
	Term  int
}

func (s *rpcService) Submit(args SubmitArgs, reply *SubmitReply) (err error) {
	reply.Index, reply.Term, err = s.node.Submit(args.Command)
	return err
}

type StatusArgs struct{}

type StatusReply struct {
	ID           int
	State        NodeState
	Term         int
	CommitIndex  int
	LastApplied  int
	Log          []LogEntry
	StorageError string
}

func (s *rpcService) Status(_ StatusArgs, reply *StatusReply) error {
	n := s.node
	n.mu.Lock()
	defer n.mu.Unlock()

	*reply = StatusReply{
		ID:          n.id,
		State:       n.state,
		Term:        n.currentTerm,
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		Log:         slices.Clone(n.log),
	}
	if n.storageErr != nil {
		reply.StorageError = n.storageErr.Error()
	}
	return nil
}

type RPCServer struct {
	listener net.Listener
	server   *rpc.Server
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closed   bool
}

func StartRPCServer(addr string, n *Node) (*RPCServer, error) {
	server := rpc.NewServer()
	if err := server.RegisterName("Raft", &rpcService{node: n}); err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	s := &RPCServer{listener: listener, server: server, conns: make(map[net.Conn]struct{})}
	s.wg.Add(1)
	go s.accept()
	return s, nil
}

func (s *RPCServer) Addr() string {
	return s.listener.Addr().String()
}

func (s *RPCServer) accept() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			log.Printf("raft: accept: %v", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}

		if !s.track(conn) {
			_ = conn.Close()
			return
		}

		go func() {
			defer s.wg.Done()
			s.server.ServeConn(conn)
			s.mu.Lock()
			delete(s.conns, conn)
			s.mu.Unlock()
		}()
	}
}

func (s *RPCServer) track(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.conns[conn] = struct{}{}
	s.wg.Add(1)
	return true
}

func (s *RPCServer) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	err := s.listener.Close()
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.mu.Unlock()

	s.wg.Wait()
	return err
}
