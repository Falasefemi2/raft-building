package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/rpc"
	"time"
)

var ErrUnknownPeer = errors.New("raft: unknown peer")

type RPCTransport struct {
	peers   map[int]string
	timeout time.Duration
}

var _ Transport = (*RPCTransport)(nil)

func NewRPCTransport(peers map[int]string, timeout time.Duration) *RPCTransport {
	return &RPCTransport{peers: maps.Clone(peers), timeout: timeout}
}

func (t *RPCTransport) RequestVote(
	ctx context.Context,
	peer int,
	args RequestVoteArgs,
) (RequestVoteReply, error) {
	var reply RequestVoteReply
	if err := t.call(ctx, peer, "Raft.RequestVote", args, &reply); err != nil {
		return RequestVoteReply{}, err
	}
	return reply, nil
}

func (t *RPCTransport) AppendEntries(
	ctx context.Context,
	peer int,
	args AppendEntriesArgs,
) (AppendEntriesReply, error) {
	var reply AppendEntriesReply
	if err := t.call(ctx, peer, "Raft.AppendEntries", args, &reply); err != nil {
		return AppendEntriesReply{}, err
	}
	return reply, nil
}

func (t *RPCTransport) call(ctx context.Context, peer int, method string, args, reply any) error {
	addr, ok := t.peers[peer]
	if !ok {
		return fmt.Errorf("%w: %d", ErrUnknownPeer, peer)
	}

	ctx, cancel := context.WithTimeout(ctx, t.timeout)
	defer cancel()

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("dial peer %d: %w", peer, err)
	}
	// Sending the request can block too, so put the deadline on the socket.
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		_ = conn.Close()
		return err
	}

	client := rpc.NewClient(conn)
	defer client.Close() // also closes conn

	// Buffered, so an abandoned call never blocks the client's reader.
	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		if call.Error != nil {
			return fmt.Errorf("%s to peer %d: %w", method, peer, call.Error)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%s to peer %d: %w", method, peer, ctx.Err())
	}
}
