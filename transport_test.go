package main

import (
	"context"
	"errors"
	"net"
	"net/rpc"
	"sync"
	"testing"
	"time"
)

func TestRPCTransport(t *testing.T) {
	healthy, _ := startTestServer(t, newTestNode(t))

	broken, err := NewNodeWithStorage(1, brokenStorage{})
	if err != nil {
		t.Fatal(err)
	}
	halted, _ := startTestServer(t, broken)

	// Accepted by the OS, never answered.
	silent, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = silent.Close() })

	closed, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = closed.Close()

	transport := NewRPCTransport(map[int]string{
		2: healthy.Addr(),
		3: halted.Addr(),
		4: silent.Addr().String(),
		5: closed.Addr().String(),
	}, 200*time.Millisecond)

	isServerError := func(err error) bool {
		var serverErr rpc.ServerError
		return errors.As(err, &serverErr)
	}

	tests := []struct {
		name  string
		peer  int
		check func(error) bool
	}{
		{"success", 2, func(err error) bool { return err == nil }},
		{"method error", 3, isServerError},
		{"timeout", 4, func(err error) bool { return err != nil && !isServerError(err) }},
		{"unavailable", 5, func(err error) bool { return err != nil && !isServerError(err) }},
		{"unknown peer", 9, func(err error) bool { return errors.Is(err, ErrUnknownPeer) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := time.Now()
			_, voteErr := transport.RequestVote(
				context.Background(),
				tt.peer,
				RequestVoteArgs{Term: 1, CandidateID: 2},
			)
			_, appendErr := transport.AppendEntries(
				context.Background(),
				tt.peer,
				AppendEntriesArgs{Term: 1, LeaderID: 2},
			)

			if !tt.check(voteErr) || !tt.check(appendErr) {
				t.Errorf("errors = %v, %v", voteErr, appendErr)
			}
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Errorf("timeout not enforced: %v", elapsed)
			}
		})
	}
}

func TestTCPCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("uses real election timeouts")
	}

	nodes := memTransport{}
	addrs := map[int]string{}
	for id := 1; id <= 3; id++ {
		n, err := NewNode(id)
		if err != nil {
			t.Fatal(err)
		}
		server, _ := startTestServer(t, n)
		nodes[id], addrs[id] = n, server.Addr()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()

	for id, n := range nodes {
		var peers []int
		for peer := range nodes {
			if peer != id {
				peers = append(peers, peer)
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			n.Run(ctx, peers, NewRPCTransport(addrs, time.Second))
		}()
	}

	// Retry: leadership can move between finding the leader and writing.
	for {
		if id, _, count := leaderOf(nodes); count == 1 {
			writeCtx, done := context.WithTimeout(ctx, 2*time.Second)
			err := nodes[id].SubmitAndWait(writeCtx, "SET name Femi")
			done()
			if err == nil {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("no write committed")
		case <-time.After(50 * time.Millisecond):
		}
	}
}
