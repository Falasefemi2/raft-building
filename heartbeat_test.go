package main

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

func (f fakeTransport) AppendEntries(
	context.Context,
	int,
	AppendEntriesArgs,
) (AppendEntriesReply, error) {
	return AppendEntriesReply{}, errors.New("not implemented")
}

func TestAppendEntries(t *testing.T) {
	// Every case starts as a Candidate at term 3 with log terms [0 1 2 2].
	tests := []struct {
		name        string
		args        AppendEntriesArgs
		wantSuccess bool
		wantState   NodeState
		wantTerms   []int
		wantCommit  int
	}{
		{
			name:      "stale term",
			args:      AppendEntriesArgs{Term: 2},
			wantState: Candidate,
			wantTerms: []int{0, 1, 2, 2},
		},
		{
			name:      "previous index beyond log",
			args:      AppendEntriesArgs{Term: 3, PrevLogIndex: 4, PrevLogTerm: 2},
			wantState: Follower,
			wantTerms: []int{0, 1, 2, 2},
		},
		{
			name:      "previous term mismatch",
			args:      AppendEntriesArgs{Term: 3, PrevLogIndex: 3, PrevLogTerm: 3},
			wantState: Follower,
			wantTerms: []int{0, 1, 2, 2},
		},
		{
			name:        "heartbeat at newer term",
			args:        AppendEntriesArgs{Term: 4, PrevLogIndex: 3, PrevLogTerm: 2},
			wantSuccess: true,
			wantState:   Follower,
			wantTerms:   []int{0, 1, 2, 2},
		},
		{
			name: "append",
			args: AppendEntriesArgs{
				Term:         3,
				PrevLogIndex: 3,
				PrevLogTerm:  2,
				Entries:      []LogEntry{{Term: 3}},
			},
			wantSuccess: true,
			wantState:   Follower,
			wantTerms:   []int{0, 1, 2, 2, 3},
		},
		{
			name: "replace conflicting suffix",
			args: AppendEntriesArgs{
				Term:         3,
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				Entries:      []LogEntry{{Term: 3}},
			},
			wantSuccess: true,
			wantState:   Follower,
			wantTerms:   []int{0, 1, 3},
		},
		{
			name: "delayed shorter request keeps suffix",
			args: AppendEntriesArgs{
				Term:         3,
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				Entries:      []LogEntry{{Term: 2}},
			},
			wantSuccess: true,
			wantState:   Follower,
			wantTerms:   []int{0, 1, 2, 2},
		},
		{
			name: "commit capped at last verified entry",
			args: AppendEntriesArgs{
				Term:         3,
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				LeaderCommit: 3,
			},
			wantSuccess: true,
			wantState:   Follower,
			wantTerms:   []int{0, 1, 2, 2},
			wantCommit:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			n.currentTerm = 3
			n.state = Candidate
			n.log = append(n.log, LogEntry{Term: 1}, LogEntry{Term: 2}, LogEntry{Term: 2})

			reply, err := n.appendEntries(tt.args)
			if err != nil {
				t.Fatal(err)
			}

			var terms []int
			for _, e := range n.log {
				terms = append(terms, e.Term)
			}
			if reply.Success != tt.wantSuccess {
				t.Errorf("Success = %v, want %v", reply.Success, tt.wantSuccess)
			}
			if n.state != tt.wantState {
				t.Errorf("state = %s, want %s", n.state, tt.wantState)
			}
			if !slices.Equal(terms, tt.wantTerms) {
				t.Errorf("log terms = %v, want %v", terms, tt.wantTerms)
			}
			if n.commitIndex != tt.wantCommit {
				t.Errorf("commitIndex = %d, want %d", n.commitIndex, tt.wantCommit)
			}
		})
	}
}

// memTransport calls the target node's handlers directly.
type memTransport map[int]*Node

func (m memTransport) RequestVote(
	_ context.Context,
	peer int,
	args RequestVoteArgs,
) (RequestVoteReply, error) {
	return m[peer].requestVote(args)
}

func (m memTransport) AppendEntries(
	_ context.Context,
	peer int,
	args AppendEntriesArgs,
) (AppendEntriesReply, error) {
	return m[peer].appendEntries(args)
}

func leaderOf(nodes memTransport) (id, term, count int) {
	for _, n := range nodes {
		n.mu.Lock()
		if n.state == Leader {
			id, term, count = n.id, n.currentTerm, count+1
		}
		n.mu.Unlock()
	}
	return id, term, count
}

func TestClusterKeepsStableLeader(t *testing.T) {
	if testing.Short() {
		t.Skip("uses real election timeouts")
	}

	nodes := memTransport{}
	for id := 1; id <= 3; id++ {
		n, err := NewNode(id)
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
	}

	ctx, cancel := context.WithCancel(context.Background())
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
			n.Run(ctx, peers, nodes)
		}()
	}

	deadline := time.Now().Add(15 * time.Second)
	id, term, count := leaderOf(nodes)
	for count != 1 {
		if time.Now().After(deadline) {
			t.Fatal("no leader elected")
		}
		time.Sleep(50 * time.Millisecond)
		id, term, count = leaderOf(nodes)
	}

	// Longer than any election timeout: heartbeats must prevent a new election.
	time.Sleep(maxElectionTimeout + time.Second)

	gotID, gotTerm, gotCount := leaderOf(nodes)
	if gotID != id || gotTerm != term || gotCount != 1 {
		t.Fatalf(
			"leader changed: %d/term %d -> %d/term %d (%d leaders)",
			id,
			term,
			gotID,
			gotTerm,
			gotCount,
		)
	}

	writeCtx, writeCancel := context.WithTimeout(ctx, 2*time.Second)
	defer writeCancel()
	if err := nodes[id].SubmitAndWait(writeCtx, "SET name Femi"); err != nil {
		t.Fatalf("SubmitAndWait: %v", err)
	}
}
