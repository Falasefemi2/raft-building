package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSubmit(t *testing.T) {
	tests := []struct {
		name      string
		state     NodeState
		command   string
		wantErr   bool
		wantIndex int
	}{
		{"leader appends", Leader, "SET a 1", false, 1},
		{"follower rejects", Follower, "SET a 1", true, 0},
		{"malformed rejected", Leader, "SET a", true, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			if tt.state == Leader {
				n.becomeLeader([]int{2, 3})
			}

			index, _, err := n.Submit(tt.command)

			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if index != tt.wantIndex || n.lastLogIndex() != tt.wantIndex {
				t.Errorf("index/last = %d/%d, want %d", index, n.lastLogIndex(), tt.wantIndex)
			}
			if n.commitIndex != 0 {
				t.Errorf("commitIndex = %d, want 0", n.commitIndex)
			}
		})
	}
}

func TestSubmitAndWait(t *testing.T) {
	tests := []struct {
		name    string
		event   func(n *Node, cancel context.CancelFunc) // runs with n.mu held
		wantErr error
	}{
		{
			name: "committed",
			event: func(n *Node, _ context.CancelFunc) {
				n.matchIndex[2] = 1
				n.advanceCommitIndex()
			},
		},
		{
			name:    "leadership lost",
			event:   func(n *Node, _ context.CancelFunc) { n.becomeFollower(n.currentTerm + 1) },
			wantErr: ErrLeadershipLost,
		},
		{
			name:    "context cancelled",
			event:   func(_ *Node, cancel context.CancelFunc) { cancel() },
			wantErr: context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			n.becomeLeader([]int{2, 3})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			result := make(chan error, 1)
			go func() { result <- n.SubmitAndWait(ctx, "SET a 1") }()

			for appended := false; !appended; time.Sleep(time.Millisecond) {
				n.mu.Lock()
				if appended = n.lastLogIndex() == 1; appended {
					tt.event(n, cancel)
				}
				n.mu.Unlock()
			}

			if err := <-result; !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestNewLeaderCommitsInheritedEntries(t *testing.T) {
	leader := newTestNode(t)
	leader.log = append(leader.log, LogEntry{Term: 1, Command: "SET a 1"})
	leader.currentTerm = 2
	followers := memTransport{2: newTestNode(t), 3: newTestNode(t)}

	leader.winElection([]int{2, 3})
	<-leader.replicate(context.Background(), []int{2, 3}, followers)

	leader.mu.Lock()
	defer leader.mu.Unlock()
	if leader.commitIndex != 2 || leader.kv["a"] != "1" {
		t.Fatalf("commitIndex = %d, a = %q", leader.commitIndex, leader.kv["a"])
	}
}
