package main

import (
	"context"
	"errors"
	"testing"
)

func TestStoppedNodeGivesUpLeadership(t *testing.T) {
	n := newTestNode(t)
	n.becomeLeader([]int{2, 3})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	n.Run(ctx, []int{2, 3}, memTransport{})

	if _, _, err := n.Submit("SET a 1"); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("stopped node accepted a write: err = %v", err)
	}
}

func TestMalformedRequestsRejected(t *testing.T) {
	tests := []struct {
		name string
		do   func(n *Node) error
	}{
		{"negative previous index", func(n *Node) error {
			_, err := n.appendEntries(AppendEntriesArgs{Term: 1, PrevLogIndex: -1})
			return err
		}},
		{"candidate without ID", func(n *Node) error {
			_, err := n.requestVote(RequestVoteArgs{Term: 1})
			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			if err := tt.do(n); !errors.Is(err, ErrBadRequest) {
				t.Fatalf("err = %v, want ErrBadRequest", err)
			}
			if n.currentTerm != 0 {
				t.Errorf("term changed to %d", n.currentTerm)
			}
		})
	}
}

func TestReplicationIsBatched(t *testing.T) {
	leader, follower := newTestNode(t), newTestNode(t)
	leader.currentTerm = 1
	for range 3*maxBatchEntries + 1 {
		leader.log = append(leader.log, LogEntry{Term: 1})
	}
	leader.becomeLeader([]int{2})
	leader.nextIndex[2] = 1

	requests, largest := 0, 0
	transport := appendFunc(func(args AppendEntriesArgs) (AppendEntriesReply, error) {
		requests++
		largest = max(largest, len(args.Entries))
		return follower.appendEntries(args)
	})

	<-leader.replicate(context.Background(), []int{2}, transport)

	if largest != maxBatchEntries || requests != 4 {
		t.Errorf("requests = %d, largest = %d", requests, largest)
	}
	if follower.lastLogIndex() != leader.lastLogIndex() {
		t.Errorf("follower at %d, leader at %d", follower.lastLogIndex(), leader.lastLogIndex())
	}
}
