package main

import (
	"sync"
	"sync/atomic"
	"testing"
)

func newTestNode(t *testing.T) *Node {
	t.Helper()
	n, err := NewNode(1)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	return n
}

func TestRequestVote(t *testing.T) {
	// Every case starts at term 5 as Leader, with last entry (index 3, term 3).
	tests := []struct {
		name         string
		votedFor     int
		args         RequestVoteArgs
		wantGranted  bool
		wantTerm     int
		wantVotedFor int
		wantState    NodeState
	}{
		{
			name:         "stale term",
			votedFor:     noVote,
			args:         RequestVoteArgs{Term: 4, CandidateID: 2, LastLogIndex: 9, LastLogTerm: 4},
			wantTerm:     5,
			wantVotedFor: noVote,
			wantState:    Leader,
		},
		{
			name:         "same term, no previous vote",
			votedFor:     noVote,
			args:         RequestVoteArgs{Term: 5, CandidateID: 2, LastLogIndex: 3, LastLogTerm: 3},
			wantGranted:  true,
			wantTerm:     5,
			wantVotedFor: 2,
			wantState:    Leader,
		},
		{
			name:         "already voted for another",
			votedFor:     3,
			args:         RequestVoteArgs{Term: 5, CandidateID: 2, LastLogIndex: 3, LastLogTerm: 3},
			wantTerm:     5,
			wantVotedFor: 3,
			wantState:    Leader,
		},
		{
			name:         "repeat request from same candidate",
			votedFor:     2,
			args:         RequestVoteArgs{Term: 5, CandidateID: 2, LastLogIndex: 3, LastLogTerm: 3},
			wantGranted:  true,
			wantTerm:     5,
			wantVotedFor: 2,
			wantState:    Leader,
		},
		{
			name:         "newer term clears old vote",
			votedFor:     3,
			args:         RequestVoteArgs{Term: 6, CandidateID: 2, LastLogIndex: 3, LastLogTerm: 3},
			wantGranted:  true,
			wantTerm:     6,
			wantVotedFor: 2,
			wantState:    Follower,
		},
		{
			name:         "newer term, stale log",
			votedFor:     3,
			args:         RequestVoteArgs{Term: 6, CandidateID: 2, LastLogIndex: 2, LastLogTerm: 3},
			wantTerm:     6,
			wantVotedFor: noVote,
			wantState:    Follower,
		},
		{
			name:         "older last log term, longer log",
			votedFor:     noVote,
			args:         RequestVoteArgs{Term: 5, CandidateID: 2, LastLogIndex: 9, LastLogTerm: 2},
			wantTerm:     5,
			wantVotedFor: noVote,
			wantState:    Leader,
		},
		{
			name:         "newer last log term, shorter log",
			votedFor:     noVote,
			args:         RequestVoteArgs{Term: 5, CandidateID: 2, LastLogIndex: 1, LastLogTerm: 4},
			wantGranted:  true,
			wantTerm:     5,
			wantVotedFor: 2,
			wantState:    Leader,
		},
		{
			name:         "same last log term, longer log",
			votedFor:     noVote,
			args:         RequestVoteArgs{Term: 5, CandidateID: 2, LastLogIndex: 4, LastLogTerm: 3},
			wantGranted:  true,
			wantTerm:     5,
			wantVotedFor: 2,
			wantState:    Leader,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			n.currentTerm = 5
			n.state = Leader // makes a step-down observable
			n.votedFor = tt.votedFor
			n.log = append(n.log, LogEntry{Term: 1}, LogEntry{Term: 2}, LogEntry{Term: 3})

			reply, err := n.requestVote(tt.args)
			if err != nil {
				t.Fatal(err)
			}

			if reply.VoteGranted != tt.wantGranted {
				t.Errorf("VoteGranted = %v, want %v", reply.VoteGranted, tt.wantGranted)
			}
			if reply.Term != tt.wantTerm {
				t.Errorf("reply.Term = %d, want %d", reply.Term, tt.wantTerm)
			}
			if n.currentTerm != tt.wantTerm {
				t.Errorf("currentTerm = %d, want %d", n.currentTerm, tt.wantTerm)
			}
			if n.votedFor != tt.wantVotedFor {
				t.Errorf("votedFor = %d, want %d", n.votedFor, tt.wantVotedFor)
			}
			if n.state != tt.wantState {
				t.Errorf("state = %s, want %s", n.state, tt.wantState)
			}
		})
	}
}

func TestRequestVoteConcurrentCandidates(t *testing.T) {
	n := newTestNode(t)

	var granted atomic.Int32
	var wg sync.WaitGroup
	for id := 2; id <= 50; id++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if reply, _ := n.requestVote(
				RequestVoteArgs{Term: 1, CandidateID: id},
			); reply.VoteGranted {
				granted.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := granted.Load(); got != 1 {
		t.Fatalf("votes granted in one term = %d, want 1", got)
	}
}
