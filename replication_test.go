package main

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func entries(terms ...int) []LogEntry {
	var log []LogEntry
	for _, term := range terms {
		log = append(log, LogEntry{Term: term})
	}
	return log
}

// newTestLeader is leader at term 4 with log terms [0 1 2 2 4] and one peer, 2.
func newTestLeader(t *testing.T) *Node {
	t.Helper()
	n := newTestNode(t)
	n.currentTerm = 4
	n.log = append(n.log, entries(1, 2, 2)...)
	n.becomeLeader([]int{2})
	n.log = append(n.log, entries(4)...)
	return n
}

func TestReplicateConverges(t *testing.T) {
	tests := []struct {
		name     string
		follower []LogEntry
	}{
		{"already caught up", entries(1, 2, 2)},
		{"empty follower", nil},
		{"missing entries", entries(1)},
		{"conflicting suffix", entries(1, 3, 3, 3, 3)},
		{"diverged from first entry", entries(3, 3)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			leader := newTestLeader(t)
			follower := newTestNode(t)
			follower.log = append(follower.log, tt.follower...)

			<-leader.replicate(context.Background(), []int{2}, memTransport{2: follower})

			follower.mu.Lock()
			defer follower.mu.Unlock()
			leader.mu.Lock()
			defer leader.mu.Unlock()

			if !slices.Equal(follower.log, leader.log) {
				t.Errorf("follower log = %v, want %v", follower.log, leader.log)
			}
			if got := leader.matchIndex[2]; got != 4 {
				t.Errorf("matchIndex = %d, want 4", got)
			}
			if got := leader.nextIndex[2]; got != 5 {
				t.Errorf("nextIndex = %d, want 5", got)
			}
		})
	}
}

// appendFunc fakes only AppendEntries.
type appendFunc func(AppendEntriesArgs) (AppendEntriesReply, error)

func (f appendFunc) AppendEntries(
	_ context.Context,
	_ int,
	args AppendEntriesArgs,
) (AppendEntriesReply, error) {
	return f(args)
}

func (appendFunc) RequestVote(context.Context, int, RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, errors.New("unused")
}

func TestReplicateNoProgress(t *testing.T) {
	tests := []struct {
		name      string
		reply     func(leader *Node) (AppendEntriesReply, error)
		wantState NodeState
	}{
		{
			name: "transport error",
			reply: func(*Node) (AppendEntriesReply, error) {
				return AppendEntriesReply{}, errors.New("unreachable")
			},
			wantState: Leader,
		},
		{
			name: "higher term",
			reply: func(*Node) (AppendEntriesReply, error) {
				return AppendEntriesReply{Term: 9}, nil
			},
			wantState: Follower,
		},
		{
			name: "leadership lost in flight",
			reply: func(leader *Node) (AppendEntriesReply, error) {
				leader.mu.Lock()
				defer leader.mu.Unlock()
				leader.becomeFollower(5)
				return AppendEntriesReply{Term: 4, Success: true}, nil
			},
			wantState: Follower,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			leader := newTestLeader(t)
			transport := appendFunc(func(AppendEntriesArgs) (AppendEntriesReply, error) {
				return tt.reply(leader)
			})

			<-leader.replicate(context.Background(), []int{2}, transport)

			leader.mu.Lock()
			defer leader.mu.Unlock()
			if leader.state != tt.wantState {
				t.Errorf("state = %s, want %s", leader.state, tt.wantState)
			}
			if leader.nextIndex[2] != 4 || leader.matchIndex[2] != 0 {
				t.Errorf("next/match = %d/%d, want 4/0", leader.nextIndex[2], leader.matchIndex[2])
			}
		})
	}
}
