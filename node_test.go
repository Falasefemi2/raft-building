package main

import (
	"errors"
	"testing"
)

func TestNewNode(t *testing.T) {
	tests := []struct {
		name    string
		id      int
		wantErr error
	}{
		{name: "smallest valid ID", id: 1},
		{name: "large ID", id: 12344},
		{name: "zero ID", id: 0, wantErr: ErrInvalidID},
		{name: "negative ID", id: -1, wantErr: ErrInvalidID},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := NewNode(tt.id)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				if n != nil {
					t.Fatal("want nil node on error")
				}
				return
			}

			if n.id != tt.id {
				t.Errorf("id = %d, want %d", n.id, tt.id)
			}
			if n.state != Follower {
				t.Errorf("state = %s, want %s", n.state, Follower)
			}
			if n.currentTerm != 0 {
				t.Errorf("currentTerm = %d, want 0", n.currentTerm)
			}
			if n.votedFor != noVote {
				t.Errorf("votedFor = %d, want %d", n.votedFor, noVote)
			}
			if len(n.log) != 1 {
				t.Errorf("len(log) = %d, want 1 (sentinel)", len(n.log))
			}
			if n.commitIndex != 0 {
				t.Errorf("commitIndex = %d, want 0", n.commitIndex)
			}
			if n.lastApplied != 0 {
				t.Errorf("lastApplied = %d, want 0", n.lastApplied)
			}
		})
	}
}

func TestLastLog(t *testing.T) {
	tests := []struct {
		name      string
		entries   []LogEntry
		wantIndex int
		wantTerm  int
	}{
		{name: "empty log", wantIndex: 0, wantTerm: 0},
		{
			name:      "one entry",
			entries:   []LogEntry{{Term: 1, Command: "SET a 1"}},
			wantIndex: 1,
			wantTerm:  1,
		},
		{
			name:      "entries across terms",
			entries:   []LogEntry{{Term: 1}, {Term: 1}, {Term: 3}},
			wantIndex: 3,
			wantTerm:  3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := NewNode(1)
			if err != nil {
				t.Fatalf("NewNode: %v", err)
			}
			n.log = append(n.log, tt.entries...)

			if got := n.lastLogIndex(); got != tt.wantIndex {
				t.Errorf("lastLogIndex() = %d, want %d", got, tt.wantIndex)
			}
			if got := n.lastLogTerm(); got != tt.wantTerm {
				t.Errorf("lastLogTerm() = %d, want %d", got, tt.wantTerm)
			}
		})
	}
}

func TestNodeStateString(t *testing.T) {
	tests := []struct {
		state NodeState
		want  string
	}{
		{Follower, "Follower"},
		{Candidate, "Candidate"},
		{Leader, "Leader"},
		{NodeState(99), "NodeState(99)"},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if got := tt.state.String(); got != tt.want {
				t.Errorf("String() = %q, want %q", got, tt.want)
			}
		})
	}
}
