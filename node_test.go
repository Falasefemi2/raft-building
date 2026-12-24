package main

import "testing"

func TestNewNode(t *testing.T) {
	tests := []struct {
		name string
		id   int
	}{
		{"positive ID", 1},
		{"negative ID", -1},
		{"large ID", 12344},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := NewNode(tt.id)

			if got.ID != tt.id {
				t.Errorf("ID = %d, want %d", got.ID, tt.id)
			}

			if got.State != Follower {
				t.Errorf("State = %s, want %s", got.State, Follower)
			}

			if got.CurrentTerm != 0 {
				t.Errorf("CurrentTerm = %d, want 0", got.CurrentTerm)
			}

			if got.VotedFor != -1 {
				t.Errorf("VotedFor = %d, want -1", got.VotedFor)
			}

			if got.VotesReceived != 0 {
				t.Errorf("VotesReceived = %d, wamt 0", got.VotesReceived)
			}
		})
	}
}

func TestNodeStateString(t *testing.T) {
	tests := []struct {
		name  string
		state NodeState
		want  string
	}{
		{"follower", Follower, "Follower"},
		{"canidate", Candidate, "Candidate"},
		{"leader", Leader, "Leader"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.state.String()
			if got != tt.want {
				t.Errorf("String() = %q, want %q", got, tt.want)
			}
		})
	}
}
