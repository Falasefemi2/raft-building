package main

import "testing"

func TestRequestVote(t *testing.T) {
	tests := []struct {
		name            string
		currentTerm     int
		votedFor        int
		candidateID     int
		requestTerm     int
		wantVoteGranted bool
		wantCurrentTerm int
		wantVotedFor    int
	}{
		{
			name:            "rejected outdated term",
			currentTerm:     5,
			votedFor:        -1,
			candidateID:     3,
			requestTerm:     4,
			wantVoteGranted: false,
			wantCurrentTerm: 5,
			wantVotedFor:    -1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			node := NewNode(2)
			node.CurrentTerm = tt.currentTerm
			node.VotedFor = tt.votedFor

			reply := node.requestVote(RequesteVoteArgs{
				CandidateID: tt.candidateID,
				Term:        tt.requestTerm,
			})

			if reply.VoteGranted != tt.wantVoteGranted {
				t.Errorf("VoteGranted = %v, want %v", reply.VoteGranted, tt.wantVoteGranted)
			}

			if reply.Term != tt.wantCurrentTerm {
				t.Errorf("VoteGranted = %d, want %d", reply.Term, tt.wantCurrentTerm)
			}

			if node.CurrentTerm != tt.wantCurrentTerm {
				t.Errorf("CurrentTerm = %d, want %d", node.CurrentTerm, tt.wantCurrentTerm)
			}

			if node.VotedFor != tt.wantVotedFor {
				t.Errorf("VotedFor = %d, want %d", node.VotedFor, tt.wantVotedFor)
			}
		})
	}
}
