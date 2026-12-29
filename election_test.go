package main

import (
	"context"
	"errors"
	"testing"
)

type fakeTransport func(peer int, args RequestVoteArgs) (RequestVoteReply, error)

func (f fakeTransport) RequestVote(
	_ context.Context,
	peer int,
	args RequestVoteArgs,
) (RequestVoteReply, error) {
	return f(peer, args)
}

func TestStartElection(t *testing.T) {
	grant := RequestVoteReply{Term: 1, VoteGranted: true}
	deny := RequestVoteReply{Term: 1}
	down := RequestVoteReply{} // zero value means unreachable

	tests := []struct {
		name      string
		replies   map[int]RequestVoteReply
		wantState NodeState
		wantTerm  int
	}{
		{"all grant", map[int]RequestVoteReply{2: grant, 3: grant}, Leader, 1},
		{"one unreachable", map[int]RequestVoteReply{2: grant, 3: down}, Leader, 1},
		{"all unreachable", map[int]RequestVoteReply{2: down, 3: down}, Candidate, 1},
		{"higher term", map[int]RequestVoteReply{2: {Term: 7}, 3: down}, Follower, 7},
		{
			"5 nodes, one grant",
			map[int]RequestVoteReply{2: grant, 3: deny, 4: deny, 5: down},
			Candidate,
			1,
		},
		{
			"4 nodes, one grant",
			map[int]RequestVoteReply{2: grant, 3: deny, 4: down},
			Candidate,
			1,
		},
		{
			"4 nodes, two grants",
			map[int]RequestVoteReply{2: grant, 3: grant, 4: down},
			Leader,
			1,
		},
		{"single node", nil, Leader, 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			var peers []int
			for id := range tt.replies {
				peers = append(peers, id)
			}
			transport := fakeTransport(func(peer int, _ RequestVoteArgs) (RequestVoteReply, error) {
				if r := tt.replies[peer]; r != down {
					return r, nil
				}
				return RequestVoteReply{}, errors.New("unreachable")
			})

			<-n.startElection(context.Background(), peers, transport)

			n.mu.Lock()
			defer n.mu.Unlock()
			if n.state != tt.wantState {
				t.Errorf("state = %s, want %s", n.state, tt.wantState)
			}
			if n.currentTerm != tt.wantTerm {
				t.Errorf("term = %d, want %d", n.currentTerm, tt.wantTerm)
			}
		})
	}
}

func TestStartElectionIgnoresStaleReply(t *testing.T) {
	n := newTestNode(t)
	transport := fakeTransport(func(int, RequestVoteArgs) (RequestVoteReply, error) {
		// The node moves to a new term while the request is in flight.
		n.mu.Lock()
		n.becomeFollower(5)
		n.mu.Unlock()
		return RequestVoteReply{Term: 1, VoteGranted: true}, nil
	})

	<-n.startElection(context.Background(), []int{2}, transport)

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Follower || n.currentTerm != 5 {
		t.Fatalf("state = %s term = %d, want Follower term 5", n.state, n.currentTerm)
	}
}

func TestRunStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	newTestNode(t).Run(ctx, nil, nil) // must return
}
