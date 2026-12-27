package main

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

const (
	minElectionTimeout = 1500 * time.Millisecond
	maxElectionTimeout = 3000 * time.Millisecond
)

// Transport delivers RPCs to peers.
type Transport interface {
	RequestVote(ctx context.Context, peer int, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(ctx context.Context, peer int, args AppendEntriesArgs) (AppendEntriesReply, error)
}

func randomElectionTimeout() time.Duration {
	return minElectionTimeout + rand.N(maxElectionTimeout-minElectionTimeout+1)
}

// Run drives the node until ctx is cancelled: it starts an election when the
// timer expires and sends heartbeats while leader.
// peers holds the other node IDs, excluding our own.
func (n *Node) Run(ctx context.Context, peers []int, t Transport) {
	var wg sync.WaitGroup
	defer wg.Wait()

	timer := time.NewTimer(randomElectionTimeout())
	defer timer.Stop()

	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()

	// track makes Run wait for in-flight RPCs before returning.
	track := func(done <-chan struct{}) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-done
		}()
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-heartbeat.C:
			track(n.replicate(ctx, peers, t))
			continue // a heartbeat tick must not reset the election timer
		case <-n.resetCh:
		case <-timer.C:
			n.mu.Lock()
			isLeader := n.state == Leader
			n.mu.Unlock()

			if !isLeader {
				track(n.startElection(ctx, peers, t))
			}
		}
		timer.Reset(randomElectionTimeout())
	}
}

// startElection runs one election without blocking. The returned channel is
// closed once every peer has replied or failed.
func (n *Node) startElection(ctx context.Context, peers []int, t Transport) <-chan struct{} {
	majority := (len(peers)+1)/2 + 1
	votes := 1 // our own; guarded by n.mu

	n.mu.Lock()
	n.currentTerm++
	n.state = Candidate
	n.votedFor = n.id
	// TODO(persistence): save term and vote before sending requests.
	args := RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
	if votes >= majority { // single-node cluster
		n.becomeLeader(peers)
	}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, minElectionTimeout)

	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()

			reply, err := t.RequestVote(ctx, peer, args)
			if err != nil {
				return // unreachable peer: no vote
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
				return
			}
			// Drop replies from an election that is over.
			if n.state != Candidate || n.currentTerm != args.Term {
				return
			}
			if !reply.VoteGranted {
				return
			}
			votes++
			if votes >= majority {
				n.becomeLeader(peers)
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		cancel()
		close(done)
	}()
	return done
}

// becomeLeader optimistically assumes every peer is up to date; rejections walk
// nextIndex back. Caller must hold n.mu.
func (n *Node) becomeLeader(peers []int) {
	n.state = Leader
	n.nextIndex = make(map[int]int, len(peers))
	n.matchIndex = make(map[int]int, len(peers))
	for _, peer := range peers {
		n.nextIndex[peer] = n.lastLogIndex() + 1
		n.matchIndex[peer] = 0
	}
}

// becomeFollower steps down, adopting term if it is newer. The vote is only
// cleared on a new term. Caller must hold n.mu.
func (n *Node) becomeFollower(term int) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = noVote
	}
	n.state = Follower
}

// resetElectionTimer never blocks, so it is safe to call while holding n.mu.
func (n *Node) resetElectionTimer() {
	select {
	case n.resetCh <- struct{}{}:
	default: // a reset is already pending
	}
}
