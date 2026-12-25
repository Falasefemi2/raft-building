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

type Transport interface {
	RequestVote(ctx context.Context, peer int, args RequestVoteArgs) (RequestVoteReply, error)
}

func randomElectionTimeout() time.Duration {
	return minElectionTimeout + rand.N(maxElectionTimeout-minElectionTimeout+1)
}

func (n *Node) Run(ctx context.Context, peers []int, t Transport) {
	var wg sync.WaitGroup
	defer wg.Wait()

	timer := time.NewTimer(randomElectionTimeout())
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-n.resetCh:
		case <-timer.C:
			n.mu.Lock()
			isLeader := n.state == Leader
			n.mu.Unlock()

			if !isLeader {
				done := n.startElection(ctx, peers, t)
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-done
				}()
			}
		}
		timer.Reset(randomElectionTimeout())
	}
}

func (n *Node) startElection(ctx context.Context, peers []int, t Transport) <-chan struct{} {
	majority := (len(peers)+1)/2 + 1
	votes := 1

	n.mu.Lock()
	n.currentTerm++
	n.state = Candidate
	n.votedFor = n.id
	args := RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
	if votes >= majority { // single-node cluster
		n.state = Leader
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
				n.state = Leader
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

func (n *Node) becomeFollower(term int) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = noVote
	}
	n.state = Follower
}

func (n *Node) resetElectionTimer() {
	select {
	case n.resetCh <- struct{}{}:
	default: // a reset is already pending
	}
}
