package main

import (
	"context"
	"log"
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
	AppendEntries(ctx context.Context, peer int, args AppendEntriesArgs) (AppendEntriesReply, error)
}

func randomElectionTimeout() time.Duration {
	return minElectionTimeout + rand.N(maxElectionTimeout-minElectionTimeout+1)
}

func (n *Node) Run(ctx context.Context, peers []int, t Transport) {
	defer func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		n.becomeFollower(n.currentTerm)
	}()

	var wg sync.WaitGroup
	defer wg.Wait()

	timer := time.NewTimer(randomElectionTimeout())
	defer timer.Stop()

	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()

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
		case <-n.replicateCh:
			track(n.replicate(ctx, peers, t))
			continue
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

func (n *Node) startElection(ctx context.Context, peers []int, t Transport) <-chan struct{} {
	totalNodes := len(peers) + 1
	majority := totalNodes/2 + 1
	votes := 1 // our own; guarded by n.mu

	n.mu.Lock()
	if n.storageErr != nil {
		n.mu.Unlock()
		done := make(chan struct{})
		close(done)
		return done
	}
	n.currentTerm++
	n.state = Candidate
	n.votedFor = n.id
	n.dirty = true
	if err := n.persist(); err != nil {
		n.mu.Unlock()
		done := make(chan struct{})
		close(done)
		return done
	}
	args := RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}
	if votes >= majority { // single-node cluster
		n.winElection(peers)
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
				_ = n.persist() // a failure is recorded in storageErr
				return
			}
			if n.state != Candidate || n.currentTerm != args.Term {
				return
			}
			if !reply.VoteGranted {
				return
			}
			votes++
			if votes >= majority {
				n.winElection(peers)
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

func (n *Node) winElection(peers []int) {
	n.becomeLeader(peers)
	_, _ = n.appendAsLeader("") // a failure halts the node
}

func (n *Node) becomeLeader(peers []int) {
	n.state = Leader
	n.nextIndex = make(map[int]int, len(peers))
	n.matchIndex = make(map[int]int, len(peers))
	for _, peer := range peers {
		n.nextIndex[peer] = n.lastLogIndex() + 1
		n.matchIndex[peer] = 0
	}
}

func (n *Node) becomeFollower(term int) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = noVote
		n.dirty = true
	}
	if n.state == Leader {
		log.Printf("raft: node %d: stepping down in term %d", n.id, n.currentTerm)
	}
	if n.state != Follower {
		n.state = Follower
		n.notify()
	}
}

func (n *Node) resetElectionTimer() {
	select {
	case n.resetCh <- struct{}{}:
	default: // a reset is already pending
	}
}
