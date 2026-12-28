package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"
)

const (
	heartbeatInterval = 300 * time.Millisecond
	maxBatchEntries   = 64
)

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry // empty for a heartbeat
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int
}

func (n *Node) appendEntries(args AppendEntriesArgs) (AppendEntriesReply, error) {
	if args.PrevLogIndex < 0 {
		return AppendEntriesReply{}, ErrBadRequest
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.storageErr != nil {
		return AppendEntriesReply{}, n.storageErr
	}
	reply := n.acceptEntries(args)
	if err := n.persist(); err != nil {
		return AppendEntriesReply{}, err
	}
	return reply, nil
}

func (n *Node) acceptEntries(args AppendEntriesArgs) AppendEntriesReply {
	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm}
	}

	n.becomeFollower(args.Term)
	n.resetElectionTimer()

	if args.PrevLogIndex > n.lastLogIndex() {
		return AppendEntriesReply{Term: n.currentTerm, ConflictIndex: n.lastLogIndex() + 1}
	}
	if term := n.log[args.PrevLogIndex].Term; term != args.PrevLogTerm {
		first := args.PrevLogIndex
		for first > 1 && n.log[first-1].Term == term {
			first--
		}
		return AppendEntriesReply{Term: n.currentTerm, ConflictIndex: first}
	}

	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		if index <= n.lastLogIndex() {
			if n.log[index].Term == entry.Term {
				continue
			}
			if index <= n.commitIndex {
				panic(fmt.Sprintf("raft: conflict at committed index %d", index))
			}
			n.log = n.log[:index]
		}
		n.log = append(n.log, args.Entries[i:]...)
		n.dirty = true
		break
	}

	lastNew := args.PrevLogIndex + len(args.Entries)
	n.commitIndex = max(n.commitIndex, min(args.LeaderCommit, lastNew))
	n.applyCommitted()

	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

func (n *Node) replicate(ctx context.Context, peers []int, t Transport) <-chan struct{} {
	ctx, cancel := context.WithTimeout(ctx, heartbeatInterval)

	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n.replicateTo(ctx, peer, t)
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

func (n *Node) replicateTo(ctx context.Context, peer int, t Transport) {
	for ctx.Err() == nil {
		args, ok := n.appendArgsFor(peer)
		if !ok {
			return
		}

		reply, err := t.AppendEntries(ctx, peer, args)
		if err != nil {
			return // says nothing about the peer's log: retry next tick
		}

		if !n.handleAppendReply(peer, args, reply) {
			return
		}
	}
}

func (n *Node) appendArgsFor(peer int) (args AppendEntriesArgs, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return args, false
	}

	next := n.nextIndex[peer]
	return AppendEntriesArgs{
		Term:         n.currentTerm,
		LeaderID:     n.id,
		PrevLogIndex: next - 1,
		PrevLogTerm:  n.log[next-1].Term,
		// Copy: the request is read after we release the lock.
		Entries:      slices.Clone(n.log[next:min(len(n.log), next+maxBatchEntries)]),
		LeaderCommit: n.commitIndex,
	}, true
}

func (n *Node) handleAppendReply(
	peer int,
	args AppendEntriesArgs,
	reply AppendEntriesReply,
) (retry bool) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		_ = n.persist() // a failure is recorded in storageErr
		return false
	}
	if n.state != Leader || n.currentTerm != args.Term {
		return false
	}

	if reply.Success {
		n.matchIndex[peer] = max(n.matchIndex[peer], args.PrevLogIndex+len(args.Entries))
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		n.advanceCommitIndex()
		return n.nextIndex[peer] <= n.lastLogIndex()
	}

	next := max(n.matchIndex[peer]+1, min(reply.ConflictIndex, args.PrevLogIndex))
	n.nextIndex[peer] = next
	return next <= args.PrevLogIndex
}

func (n *Node) notePeer(ctx context.Context, peer int, err error) {
	if errors.Is(ctx.Err(), context.Canceled) {
		return // we are shutting down
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	switch down := err != nil; {
	case down && !n.unreachable[peer]:
		log.Printf("raft: node %d: peer %d unreachable: %v", n.id, peer, err)
		n.unreachable[peer] = true
	case !down && n.unreachable[peer]:
		log.Printf("raft: node %d: peer %d reachable again", n.id, peer)
		delete(n.unreachable, peer)
	}
}
