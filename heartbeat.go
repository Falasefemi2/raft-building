package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const heartbeatInterval = 300 * time.Millisecond

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func (n *Node) appendEntries(args AppendEntriesArgs) AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return AppendEntriesReply{Term: n.currentTerm}
	}

	n.becomeFollower(args.Term)
	n.resetElectionTimer()

	if args.PrevLogIndex > n.lastLogIndex() || n.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		return AppendEntriesReply{Term: n.currentTerm}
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
		break
	}

	lastNew := args.PrevLogIndex + len(args.Entries)
	n.commitIndex = max(n.commitIndex, min(args.LeaderCommit, lastNew))

	return AppendEntriesReply{Term: n.currentTerm, Success: true}
}

func (n *Node) sendHeartbeats(ctx context.Context, peers []int, t Transport) <-chan struct{} {
	done := make(chan struct{})

	n.mu.Lock()
	isLeader := n.state == Leader
	args := AppendEntriesArgs{Term: n.currentTerm, LeaderID: n.id}
	n.mu.Unlock()

	if !isLeader {
		close(done)
		return done
	}

	ctx, cancel := context.WithTimeout(ctx, heartbeatInterval)

	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func() {
			defer wg.Done()

			reply, err := t.AppendEntries(ctx, peer, args)
			if err != nil {
				return // unreachable: try again on the next tick
			}

			n.mu.Lock()
			defer n.mu.Unlock()
			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term)
			}
		}()
	}

	go func() {
		wg.Wait()
		cancel()
		close(done)
	}()
	return done
}
