package main

import (
	"context"
	"errors"
)

var (
	ErrNotLeader      = errors.New("raft: not the leader")
	ErrLeadershipLost = errors.New("raft: leadership lost before commit")
)

func (n *Node) Submit(command string) (index, term int, err error) {
	if _, _, err := parseSet(command); err != nil {
		return 0, 0, err
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.state != Leader {
		return 0, 0, ErrNotLeader
	}
	index = n.appendAsLeader(command)
	return index, n.currentTerm, nil
}

func (n *Node) SubmitAndWait(ctx context.Context, command string) error {
	index, term, err := n.Submit(command)
	if err != nil {
		return err
	}

	for {
		n.mu.Lock()
		committed := n.commitIndex >= index && n.log[index].Term == term
		lost := n.state != Leader || n.currentTerm != term
		changed := n.changed // taken under the same lock, so no wakeup is missed
		n.mu.Unlock()

		switch {
		case committed:
			return nil
		case lost:
			return ErrLeadershipLost
		}

		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err() // outcome unknown here too
		}
	}
}

func (n *Node) appendAsLeader(command string) (index int) {
	n.log = append(n.log, LogEntry{Term: n.currentTerm, Command: command})
	// TODO(persistence): save the log first, and undo the append if that fails.

	index = n.lastLogIndex()
	n.advanceCommitIndex() // a single-node cluster commits immediately

	select {
	case n.replicateCh <- struct{}{}:
	default: // a round is already pending
	}
	return index
}

// notify wakes everything waiting on a state change. Caller must hold n.mu.
func (n *Node) notify() {
	close(n.changed)
	n.changed = make(chan struct{})
}
