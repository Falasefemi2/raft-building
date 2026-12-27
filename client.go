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

	if n.storageErr != nil {
		return 0, 0, n.storageErr
	}
	if n.state != Leader {
		return 0, 0, ErrNotLeader
	}
	index, err = n.appendAsLeader(command)
	if err != nil {
		return 0, 0, err
	}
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
		changed := n.changed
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
			return ctx.Err()
		}
	}
}

func (n *Node) appendAsLeader(command string) (index int, err error) {
	n.log = append(n.log, LogEntry{Term: n.currentTerm, Command: command})
	n.dirty = true
	if err := n.persist(); err != nil {
		n.log = n.log[:len(n.log)-1]
		return 0, err
	}

	index = n.lastLogIndex()
	n.advanceCommitIndex()

	select {
	case n.replicateCh <- struct{}{}:
	default:
	}
	return index, nil
}

func (n *Node) notify() {
	close(n.changed)
	n.changed = make(chan struct{})
}
