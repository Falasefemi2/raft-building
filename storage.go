package main

import (
	"errors"
	"fmt"
	"slices"
)

var ErrStorage = errors.New("raft: storage failed")

type PersistentState struct {
	CurrentTerm int        `json:"CurrentTerm"`
	VotedFor    int        `json:"VotedFor"`
	Log         []LogEntry `json:"log"`
}

type Storage interface {
	Save(PersistentState) error
	Load() (PersistentState, error)
}

func (n *Node) persist() error {
	if n.storageErr != nil || n.storage == nil || !n.dirty {
		return n.storageErr
	}

	err := n.storage.Save(PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         slices.Clip(n.log),
	})
	if err != nil {
		n.storageErr = fmt.Errorf("%w: %w", ErrStorage, err)
		n.state = Follower
		n.notify()
		return n.storageErr
	}
	n.dirty = false
	return nil
}
