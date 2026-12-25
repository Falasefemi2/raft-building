package main

import (
	"errors"
	"fmt"
	"sync"
)

// novotes means has not voted in this term
const noVote = 0

var ErrInvalidID = errors.New("node ID must be positive")

type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return fmt.Sprintf("NodeState(%d)", int(s))
	}
}

type LogEntry struct {
	Term    int
	Command string
}

type Node struct {
	mu          sync.Mutex
	id          int
	currentTerm int
	votedFor    int
	log         []LogEntry
	state       NodeState
	commitIndex int
	lastApplied int
	resetCh     chan struct{}
}

func NewNode(id int) (*Node, error) {
	if id <= 0 {
		return nil, fmt.Errorf("new node %d: %w", id, ErrInvalidID)
	}
	return &Node{
		id:       id,
		votedFor: noVote,
		log:      []LogEntry{{Term: 0}},
		state:    Follower,
	}, nil
}

func (n *Node) lastLogIndex() int {
	return len(n.log) - 1
}

func (n *Node) lastLogTerm() int {
	return n.log[n.lastLogIndex()].Term
}
