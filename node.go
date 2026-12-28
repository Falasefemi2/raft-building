package main

import (
	"errors"
	"fmt"
	"sync"
)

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
	storage     Storage
	dirty       bool
	storageErr  error
	mu          sync.Mutex
	id          int
	currentTerm int
	votedFor    int
	log         []LogEntry // log[0] is a sentinel; real entries start at 1.
	state       NodeState
	commitIndex int
	lastApplied int
	kv          map[string]string
	changed     chan struct{}
	unreachable map[int]bool
	replicateCh chan struct{}
	nextIndex   map[int]int // next entry to send to each peer
	matchIndex  map[int]int // highest entry known to be on each peer
	resetCh     chan struct{}
}

func NewNode(id int) (*Node, error) {
	if id <= 0 {
		return nil, fmt.Errorf("new node %d: %w", id, ErrInvalidID)
	}

	return &Node{
		unreachable: map[int]bool{},
		changed:     make(chan struct{}),
		replicateCh: make(chan struct{}, 1),
		id:          id,
		votedFor:    noVote,
		log:         []LogEntry{{Term: 0}},
		state:       Follower,
		kv:          make(map[string]string),
		resetCh:     make(chan struct{}, 1),
	}, nil
}

func (n *Node) lastLogIndex() int {
	return len(n.log) - 1
}

func (n *Node) lastLogTerm() int {
	return n.log[n.lastLogIndex()].Term
}
