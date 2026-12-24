package main

import "fmt"

type NodeState int

const (
	Follower NodeState = iota
	Candidate
	Leader
)

type Node struct {
	ID            int
	State         NodeState
	CurrentTerm   int
	VotedFor      int
	VotesReceived int
}

func NewNode(id int) *Node {
	return &Node{
		ID:            id,
		State:         Follower,
		CurrentTerm:   0,
		VotedFor:      -1,
		VotesReceived: 0,
	}
}

func (n *Node) String() string {
	return fmt.Sprintf(
		"ID: %d | State: %d | CurrentTerm: %d | VotedFor: %d | VotesReceived: %d",
		n.ID,
		n.State,
		n.CurrentTerm,
		n.VotedFor,
		n.VotesReceived,
	)
}

func (n NodeState) String() string {
	switch n {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	}
	return "Unknown"
}
