package main

import "errors"

var ErrBadRequest = errors.New("raft: malformed request")

type RequestVoteArgs struct {
	Term         int // candidate's election term
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int // term of the candidate's last entry
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

func (n *Node) requestVote(args RequestVoteArgs) (RequestVoteReply, error) {
	if args.CandidateID <= 0 || args.Term < 0 || args.LastLogIndex < 0 || args.LastLogTerm < 0 ||
		args.LastLogTerm > args.Term {
		return RequestVoteReply{}, ErrBadRequest
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.storageErr != nil {
		return RequestVoteReply{}, n.storageErr
	}
	reply := n.decideVote(args)
	if err := n.persist(); err != nil {
		return RequestVoteReply{}, err
	}
	return reply, nil
}

func (n *Node) decideVote(args RequestVoteArgs) RequestVoteReply {
	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm}
	}

	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	canVote := n.votedFor == noVote || n.votedFor == args.CandidateID
	if !canVote || !n.isUpToDate(args.LastLogIndex, args.LastLogTerm) {
		return RequestVoteReply{Term: n.currentTerm}
	}

	if n.votedFor != args.CandidateID {
		n.votedFor = args.CandidateID
		n.dirty = true
	}
	n.resetElectionTimer()

	return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
}

func (n *Node) isUpToDate(lastIndex, lastTerm int) bool {
	myLastTerm := n.lastLogTerm()
	myLastIndex := n.lastLogIndex()

	if lastTerm != myLastTerm {
		return lastTerm > myLastTerm
	}

	return lastIndex >= myLastIndex
}
