package main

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

// requestVote handles a RequestVote RPC on the receiver.
func (n *Node) requestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// A stale candidate gets our term back so it can step down.
	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm}
	}

	// A newer term always wins, even if we end up refusing the vote.
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
	}

	canVote := n.votedFor == noVote || n.votedFor == args.CandidateID
	if !canVote || !n.isUpToDate(args.LastLogIndex, args.LastLogTerm) {
		return RequestVoteReply{Term: n.currentTerm}
	}

	// TODO(persistence): term and vote must be durable before we reply.
	n.votedFor = args.CandidateID
	n.resetElectionTimer()

	return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
}

func (n *Node) isUpToDate(lastIndex, lastTerm int) bool {
	if lastTerm != n.lastLogTerm() {
		return lastTerm > n.lastLogTerm()
	}
	return lastIndex >= n.lastLogIndex()
}
