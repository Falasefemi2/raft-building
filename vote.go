package main

type RequestVoteArgs struct {
	Term         int // canoddate's election term
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int // term of the candidate's last entry
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

func (n *Node) requestVote(args RequestVoteArgs) RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// a stale candidate gets our term back so it can step down
	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm}
	}

	// a newer term always win, even if we end up refusing the vote
	if args.Term > n.currentTerm {
		n.currentTerm = args.Term
		n.state = Follower
		n.votedFor = noVote
	}

	canVote := n.votedFor == noVote || n.votedFor == args.CandidateID
	if !canVote || !n.isUpToDate(args.LastLogIndex, args.LastLogTerm) {
		return RequestVoteReply{Term: n.currentTerm}
	}

	// TODO(persistenc): term and vote must be durable before we reply
	n.votedFor = args.CandidateID

	return RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
}

// this is to report wheather a log ending at (lastIndex,lastTerm) is at least up to date as ours
func (n *Node) isUpToDate(lastIndex, lastTerm int) bool {
	if lastTerm != n.lastLogTerm() {
		return lastTerm > n.lastLogTerm()
	}
	return lastIndex >= n.lastLogIndex()
}
