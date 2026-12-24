package main

type RequesteVoteArgs struct {
	CandidateID int
	Term        int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

func (n *Node) requestVote(args RequesteVoteArgs) RequestVoteReply {
	if args.Term < n.CurrentTerm {
		return RequestVoteReply{
			Term:        n.CurrentTerm,
			VoteGranted: false,
		}
	}

	if args.Term > n.CurrentTerm {
		n.CurrentTerm = args.Term
		n.State = Follower
		n.VotedFor = -1
	}

	if n.VotedFor != -1 && n.VotedFor != args.CandidateID {
		return RequestVoteReply{
			Term:        n.CurrentTerm,
			VoteGranted: false,
		}
	}

	return RequestVoteReply{
		Term:        n.CurrentTerm,
		VoteGranted: true,
	}
}
