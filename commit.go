package main

func (n *Node) advanceCommitIndex() {
	totalNodes := len(n.matchIndex) + 1 // matchIndex has one key per peer
	majority := totalNodes/2 + 1

	for index := n.lastLogIndex(); index > n.commitIndex; index-- {
		if n.log[index].Term != n.currentTerm {
			return
		}

		replicas := 1 // the leader itself
		for _, match := range n.matchIndex {
			if match >= index {
				replicas++
			}
		}
		if replicas >= majority {
			n.commitIndex = index
			n.applyCommitted()
			n.notify()
			return
		}
	}
}
