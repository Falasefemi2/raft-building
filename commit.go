package main

func (n *Node) advanceCommitIndex() {
	majority := (len(n.matchIndex)+1)/2 + 1

	for index := n.lastLogIndex(); index > n.commitIndex; index-- {
		if n.log[index].Term != n.currentTerm {
			return
		}

		replicas := 1
		for _, match := range n.matchIndex {
			if match >= index {
				replicas++
			}
		}
		if replicas >= majority {
			n.commitIndex = index
			n.applyCommitted()
			return
		}
	}
}
