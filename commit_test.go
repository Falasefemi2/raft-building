package main

import (
	"context"
	"maps"
	"testing"
)

func TestAdvanceCommitIndex(t *testing.T) {
	// The leader is at term 3 with log terms [0 1 2 3 3].
	tests := []struct {
		name   string
		match  map[int]int
		commit int
		want   int
	}{
		{"no majority", map[int]int{2: 0, 3: 0}, 0, 0},
		{"majority of 3", map[int]int{2: 3, 3: 0}, 0, 3},
		{"highest majority wins", map[int]int{2: 4, 3: 3}, 0, 4},
		{"old term on majority", map[int]int{2: 2, 3: 2}, 0, 0},
		{"5 nodes, two copies", map[int]int{2: 4, 3: 0, 4: 0, 5: 0}, 0, 0},
		{"5 nodes, three copies", map[int]int{2: 4, 3: 3, 4: 0, 5: 0}, 0, 3},
		{"4 nodes, two copies", map[int]int{2: 4, 3: 0, 4: 0}, 0, 0},
		{"4 nodes, three copies", map[int]int{2: 4, 3: 3, 4: 0}, 0, 3},
		{"never moves back", map[int]int{2: 3, 3: 0}, 4, 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			n.currentTerm = 3
			n.state = Leader
			n.log = append(n.log, entries(1, 2, 3, 3)...)
			n.matchIndex = tt.match
			n.commitIndex, n.lastApplied = tt.commit, tt.commit

			n.advanceCommitIndex()

			if n.commitIndex != tt.want || n.lastApplied != tt.want {
				t.Errorf(
					"commit/applied = %d/%d, want %d/%d",
					n.commitIndex,
					n.lastApplied,
					tt.want,
					tt.want,
				)
			}
		})
	}
}

func TestApplyCommitted(t *testing.T) {
	tests := []struct {
		name     string
		commands []string
		commit   int
		want     map[string]string
	}{
		{"one entry", []string{"SET a 1"}, 1, map[string]string{"a": "1"}},
		{"in order", []string{"SET a 1", "SET a 2"}, 2, map[string]string{"a": "2"}},
		{"uncommitted ignored", []string{"SET a 1", "SET a 2"}, 1, map[string]string{"a": "1"}},
		{
			"malformed skipped",
			[]string{"SET a", "DEL a", "", "SET b 2"},
			4,
			map[string]string{"b": "2"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			for _, c := range tt.commands {
				n.log = append(n.log, LogEntry{Term: 1, Command: c})
			}
			n.commitIndex = tt.commit

			n.applyCommitted()

			if !maps.Equal(n.kv, tt.want) {
				t.Errorf("kv = %v, want %v", n.kv, tt.want)
			}
			if n.lastApplied != tt.commit {
				t.Errorf("lastApplied = %d, want %d", n.lastApplied, tt.commit)
			}

			n.kv["a"] = "sentinel"
			n.applyCommitted()
			if n.kv["a"] != "sentinel" {
				t.Error("entry applied twice")
			}
		})
	}
}

func TestCommitReachesAllNodes(t *testing.T) {
	leader := newTestNode(t)
	followers := memTransport{2: newTestNode(t), 3: newTestNode(t)}
	peers := []int{2, 3}

	leader.currentTerm = 1
	leader.becomeLeader(peers)
	leader.log = append(leader.log, LogEntry{Term: 1, Command: "SET name Femi"})

	// Round one replicates and commits; round two tells the followers.
	<-leader.replicate(context.Background(), peers, followers)
	<-leader.replicate(context.Background(), peers, followers)

	for _, n := range []*Node{leader, followers[2], followers[3]} {
		n.mu.Lock()
		if n.commitIndex != 1 || n.kv["name"] != "Femi" {
			t.Errorf("commitIndex = %d, name = %q", n.commitIndex, n.kv["name"])
		}
		n.mu.Unlock()
	}
}
