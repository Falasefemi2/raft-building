package main

import (
	"context"
	"errors"
	"fmt"
	"net/rpc"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

var errDown = errors.New("node is down")

type testCluster struct {
	t     *testing.T
	dir   string
	nodes memTransport // running nodes only; changed only between rounds
}

func newTestCluster(t *testing.T) *testCluster {
	c := &testCluster{t: t, dir: t.TempDir(), nodes: memTransport{}}
	c.start(1, 2, 3)
	return c
}

func (c *testCluster) start(ids ...int) {
	c.t.Helper()
	for _, id := range ids {
		path := filepath.Join(c.dir, fmt.Sprintf("node-%d.json", id))
		n, err := NewNodeWithStorage(id, FileStorage{Path: path})
		if err != nil {
			c.t.Fatal(err)
		}
		c.nodes[id] = n
	}
}

func (c *testCluster) stop(ids ...int) {
	for _, id := range ids {
		delete(c.nodes, id)
	}
}

func (c *testCluster) RequestVote(
	ctx context.Context,
	peer int,
	args RequestVoteArgs,
) (RequestVoteReply, error) {
	if c.nodes[peer] == nil {
		return RequestVoteReply{}, errDown
	}
	return c.nodes.RequestVote(ctx, peer, args)
}

func (c *testCluster) AppendEntries(
	ctx context.Context,
	peer int,
	args AppendEntriesArgs,
) (AppendEntriesReply, error) {
	if c.nodes[peer] == nil {
		return AppendEntriesReply{}, errDown
	}
	return c.nodes.AppendEntries(ctx, peer, args)
}

func peersOf(id int) []int {
	return slices.DeleteFunc([]int{1, 2, 3}, func(p int) bool { return p == id })
}

func (c *testCluster) elect(id int) *Node {
	c.t.Helper()
	n := c.nodes[id]
	<-n.startElection(context.Background(), peersOf(id), c)
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Leader {
		c.t.Fatalf("node %d did not win: %s in term %d", id, n.state, n.currentTerm)
	}
	return n
}

func (c *testCluster) replicate(leader *Node) {
	for range 2 {
		<-leader.replicate(context.Background(), peersOf(leader.id), c)
	}
}

func snapshot(n *Node) (log []LogEntry, commit int, x string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.log), n.commitIndex, n.kv["x"]
}

func TestUncommittedConflictingEntryIsReplaced(t *testing.T) {
	c := newTestCluster(t)
	c.replicate(c.elect(1))

	// Node 1 is cut off and accepts a write it can never commit.
	c.stop(2, 3)
	old := c.nodes[1]
	index, _, err := old.Submit("SET x old")
	if err != nil {
		t.Fatal(err)
	}
	c.replicate(old)
	if _, commit, x := snapshot(old); commit >= index || x != "" {
		t.Fatalf("minority committed: commit = %d, x = %q", commit, x)
	}

	// The other two come back without it and move on.
	c.stop(1)
	c.start(2, 3)
	leader := c.elect(2)
	if _, _, err := leader.Submit("SET x new"); err != nil {
		t.Fatal(err)
	}
	c.replicate(leader)

	c.start(1)
	if log, _, _ := snapshot(c.nodes[1]); len(log) <= index || log[index].Command != "SET x old" {
		t.Fatalf("restart lost the uncommitted entry: %v", log)
	}
	c.replicate(leader)

	want, wantCommit, _ := snapshot(leader)
	for id, n := range c.nodes {
		log, commit, x := snapshot(n)
		if !slices.Equal(log, want) || commit != wantCommit || x != "new" {
			t.Errorf("node %d: log = %v, commit = %d, x = %q", id, log, commit, x)
		}
	}
}

func TestConcurrentSubmissions(t *testing.T) {
	const writes = 100

	tests := []struct {
		name string
		// submitter returns a function that writes to the leader.
		submitter func(t *testing.T, leader *Node) func(command string) (int, error)
	}{
		{"direct", func(_ *testing.T, leader *Node) func(string) (int, error) {
			return func(command string) (int, error) {
				index, _, err := leader.Submit(command)
				return index, err
			}
		}},
		{
			"over RPC, one connection each",
			func(t *testing.T, leader *Node) func(string) (int, error) {
				server, _ := startTestServer(t, leader)
				return func(command string) (int, error) {
					client, err := rpc.Dial("tcp", server.Addr())
					if err != nil {
						return 0, err
					}
					defer client.Close()
					var reply SubmitReply
					err = client.Call("Raft.Submit", SubmitArgs{Command: command}, &reply)
					return reply.Index, err
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newTestCluster(t)
			leader := c.elect(1)
			submit := tt.submitter(t, leader)

			// Replicate while writes arrive, so the two paths interleave.
			ctx, cancel := context.WithCancel(context.Background())
			replicated := make(chan struct{})
			go func() {
				defer close(replicated)
				for ctx.Err() == nil {
					<-leader.replicate(ctx, peersOf(1), c)
					time.Sleep(time.Millisecond)
				}
			}()

			var (
				wg      sync.WaitGroup
				mu      sync.Mutex
				indexes = make(map[int]string) // index to command
			)
			for i := range writes {
				wg.Add(1)
				go func() {
					defer wg.Done()
					command := fmt.Sprintf("SET key%d %d", i, i)
					index, err := submit(command)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					defer mu.Unlock()
					if other, taken := indexes[index]; taken {
						t.Errorf("index %d given to %q and %q", index, other, command)
					}
					indexes[index] = command
				}()
			}
			wg.Wait()
			cancel()
			<-replicated
			c.replicate(leader)

			want, commit, _ := snapshot(leader)
			last := writes + 1 // the no-op, then the writes
			if len(want) != last+1 || commit != last {
				t.Fatalf("entries = %d, commit = %d, want %d", len(want)-1, commit, last)
			}
			for index, command := range indexes {
				if want[index].Command != command {
					t.Errorf("index %d holds %q, want %q", index, want[index].Command, command)
				}
			}
			for id, n := range c.nodes {
				if log, got, _ := snapshot(n); !slices.Equal(log, want) || got != commit {
					t.Errorf("node %d differs: %d entries, commit %d", id, len(log)-1, got)
				}
			}
		})
	}
}
