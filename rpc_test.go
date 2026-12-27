package main

import (
	"net/rpc"
	"testing"
)

func startTestServer(t *testing.T, n *Node) (*RPCServer, *rpc.Client) {
	t.Helper()
	server, err := StartRPCServer("localhost:0", n)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })

	client, err := rpc.Dial("tcp", server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return server, client
}

func TestRPCMethods(t *testing.T) {
	n := newTestNode(t)
	_, client := startTestServer(t, n)
	call := func(method string, args, reply any) {
		t.Helper()
		if err := client.Call("Raft."+method, args, reply); err != nil {
			t.Fatalf("%s: %v", method, err)
		}
	}

	var vote RequestVoteReply
	call("RequestVote", RequestVoteArgs{Term: 1, CandidateID: 2}, &vote)
	if !vote.VoteGranted || vote.Term != 1 {
		t.Errorf("vote = %+v", vote)
	}

	var appended AppendEntriesReply
	call(
		"AppendEntries",
		AppendEntriesArgs{
			Term:         1,
			LeaderID:     2,
			Entries:      []LogEntry{{Term: 1, Command: "SET a 1"}},
			LeaderCommit: 1,
		},
		&appended,
	)
	if !appended.Success {
		t.Errorf("append = %+v", appended)
	}

	var submitted SubmitReply
	if err := client.Call("Raft.Submit", SubmitArgs{Command: "SET b 2"}, &submitted); err == nil {
		t.Error("follower accepted a write")
	}

	n.mu.Lock()
	n.becomeLeader([]int{2, 3})
	n.mu.Unlock()
	call("Submit", SubmitArgs{Command: "SET b 2"}, &submitted)
	if submitted.Index != 2 || submitted.Term != 1 {
		t.Errorf("submit = %+v", submitted)
	}

	var status StatusReply
	call("Status", StatusArgs{}, &status)
	if status.State != Leader || status.CommitIndex != 1 || len(status.Log) != 3 {
		t.Errorf("status = %+v", status)
	}
}

func TestRPCServerClose(t *testing.T) {
	server, client := startTestServer(t, newTestNode(t))
	var status StatusReply
	if err := client.Call("Raft.Status", StatusArgs{}, &status); err != nil {
		t.Fatal(err)
	}

	// Close must return although the client still holds a connection open.
	for range 2 {
		if err := server.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Call("Raft.Status", StatusArgs{}, &status); err == nil {
		t.Error("call succeeded after Close")
	}
}
