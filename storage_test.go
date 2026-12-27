package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestFileStorage(t *testing.T) {
	tests := []struct {
		name  string
		state PersistentState
	}{
		{"empty log", PersistentState{Log: []LogEntry{{}}}},
		{
			"entries",
			PersistentState{
				CurrentTerm: 3,
				VotedFor:    2,
				Log:         []LogEntry{{}, {Term: 1, Command: "SET a 1"}, {Term: 3}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := FileStorage{Path: filepath.Join(t.TempDir(), "node.json")}
			if _, err := s.Load(); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("Load of missing file: %v", err)
			}
			// Twice, to cover replacing an existing file.
			for range 2 {
				if err := s.Save(tt.state); err != nil {
					t.Fatal(err)
				}
			}
			got, err := s.Load()
			if err != nil {
				t.Fatal(err)
			}
			if got.CurrentTerm != tt.state.CurrentTerm || got.VotedFor != tt.state.VotedFor ||
				!slices.Equal(got.Log, tt.state.Log) {
				t.Errorf("got %+v, want %+v", got, tt.state)
			}
		})
	}
}

func TestNewNodeWithBadState(t *testing.T) {
	for name, content := range map[string]string{"invalid JSON": "{", "no log": "{}"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "node.json")
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := NewNodeWithStorage(1, FileStorage{Path: path}); err == nil {
				t.Fatal("want error: never start fresh over unreadable state")
			}
		})
	}
}

func TestRestartRemembersVote(t *testing.T) {
	s := FileStorage{Path: filepath.Join(t.TempDir(), "node.json")}
	vote := func(candidate int) bool {
		n, err := NewNodeWithStorage(1, s) // a fresh process each time
		if err != nil {
			t.Fatal(err)
		}
		reply, err := n.requestVote(RequestVoteArgs{Term: 1, CandidateID: candidate})
		if err != nil {
			t.Fatal(err)
		}
		return reply.VoteGranted
	}

	if !vote(2) {
		t.Fatal("first vote refused")
	}
	if vote(3) {
		t.Fatal("voted twice in one term after restart")
	}
}

type brokenStorage struct{}

func (brokenStorage) Save(PersistentState) error     { return errors.New("disk full") }
func (brokenStorage) Load() (PersistentState, error) { return PersistentState{}, fs.ErrNotExist }

func TestStorageFailureHaltsNode(t *testing.T) {
	tests := []struct {
		name string
		do   func(n *Node) error
	}{
		{"vote", func(n *Node) error {
			_, err := n.requestVote(RequestVoteArgs{Term: 1, CandidateID: 2})
			return err
		}},
		{"append", func(n *Node) error {
			_, err := n.appendEntries(AppendEntriesArgs{Term: 1, Entries: []LogEntry{{Term: 1}}})
			return err
		}},
		{"submit", func(n *Node) error {
			n.becomeLeader(nil)
			_, _, err := n.Submit("SET a 1")
			if n.lastLogIndex() != 0 || n.commitIndex != 0 {
				t.Errorf(
					"unsaved entry kept: last = %d, commit = %d",
					n.lastLogIndex(),
					n.commitIndex,
				)
			}
			return err
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, err := NewNodeWithStorage(1, brokenStorage{})
			if err != nil {
				t.Fatal(err)
			}
			if err := tt.do(n); !errors.Is(err, ErrStorage) {
				t.Fatalf("err = %v, want ErrStorage", err)
			}
			if _, err := n.requestVote(
				RequestVoteArgs{Term: 9, CandidateID: 2},
			); !errors.Is(
				err,
				ErrStorage,
			) {
				t.Errorf("halted node still answering: %v", err)
			}
		})
	}
}
