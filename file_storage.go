package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
)

type FileStorage struct {
	Path string
}

func (f FileStorage) Load() (PersistentState, error) {
	var state PersistentState
	data, err := os.ReadFile(f.Path)
	if err != nil {
		return state, err
	}
	if err := json.Unmarshal(data, &state); err != nil {
		return state, fmt.Errorf("decode %s: %w", f.Path, err)
	}
	return state, nil
}

func (f FileStorage) Save(state PersistentState) (err error) {
	dir := filepath.Dir(f.Path)
	tmp, err := os.CreateTemp(dir, filepath.Base(f.Path)+".tmp-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()

	if err := json.NewEncoder(tmp).Encode(state); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), f.Path); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	// Windows does not support syncing a directory handle.
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func NewNodeWithStorage(id int, s Storage) (*Node, error) {
	n, err := NewNode(id)
	if err != nil {
		return nil, err
	}
	n.storage = s

	state, err := s.Load()
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return n, nil
	case err != nil:
		return nil, fmt.Errorf("load state: %w", err)
	case len(state.Log) == 0:
		// Valid saves always include the sentinel.
		return nil, errors.New("load state: log is missing")
	}

	n.currentTerm, n.votedFor, n.log = state.CurrentTerm, state.VotedFor, state.Log
	return n, nil
}
