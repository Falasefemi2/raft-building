package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const rpcTimeout = time.Second

type NodeConfig struct {
	ID      int
	Addr    string
	Peers   map[int]string
	DataDir string
}

func RunNode(ctx context.Context, cfg NodeConfig) (err error) {
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return fmt.Errorf("data director: %w", err)
	}
	storage := FileStorage{
		Path: filepath.Join(cfg.DataDir, fmt.Sprintf("node-%d.json", cfg.ID)),
	}
	node, err := NewNodeWithStorage(cfg.ID, storage)
	if err != nil {
		return err
	}

	var peers []int
	for id := range cfg.Peers {
		if id != cfg.ID {
			peers = append(peers, id)
		}
	}
	slices.Sort(peers)

	server, err := StartRPCServer(cfg.Addr, node)
	if err != nil {
		return fmt.Errorf("start RPC server: %w", err)
	}
	defer func() {
		err = errors.Join(err, server.Close())
	}()
	log.Printf("raft: node %d listening on %s", cfg.ID, server.Addr())
	node.Run(ctx, peers, NewRPCTransport(cfg.Peers, rpcTimeout))
	log.Printf("raft: node %d shutting down", cfg.ID)
	return nil
}

func parsePeers(list string) (map[int]string, error) {
	peers := make(map[int]string)
	for item := range strings.SplitSeq(list, ",") {
		rawID, addr, found := strings.Cut(strings.TrimSpace(item), "=")
		id, err := strconv.Atoi(rawID)
		if !found || err != nil || id <= 0 || addr == "" {
			return nil, fmt.Errorf("invalid peer %q: want id=host:port", item)
		}
		if _, duplicate := peers[id]; duplicate {
			return nil, fmt.Errorf("duplicate peer ID %d", id)
		}
		peers[id] = addr
	}
	return peers, nil
}
