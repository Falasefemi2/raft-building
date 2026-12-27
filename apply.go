package main

import (
	"fmt"
	"log"
	"strings"
)

func (n *Node) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		n.lastApplied++

		command := n.log[n.lastApplied].Command
		if command == "" {
			continue // no-op entry
		}

		key, value, err := parseSet(command)
		if err != nil {
			log.Printf("raft: node %d: skipping index %d: %v", n.id, n.lastApplied, err)
			continue
		}
		n.kv[key] = value
	}
}

func parseSet(command string) (key, value string, err error) {
	fields := strings.Fields(command)
	if len(fields) != 3 || fields[0] != "SET" {
		return "", "", fmt.Errorf("malformed command %q", command)
	}
	return fields[1], fields[2], nil
}
