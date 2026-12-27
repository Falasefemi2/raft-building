package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

const defaultPeers = "1=localhost:8001,2=localhost:8002,3=localhost:8003"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err := run(ctx, os.Args[1:], os.Stdout)
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("raft", flag.ContinueOnError)
	var (
		id   = flags.Int("id", 0, "node ID (node mode)")
		addr = flags.String(
			"addr",
			"",
			"listen address (node mode; default: this ID's entry in -peers)",
		)
		peers   = flags.String("peers", defaultPeers, "cluster members as id=host:port (node mode)")
		dataDir = flags.String("data", "data", "state directory (node mode)")
		client  = flags.Bool("client", false, "run as a client")
		target  = flags.String("target", "", "node address (client mode)")
		status  = flags.Bool("status", false, "print node status (client mode)")
		command = flags.String(
			"command",
			"",
			`command to submit, e.g. "SET name Femi" (client mode)`,
		)
	)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected arguments %q (quote the -command value)", flags.Args())
	}

	set := map[string]bool{}
	flags.Visit(func(f *flag.Flag) { set[f.Name] = true })

	if *client {
		for _, name := range []string{"id", "addr", "peers", "data"} {
			if set[name] {
				return fmt.Errorf("-%s cannot be used with -client", name)
			}
		}
		if *target == "" {
			return errors.New("-client needs -target")
		}
		if *status == set["command"] {
			return errors.New("-client needs exactly one of -status or -command")
		}
		if *status {
			return printStatus(ctx, out, *target)
		}
		return submitCommand(ctx, out, *target, *command)
	}

	for _, name := range []string{"target", "status", "command"} {
		if set[name] {
			return fmt.Errorf("-%s needs -client", name)
		}
	}
	members, err := parsePeers(*peers)
	if err != nil {
		return err
	}
	own, ok := members[*id]
	if !ok {
		return fmt.Errorf("-id %d is not in -peers", *id)
	}
	if *addr == "" {
		*addr = own
	}
	return RunNode(ctx, NodeConfig{ID: *id, Addr: *addr, Peers: members, DataDir: *dataDir})
}

func callNode(ctx context.Context, target, method string, args, reply any) error {
	return NewRPCTransport(map[int]string{1: target}, rpcTimeout).call(ctx, 1, method, args, reply)
}

func printStatus(ctx context.Context, out io.Writer, target string) error {
	var s StatusReply
	if err := callNode(ctx, target, "Raft.Status", StatusArgs{}, &s); err != nil {
		return err
	}
	fmt.Fprintf(out, "node %d: %s, term %d, commit %d, applied %d\n",
		s.ID, s.State, s.Term, s.CommitIndex, s.LastApplied)
	for i, entry := range s.Log[1:] { // skip the sentinel
		fmt.Fprintf(out, "  %d: term %d %q\n", i+1, entry.Term, entry.Command)
	}
	if s.StorageError != "" {
		fmt.Fprintln(out, "HALTED:", s.StorageError)
	}
	return nil
}

func submitCommand(ctx context.Context, out io.Writer, target, command string) error {
	var reply SubmitReply
	if err := callNode(
		ctx,
		target,
		"Raft.Submit",
		SubmitArgs{Command: command},
		&reply,
	); err != nil {
		return err
	}
	fmt.Fprintf(out, "accepted at index %d, term %d (not yet committed; check -status)\n",
		reply.Index, reply.Term)
	return nil
}
