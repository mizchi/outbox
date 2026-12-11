package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"syscall"
	"time"
)

const maxRequest = 64 * 1024

var version = "dev"
var actorName = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")
var sshDestination = regexp.MustCompile("^(?:[a-zA-Z0-9_][a-zA-Z0-9_.-]*@)?[a-zA-Z0-9][a-zA-Z0-9_.-]*$")

type request struct {
	Op      string
	Actor   string
	Details map[string]json.RawMessage
}

type writer struct {
	actor string
	types []string
}

func run(ctx context.Context, args []string, in io.Reader, out, stderr io.Writer) error {
	if len(args) == 1 && args[0] == "version" {
		_, err := fmt.Fprintln(out, version)
		return err
	}
	if len(args) < 2 {
		return errors.New("usage: outbox local DIRECTORY | ssh DESTINATION | serve DIRECTORY ACTOR [EVENT_TYPE ...] | version")
	}
	switch args[0] {
	case "local":
		if len(args) == 2 {
			return serve(ctx, args[1], nil, in, out)
		}
	case "serve":
		if len(args) >= 3 && actorName.MatchString(args[2]) {
			return serve(ctx, args[1], &writer{actor: args[2], types: args[3:]}, in, out)
		}
	case "ssh":
		if len(args) == 2 && sshDestination.MatchString(args[1]) {
			child := exec.CommandContext(ctx, "ssh", "-T", "-o", "BatchMode=yes",
				"-o", "StrictHostKeyChecking=yes", "-o", "ConnectTimeout=5",
				"-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=2", "--", args[1])
			child.Stdin, child.Stdout, child.Stderr = in, out, stderr
			return child.Run()
		}
	}
	return errors.New("invalid outbox command arguments")
}

func serve(ctx context.Context, directory string, access *writer, in io.Reader, out io.Writer) error {
	if !filepath.IsAbs(directory) {
		return errors.New("expected an absolute outbox directory")
	}
	input := bufio.NewReaderSize(in, maxRequest)
	line, err := input.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		return errors.New("outbox request exceeds 64 KiB")
	}
	if err != nil {
		return fmt.Errorf("read outbox request: %w", err)
	}
	var req request
	if err := json.Unmarshal(line, &req); err != nil {
		return err
	}
	encode := json.NewEncoder(out).Encode
	switch req.Op {
	case "publish":
		var eventType string
		if err := json.Unmarshal(req.Details["type"], &eventType); err != nil {
			return errors.New("expected an event object with a type")
		}
		if access != nil && (req.Actor != access.actor || !slices.Contains(access.types, eventType)) {
			return errors.New("outbox key cannot publish this actor or event type")
		}
		event, err := publish(directory, req.Actor, eventType, req.Details)
		if err != nil {
			return err
		}
		return encode(json.RawMessage(event))
	case "snapshot":
		events := []json.RawMessage{}
		if err := scan(directory, map[string]int64{}, func(event json.RawMessage) error {
			events = append(events, slices.Clone(event))
			return nil
		}); err != nil {
			return err
		}
		return encode(map[string]any{"events": events, "as_of_ms": time.Now().UnixMilli()})
	case "watch":
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			_, _ = input.ReadByte()
		}()
		return watch(ctx, directory, stopped, func(event json.RawMessage) error { return encode(event) })
	default:
		return errors.New("expected publish, snapshot or watch")
	}
}

func watch(ctx context.Context, directory string, stopped <-chan struct{}, receive func(json.RawMessage) error) error {
	offsets := make(map[string]int64)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := scan(directory, offsets, receive); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-stopped:
			return nil
		case <-ticker.C:
		}
	}
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
