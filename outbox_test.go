package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func invoke(t *testing.T, args []string, body string) ([]byte, error) {
	t.Helper()
	var out bytes.Buffer
	err := run(t.Context(), args, strings.NewReader(body+"\n"), &out, io.Discard)
	return out.Bytes(), err
}

func TestLegacyJournalAndInterruptedAppend(t *testing.T) {
	dir := t.TempDir()
	legacy := "{\"actor\":\"main\",\"id\":\"old\",\"published_at_ms\":42,\"type\":\"legacy\"}\n"
	path := filepath.Join(dir, "main.jsonl")
	if err := os.WriteFile(path, []byte(legacy+"{\"trunc"), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"local", dir}
	raw, err := invoke(t, args, "{\"op\":\"snapshot\"}")
	if err != nil || !bytes.Contains(raw, []byte("\"id\":\"old\"")) {
		t.Fatalf("legacy snapshot = %s, %v", raw, err)
	}
	raw, err = invoke(t, args, "{\"op\":\"publish\",\"actor\":\"main\",\"details\":{\"type\":\"new\",\"id\":\"forged\",\"count\":9007199254740995}}")
	if err != nil || !bytes.Contains(raw, []byte("\"count\":9007199254740995")) || bytes.Contains(raw, []byte("forged")) {
		t.Fatalf("publish = %s, %v", raw, err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(data, append([]byte(legacy), raw...)) {
		t.Fatalf("repaired journal = %s, %v", data, err)
	}
}

func TestRestrictedKey(t *testing.T) {
	dir := t.TempDir()
	args := []string{"serve", dir, "builder", "built"}
	for _, pair := range [][2]string{{"main", "built"}, {"builder", "promoted"}} {
		_, err := invoke(t, args, fmt.Sprintf("{\"op\":\"publish\",\"actor\":%q,\"details\":{\"type\":%q}}", pair[0], pair[1]))
		if err == nil || !strings.Contains(err.Error(), "cannot publish") {
			t.Fatalf("%v = %v", pair, err)
		}
	}
	raw, err := invoke(t, args, "{\"op\":\"snapshot\"}")
	if err != nil || !bytes.Contains(raw, []byte("\"events\":[]")) {
		t.Fatalf("snapshot = %s, %v", raw, err)
	}
}

func TestWatchReplayAndLive(t *testing.T) {
	dir := t.TempDir()
	args := []string{"local", dir}
	write := func(eventType string) []byte {
		body := fmt.Sprintf("{\"op\":\"publish\",\"actor\":\"agent\",\"details\":{\"type\":%q}}", eventType)
		data, err := invoke(t, args, body)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	replay := write("first")
	in, input := io.Pipe()
	output, out := io.Pipe()
	t.Cleanup(func() {
		input.Close()
		output.Close()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stopped := make(chan error, 1)
	go func() {
		err := run(ctx, args, in, out, io.Discard)
		out.CloseWithError(err)
		stopped <- err
	}()
	if _, err := io.WriteString(input, "{\"op\":\"watch\"}\n"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(output)
	for _, expected := range [][]byte{replay, nil} {
		if expected == nil {
			expected = write("second")
		}
		actual, err := reader.ReadBytes('\n')
		if err != nil || !bytes.Equal(actual, expected) {
			t.Fatalf("watch = %s, %v, wanted %s", actual, err, expected)
		}
	}
	input.Close()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentWritersToOneJournal(t *testing.T) {
	dir := t.TempDir()
	const count = 20
	var wg sync.WaitGroup
	for i := range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body := fmt.Sprintf("{\"op\":\"publish\",\"actor\":\"builder\",\"details\":{\"type\":\"built\",\"index\":%d}}", i)
			if _, err := invoke(t, []string{"local", dir}, body); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	raw, err := invoke(t, []string{"local", dir}, "{\"op\":\"snapshot\"}")
	if err != nil {
		t.Fatal(err)
	}
	var snapshot struct{ Events []struct{ Index int } }
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		t.Fatal(err)
	}
	seen := make(map[int]bool)
	for _, event := range snapshot.Events {
		seen[event.Index] = true
	}
	if len(snapshot.Events) != count || len(seen) != count {
		t.Fatalf("expected %d distinct events, got %d events, %d distinct", count, len(snapshot.Events), len(seen))
	}
}
