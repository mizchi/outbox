package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"
)

var journalName = regexp.MustCompile("^(?:main|agent-[a-zA-Z0-9][a-zA-Z0-9_-]{0,63})\\.jsonl$")

func publish(directory, actor, eventType string, details map[string]json.RawMessage) ([]byte, error) {
	if !actorName.MatchString(actor) {
		return nil, errors.New("invalid outbox actor")
	}
	if strings.TrimSpace(eventType) == "" {
		return nil, errors.New("expected a non-empty event type")
	}
	name := "agent-" + actor + ".jsonl"
	if actor == "main" {
		name = "main.jsonl"
	}
	file, err := os.OpenFile(filepath.Join(directory, name),
		os.O_RDWR|os.O_CREATE|os.O_APPEND|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
		return nil, err
	}
	if err := discardPartialLine(file); err != nil {
		return nil, err
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	eventID := fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
	details["id"], _ = json.Marshal(eventID)
	details["actor"], _ = json.Marshal(actor)
	details["published_at_ms"], _ = json.Marshal(time.Now().UnixMilli())
	event, err := json.Marshal(details)
	if err != nil {
		return nil, err
	}
	if _, err := file.Write(append(event, '\n')); err != nil {
		return nil, err
	}
	return event, file.Close()
}

func discardPartialLine(file *os.File) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("outbox journal must be a regular file")
	}
	var block [4096]byte
	for end := info.Size(); end > 0; {
		start := max(0, end-int64(len(block)))
		if _, err := file.ReadAt(block[:end-start], start); err != nil {
			return err
		}
		if last := bytes.LastIndexByte(block[:end-start], '\n'); last >= 0 {
			complete := start + int64(last) + 1
			if complete == info.Size() {
				return nil
			}
			return file.Truncate(complete)
		}
		end = start
	}
	if info.Size() > 0 {
		return file.Truncate(0)
	}
	return nil
}

func scan(directory string, offsets map[string]int64, receive func(json.RawMessage) error) error {
	files, err := os.ReadDir(directory)
	if err != nil {
		return err
	}
	for _, file := range files {
		name := file.Name()
		if !file.Type().IsRegular() || !journalName.MatchString(name) {
			continue
		}
		path := filepath.Join(directory, name)
		next, err := scanJournal(path, offsets[name], receive)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		offsets[name] = next
	}
	return nil
}

func scanJournal(path string, offset int64, receive func(json.RawMessage) error) (int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return offset, err
	}
	defer file.Close()
	if _, err := file.Seek(offset, io.SeekStart); err != nil {
		return offset, err
	}
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 16*1024*1024)
	scanner.Split(func(data []byte, _ bool) (int, []byte, error) {
		if end := bytes.IndexByte(data, '\n'); end >= 0 {
			return end + 1, data[:end], nil
		}
		return 0, nil, nil
	})
	for scanner.Scan() {
		record := scanner.Bytes()
		if !json.Valid(record) {
			return offset, errors.New("invalid event JSON")
		}
		if err := receive(record); err != nil {
			return offset, err
		}
		offset += int64(len(record)) + 1
	}
	return offset, scanner.Err()
}
