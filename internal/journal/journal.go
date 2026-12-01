// Package journal provides a durable append-only event log with framed JSON,
// sequence validation, CRC checking, tail truncation recovery, and explicit
// refusal to skip corruption in the middle of the log.
package journal

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
)

var frameMagic = [4]byte{'L', 'C', 'J', '2'}

type EventKind string

const (
	LeaseApplied EventKind = "lease-applied"
	PoolSnapshot EventKind = "pool-snapshot"
	Checkpoint   EventKind = "checkpoint"
)

type Event struct {
	Sequence uint64          `json:"sequence"`
	Kind     EventKind       `json:"kind"`
	At       time.Time       `json:"at"`
	Lease    *leases.Lease   `json:"lease,omitempty"`
	Pools    *pools.Snapshot `json:"pools,omitempty"`
	Note     string          `json:"note,omitempty"`
}

func (e Event) Validate() error {
	if e.Sequence == 0 {
		return errors.New("journal: event sequence must be positive")
	}
	if e.At.IsZero() {
		return errors.New("journal: event time is required")
	}
	switch e.Kind {
	case LeaseApplied:
		if e.Lease == nil {
			return errors.New("journal: lease event has no lease")
		}
		if err := e.Lease.Validate(); err != nil {
			return err
		}
	case PoolSnapshot:
		if e.Pools == nil {
			return errors.New("journal: pool snapshot event has no snapshot")
		}
	case Checkpoint:
	default:
		return fmt.Errorf("journal: unknown event kind %q", e.Kind)
	}
	return nil
}

type ScanResult struct {
	Events         []Event
	LastGoodOffset int64
	TailTruncated  bool
	Bytes          int64
}

type FaultPoint string

const (
	FaultNone        FaultPoint = ""
	FaultAfterHeader FaultPoint = "after-header"
	FaultMidPayload  FaultPoint = "mid-payload"
	FaultBeforeSync  FaultPoint = "before-sync"
)

type Log struct {
	mu       sync.Mutex
	path     string
	file     *os.File
	next     uint64
	fault    FaultPoint
	syncHook func()
}

// SetSyncHook installs a callback invoked immediately before every file Sync
// (including a blocking one used by tests). It is a test seam; production
// code leaves it unset.
func (l *Log) SetSyncHook(hook func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.syncHook = hook
}

func Open(path string) (*Log, ScanResult, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, ScanResult{}, err
	}
	result, err := Scan(path)
	if err != nil {
		return nil, result, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, result, err
	}
	if result.TailTruncated {
		if err := f.Truncate(result.LastGoodOffset); err != nil {
			f.Close()
			return nil, result, err
		}
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, result, err
	}
	return &Log{path: path, file: f, next: uint64(len(result.Events)) + 1}, result, nil
}

func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}
func (l *Log) SetFault(point FaultPoint) { l.mu.Lock(); defer l.mu.Unlock(); l.fault = point }
func (l *Log) NextSequence() uint64      { l.mu.Lock(); defer l.mu.Unlock(); return l.next }

func encodeFrame(e Event) ([]byte, error) {
	payload, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	if len(payload) > 16*1024*1024 {
		return nil, errors.New("journal: event exceeds 16 MiB")
	}
	var b bytes.Buffer
	b.Write(frameMagic[:])
	_ = binary.Write(&b, binary.BigEndian, uint32(len(payload)))
	_ = binary.Write(&b, binary.BigEndian, crc32.ChecksumIEEE(payload))
	b.Write(payload)
	return b.Bytes(), nil
}

// Append durable-commits a single event. It is a thin wrapper over
// AppendBatch, so solo traffic and grouped traffic share exactly one write
// and durability path.
func (l *Log) Append(e Event) error {
	_, err := l.AppendBatch([]Event{e})
	return err
}

// BatchResult reports the durable outcome of one AppendBatch call. Frames
// belonging to one batch are written in one contiguous write and made durable
// with one Sync: either every event reaches storage or none of them does.
type BatchResult struct {
	// Sequences are assigned in the same order as the supplied events.
	Sequences []uint64
	// Frames is the number of bytes the batch occupied in the journal.
	Bytes int64
	// Synced is true only after the single group Sync returned successfully.
	Synced bool
}

// AppendBatch assigns contiguous, gap-free sequences to the events in their
// supplied order, encodes their frames, writes the whole group with one write,
// and durably flushes it with one Sync. A write or sync failure truncates the
// file back to the batch start, so earlier durable batches stay recoverable
// and no frame from the failed batch remains. Validation happens before any
// byte is written, so a rejected event never advances the sequence counter.
func (l *Log) AppendBatch(events []Event) (BatchResult, error) {
	if len(events) == 0 {
		return BatchResult{}, errors.New("journal: empty batch")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return BatchResult{}, errors.New("journal: log is closed")
	}
	now := time.Now().UTC()
	encoded := make([][]byte, 0, len(events))
	sequences := make([]uint64, 0, len(events))
	seq := l.next
	for i := range events {
		e := events[i]
		e.Sequence = seq
		if e.At.IsZero() {
			e.At = now
		}
		if err := e.Validate(); err != nil {
			return BatchResult{}, fmt.Errorf("journal: event %d: %w", seq, err)
		}
		frame, err := encodeFrame(e)
		if err != nil {
			return BatchResult{}, err
		}
		encoded = append(encoded, frame)
		sequences = append(sequences, seq)
		seq++
	}
	var combined bytes.Buffer
	for _, frame := range encoded {
		combined.Write(frame)
	}
	payload := combined.Bytes()
	start, err := l.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return BatchResult{}, err
	}
	rollback := func(cause error) (BatchResult, error) {
		_ = l.file.Truncate(start)
		_, _ = l.file.Seek(0, io.SeekEnd)
		return BatchResult{}, cause
	}
	// Fault injection mirrors the single-event Append semantics: a torn
	// partial write stays on disk so the next Open truncates the tail, while
	// a genuine write or Sync error rolls the batch back immediately.
	switch l.fault {
	case FaultAfterHeader:
		if _, err := l.file.Write(payload[:min(12, len(payload))]); err != nil {
			return rollback(err)
		}
		l.fault = FaultNone
		return BatchResult{}, errors.New("journal: injected failure after header")
	case FaultMidPayload:
		// Keep the cut inside the first frame so the whole batch remains a
		// single torn tail rather than leaving complete frames behind.
		cut := 12 + (len(encoded[0])-12)/2
		if cut >= len(payload) {
			cut = len(payload) / 2
		}
		if _, err := l.file.Write(payload[:cut]); err != nil {
			return rollback(err)
		}
		l.fault = FaultNone
		return BatchResult{}, errors.New("journal: injected failure mid-payload")
	}
	n, err := l.file.Write(payload)
	if err != nil {
		return rollback(err)
	}
	if n != len(payload) {
		return rollback(io.ErrShortWrite)
	}
	if l.fault == FaultBeforeSync {
		l.fault = FaultNone
		return rollback(errors.New("journal: injected failure before sync"))
	}
	if l.syncHook != nil {
		l.syncHook()
	}
	if err := l.file.Sync(); err != nil {
		return rollback(err)
	}
	l.next = seq
	return BatchResult{Sequences: sequences, Bytes: int64(len(payload)), Synced: true}, nil
}

func Scan(path string) (ScanResult, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return ScanResult{}, nil
	}
	if err != nil {
		return ScanResult{}, err
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return ScanResult{}, err
	}
	r := bufio.NewReader(f)
	result := ScanResult{Bytes: stat.Size()}
	var offset int64
	var expected uint64 = 1
	for offset < stat.Size() {
		start := offset
		header := make([]byte, 12)
		n, err := io.ReadFull(r, header)
		offset += int64(n)
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			result.TailTruncated = true
			result.LastGoodOffset = start
			return result, nil
		}
		if err != nil {
			return result, err
		}
		if !bytes.Equal(header[:4], frameMagic[:]) {
			return result, fmt.Errorf("journal: invalid magic at offset %d", start)
		}
		length := int(binary.BigEndian.Uint32(header[4:8]))
		wantCRC := binary.BigEndian.Uint32(header[8:12])
		if length <= 0 || length > 16*1024*1024 {
			return result, fmt.Errorf("journal: invalid frame length %d at offset %d", length, start)
		}
		payload := make([]byte, length)
		n, err = io.ReadFull(r, payload)
		offset += int64(n)
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			result.TailTruncated = true
			result.LastGoodOffset = start
			return result, nil
		}
		if err != nil {
			return result, err
		}
		if got := crc32.ChecksumIEEE(payload); got != wantCRC {
			return result, fmt.Errorf("journal: crc mismatch at offset %d", start)
		}
		var e Event
		if err := json.Unmarshal(payload, &e); err != nil {
			return result, fmt.Errorf("journal: event at offset %d: %w", start, err)
		}
		if e.Sequence != expected {
			return result, fmt.Errorf("journal: sequence %d at offset %d, expected %d", e.Sequence, start, expected)
		}
		if err := e.Validate(); err != nil {
			return result, fmt.Errorf("journal: invalid event %d: %w", e.Sequence, err)
		}
		result.Events = append(result.Events, e)
		expected++
		result.LastGoodOffset = offset
	}
	return result, nil
}

type LegacyLease struct {
	ClientID     string `json:"client_id"`
	BindingID    string `json:"binding_id"`
	Family       string `json:"family"`
	PoolID       string `json:"pool_id"`
	Resource     string `json:"resource"`
	AcquiredUnix int64  `json:"acquired_unix"`
	T1Seconds    int64  `json:"t1_seconds"`
	T2Seconds    int64  `json:"t2_seconds"`
	LeaseSeconds int64  `json:"lease_seconds"`
	RelayLink    string `json:"relay_link,omitempty"`
}

func ReadLegacyV1(path string) ([]LegacyLease, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 64*1024), 1024*1024)
	var out []LegacyLease
	line := 0
	for scan.Scan() {
		line++
		raw := bytes.TrimSpace(scan.Bytes())
		if len(raw) == 0 {
			continue
		}
		var l LegacyLease
		if err := json.Unmarshal(raw, &l); err != nil {
			return nil, fmt.Errorf("journal: legacy line %d: %w", line, err)
		}
		if l.ClientID == "" || l.PoolID == "" || l.Resource == "" || l.LeaseSeconds <= 0 {
			return nil, fmt.Errorf("journal: legacy line %d is incomplete", line)
		}
		out = append(out, l)
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
