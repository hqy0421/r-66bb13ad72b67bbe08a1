package journal

import (
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func batchEvents(n int, base time.Time) []Event {
	out := make([]Event, n)
	for i := range out {
		l := event(base.Add(time.Duration(i) * time.Second))
		l.Lease.Resource = "10.0.0." + string(rune('1'+i))
		out[i] = l
	}
	return out
}

func TestAppendBatchAssignsContiguousSequencesAndOneSync(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.lcj")
	l, _, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	var syncs int
	var mu sync.Mutex
	l.SetSyncHook(func() {
		mu.Lock()
		syncs++
		mu.Unlock()
	})
	events := batchEvents(4, time.Unix(100, 0).UTC())
	res, err := l.AppendBatch(events)
	if err != nil {
		t.Fatal(err)
	}
	if syncs != 1 {
		t.Fatalf("syncs=%d, want 1 for the whole batch", syncs)
	}
	if len(res.Sequences) != 4 || res.Bytes <= 0 || !res.Synced {
		t.Fatalf("result=%#v", res)
	}
	for i, seq := range res.Sequences {
		if seq != uint64(i+1) {
			t.Fatalf("seq[%d]=%d", i, seq)
		}
	}
	if l.NextSequence() != 5 {
		t.Fatalf("next=%d", l.NextSequence())
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	scan, err := Scan(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Events) != 4 {
		t.Fatalf("events=%d", len(scan.Events))
	}
	for i, e := range scan.Events {
		if e.Sequence != uint64(i+1) {
			t.Fatalf("scanned sequence %d at index %d", e.Sequence, i)
		}
	}
}

func TestAppendBatchEmptyRejected(t *testing.T) {
	l, _, _ := Open(filepath.Join(t.TempDir(), "x.lcj"))
	defer l.Close()
	if _, err := l.AppendBatch(nil); err == nil {
		t.Fatal("expected empty batch error")
	}
	if l.NextSequence() != 1 {
		t.Fatalf("next advanced despite rejection: %d", l.NextSequence())
	}
}

func TestAppendBatchValidationRejectsBeforeWrite(t *testing.T) {
	l, _, _ := Open(filepath.Join(t.TempDir(), "x.lcj"))
	defer l.Close()
	good := event(time.Unix(1, 0).UTC())
	bad := Event{Kind: LeaseApplied, At: time.Unix(2, 0).UTC()} // no lease -> invalid
	if _, err := l.AppendBatch([]Event{good, bad}); err == nil {
		t.Fatal("expected validation error")
	}
	if l.NextSequence() != 1 {
		t.Fatalf("next=%d, want 1", l.NextSequence())
	}
	// A later valid append still starts at sequence 1: nothing was written.
	if err := l.Append(good); err != nil {
		t.Fatal(err)
	}
	if l.NextSequence() != 2 {
		t.Fatalf("next=%d", l.NextSequence())
	}
}

func TestAppendBatchSyncFailureRollsWholeBatchBack(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.lcj")
	l, _, _ := Open(path)
	if err := l.Append(event(time.Unix(1, 0).UTC())); err != nil {
		t.Fatal(err)
	}
	l.SetFault(FaultBeforeSync)
	events := batchEvents(3, time.Unix(10, 0).UTC())
	if _, err := l.AppendBatch(events); err == nil {
		t.Fatal("expected injected sync failure")
	}
	if l.NextSequence() != 2 {
		t.Fatalf("next=%d, failed batch must not advance sequences", l.NextSequence())
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	scan, err := Scan(path)
	if err != nil {
		t.Fatal(err)
	}
	if scan.TailTruncated || len(scan.Events) != 1 || scan.Events[0].Sequence != 1 {
		t.Fatalf("scan=%#v", scan)
	}
	// Earlier durable batch survives a reopen; failed batch is gone.
	reopened, _, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.NextSequence() != 2 {
		t.Fatalf("reopened next=%d", reopened.NextSequence())
	}
}

func TestAppendBatchMidPayloadLeavesRecoverableTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.lcj")
	l, _, _ := Open(path)
	_ = l.Append(event(time.Unix(1, 0).UTC()))
	l.SetFault(FaultMidPayload)
	if _, err := l.AppendBatch(batchEvents(2, time.Unix(5, 0).UTC())); err == nil {
		t.Fatal("expected injected write failure")
	}
	_ = l.Close()
	scan, err := Scan(path)
	if err != nil {
		t.Fatal(err)
	}
	if !scan.TailTruncated || len(scan.Events) != 1 {
		t.Fatalf("scan=%#v", scan)
	}
}
