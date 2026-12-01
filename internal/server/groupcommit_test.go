package server

import (
	"io"
	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/wire"
	"sync"
	"testing"
	"time"
)

func groupedConfig(dir string, maxBatch int, maxWait time.Duration) Config {
	cfg := testConfig(dir)
	cfg.GroupCommitMaxBatch = maxBatch
	cfg.GroupCommitMaxWaitMillis = maxWait.Milliseconds()
	return cfg
}

func discoverMsg(xid uint32, client string) wire.Message {
	return wire.Message{Type: wire.Discover, Family: wire.IPv4, TransactionID: xid, ClientID: client, BindingID: "eth0"}
}

func TestGroupCommitCoalescesConcurrentRequests(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 8, 50*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var syncs int
	var mu sync.Mutex
	release := make(chan struct{})
	s.log.SetSyncHook(func() {
		mu.Lock()
		syncs++
		mu.Unlock()
		<-release // block inside fsync so all requests queue into one batch
	})

	const n = 6
	errs := make(chan error, n)
	replies := make(chan wire.Message, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reply, err := s.Handle(discoverMsg(uint32(100+i), "client-"+string(rune('a'+i))), wireAddr())
			if err != nil {
				errs <- err
				return
			}
			replies <- reply
		}(i)
	}
	// Wait until every request is parked inside the single blocked Sync.
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		got := syncs
		mu.Unlock()
		if got == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("syncs=%d, requests did not coalesce into one batch", got)
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	wg.Wait()
	close(errs)
	close(replies)
	for err := range errs {
		t.Fatal(err)
	}
	if len(replies) != n {
		t.Fatalf("replies=%d", len(replies))
	}
	for r := range replies {
		if r.Type != wire.Offer {
			t.Fatalf("reply=%#v", r)
		}
	}
	stats := s.CommitStats()
	if stats.Batches != 1 || stats.Events != n || stats.Syncs != 1 || stats.MaxBatchSize != n {
		t.Fatalf("stats=%#v", stats)
	}
	if len(s.Store().List()) != n {
		t.Fatalf("leases=%d", len(s.Store().List()))
	}
}

func TestGroupCommitMaxWaitBoundsSoloLatency(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 16, 25*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	start := time.Now()
	reply, err := s.Handle(discoverMsg(1, "solo"), wireAddr())
	elapsed := time.Since(start)
	if err != nil || reply.Type != wire.Offer {
		t.Fatalf("reply=%#v err=%v", reply, err)
	}
	if elapsed > 200*time.Millisecond {
		t.Fatalf("solo request waited %v for batching", elapsed)
	}
	if stats := s.CommitStats(); stats.SoloBatches != 1 || stats.Batches != 1 {
		t.Fatalf("stats=%#v", stats)
	}
}

func TestGroupCommitMaxBatchSplitsOverflow(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 2, 50*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := 0; i < 5; i++ {
		reply, err := s.Handle(discoverMsg(uint32(10+i), "c-"+string(rune('a'+i))), wireAddr())
		if err != nil || reply.Type != wire.Offer {
			t.Fatalf("i=%d reply=%#v err=%v", i, reply, err)
		}
	}
	stats := s.CommitStats()
	if stats.Events != 5 || stats.MaxBatchSize > 2 {
		t.Fatalf("stats=%#v", stats)
	}
	// Sequences must remain gap-free across all batches.
	if s.log.NextSequence() != 6 {
		t.Fatalf("next sequence=%d", s.log.NextSequence())
	}
}

func TestGroupCommitFailurePublishesNoMemoryLeases(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 8, 25*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetJournalFault(journal.FaultBeforeSync)

	const n = 4
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reply, err := s.Handle(discoverMsg(uint32(50+i), "fail-"+string(rune('a'+i))), wireAddr())
			if err != nil {
				t.Error(err)
				return
			}
			if reply.Type != wire.Nak {
				t.Errorf("reply=%#v, want NAK", reply)
			}
		}(i)
	}
	wg.Wait()
	if len(s.Store().List()) != 0 {
		t.Fatalf("failed batch leaked %d leases into memory", len(s.Store().List()))
	}
	if used, _ := s.Pools().Capacity("p"); used != 0 {
		t.Fatalf("failed batch leaked %d pool claims", used)
	}
	if s.log.NextSequence() != 1 {
		t.Fatalf("next=%d, failed batch must not consume sequences", s.log.NextSequence())
	}
	// After the failed batch the committer keeps serving traffic.
	reply, err := s.Handle(discoverMsg(99, "survivor"), wireAddr())
	if err != nil || reply.Type != wire.Offer {
		t.Fatalf("reply=%#v err=%v", reply, err)
	}
	if l, ok := s.Store().ByIdentity("4:survivor:eth0"); !ok {
		t.Fatalf("survivor lease missing: %#v", l)
	}
}

func TestFailedBatchIsAbsentAfterReopenButEarlierBatchesRecover(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 8, 25*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.Handle(discoverMsg(1, "early"), wireAddr())
	if err != nil || first.Type != wire.Offer {
		t.Fatalf("first=%#v err=%v", first, err)
	}
	s.SetJournalFault(journal.FaultBeforeSync)
	reply, err := s.Handle(discoverMsg(2, "doomed"), wireAddr())
	if err != nil || reply.Type != wire.Nak {
		t.Fatalf("reply=%#v err=%v", reply, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, scan, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if len(scan.Events) != 1 || scan.TailTruncated {
		t.Fatalf("scan=%#v", scan)
	}
	if l, ok := reopened.Store().ByIdentity("4:early:eth0"); !ok {
		t.Fatalf("early batch lease not recovered: %#v", l)
	}
	if _, ok := reopened.Store().ByIdentity("4:doomed:eth0"); ok {
		t.Fatal("failed batch lease survived restart")
	}
	if used, _ := reopened.Pools().Capacity("p"); used != 1 {
		t.Fatalf("recovered pool claims=%d", used)
	}
}

func TestAckIsSentOnlyAfterFrameDurable(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 4, 25*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	insideSync := make(chan struct{})
	release := make(chan struct{})
	replyDone := make(chan struct{})
	s.log.SetSyncHook(func() {
		close(insideSync)
		<-release
	})
	go func() {
		_, _ = s.Handle(discoverMsg(7, "durable-client"), wireAddr())
		close(replyDone)
	}()
	select {
	case <-insideSync:
	case <-time.After(2 * time.Second):
		t.Fatal("never entered Sync")
	}
	select {
	case <-replyDone:
		t.Fatal("ACK returned before Sync completed")
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	select {
	case <-replyDone:
	case <-time.After(2 * time.Second):
		t.Fatal("ACK never returned after Sync")
	}
}

func TestGroupedEventsKeepDeterministicJournalOrder(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 8, 50*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	insideSync := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	s.log.SetSyncHook(func() {
		once.Do(func() { close(insideSync) })
		<-release
	})
	const n = 5
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			client := "ord-" + string(rune('a'+i))
			reply, err := s.Handle(discoverMsg(uint32(200+i), client), wireAddr())
			if err != nil || reply.Type != wire.Offer {
				t.Errorf("client %s: %#v %v", client, reply, err)
			}
		}(i)
	}
	// Release once all requests are queued behind the same Sync.
	select {
	case <-insideSync:
	case <-time.After(2 * time.Second):
		t.Fatal("never reached Sync")
	}
	close(release)
	wg.Wait()

	scan, err := journal.Scan(cfg.JournalPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(scan.Events) != n {
		t.Fatalf("events=%d", len(scan.Events))
	}
	seen := map[string]bool{}
	for i, e := range scan.Events {
		if e.Sequence != uint64(i+1) {
			t.Fatalf("gap/disorder at %d: seq=%d", i, e.Sequence)
		}
		if e.Lease == nil || seen[e.Lease.ID] {
			t.Fatalf("bad or duplicate event %#v", e)
		}
		seen[e.Lease.ID] = true
	}
}

func TestRepeatedRequestsRemainIdempotentUnderGroupCommit(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 8, 25*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// Establish an active lease.
	offer, err := s.Handle(discoverMsg(1, "idem"), wireAddr())
	if err != nil {
		t.Fatal(err)
	}
	req := discoverMsg(1, "idem")
	req.Type = wire.Request
	req.Requested = offer.Assigned
	req.OfferToken = offer.OfferToken
	ack, err := s.Handle(req, wireAddr())
	if err != nil || ack.Type != wire.Ack {
		t.Fatalf("ack=%#v err=%v", ack, err)
	}
	// Duplicate request without a token: server-side idempotent replay path.
	dup := discoverMsg(1, "idem")
	dup.Type = wire.Request
	dup.Requested = ack.Assigned
	dup2, err := s.Handle(dup, wireAddr())
	if err != nil || dup2.Type != wire.Ack || dup2.Assigned != ack.Assigned {
		t.Fatalf("dup=%#v err=%v", dup2, err)
	}
	dups := 0
	for _, l := range s.Store().List() {
		if l.Identity == "4:idem:eth0" && l.State == leases.Active {
			dups++
		}
	}
	if dups != 1 {
		t.Fatalf("idempotent replay created %d active leases", dups)
	}
}

func TestSweepBatchesAllExpirationsInOneSync(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 16, 10*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i := 0; i < 4; i++ {
		if _, err := s.Handle(discoverMsg(uint32(30+i), "sw-"+string(rune('a'+i))), wireAddr()); err != nil {
			t.Fatal(err)
		}
	}
	var syncs int
	var mu sync.Mutex
	s.log.SetSyncHook(func() {
		mu.Lock()
		syncs++
		mu.Unlock()
	})
	clock.now = clock.now.Add(time.Hour)
	if err := s.Sweep(); err != nil {
		t.Fatal(err)
	}
	if syncs != 1 {
		t.Fatalf("sweep syncs=%d, want 1", syncs)
	}
	for _, l := range s.Store().List() {
		if l.State != leases.Expired {
			t.Fatalf("lease %s state=%s", l.ID, l.State)
		}
	}
	if used, _ := s.Pools().Capacity("p"); used != 0 {
		t.Fatalf("pool still has %d claims after sweep", used)
	}
}

func TestFailedBatchLeavesNoPoolCursorOrClaimSideEffects(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 8, 25*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetJournalFault(journal.FaultBeforeSync)

	const n = 5
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if reply, err := s.Handle(discoverMsg(uint32(70+i), "leak-"+string(rune('a'+i))), wireAddr()); err != nil || reply.Type != wire.Nak {
				t.Errorf("reply=%#v err=%v", reply, err)
			}
		}(i)
	}
	wg.Wait()
	if used, _ := s.Pools().Capacity("p"); used != 0 {
		t.Fatalf("failed batch leaked %d claims", used)
	}
	cursors := s.Pools().Snapshot().Cursors
	if len(cursors) != 0 {
		t.Fatalf("failed batch advanced cursors: %#v", cursors)
	}
	// After the failed batch, selection starts fresh from the pool's first
	// address rather than skipping the resources the doomed batch touched.
	s.SetJournalFault(journal.FaultNone)
	reply, err := s.Handle(discoverMsg(90, "recover"), wireAddr())
	if err != nil || reply.Type != wire.Offer {
		t.Fatalf("reply=%#v err=%v", reply, err)
	}
	if reply.Assigned != "10.0.0.10" {
		t.Fatalf("first post-failure allocation=%s, want 10.0.0.10 (no cursor leak)", reply.Assigned)
	}
}

func TestSweepFailureLeavesMemoryUntouched(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 16, 10*time.Millisecond)
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	offer, err := s.Handle(discoverMsg(31, "sw-fail"), wireAddr())
	if err != nil || offer.Type != wire.Offer {
		t.Fatalf("offer=%#v err=%v", offer, err)
	}
	s.SetJournalFault(journal.FaultBeforeSync)
	clock.now = clock.now.Add(time.Hour)
	if err := s.Sweep(); err == nil {
		t.Fatal("expected sweep durability failure")
	}
	l, ok := s.Store().ByIdentity("4:sw-fail:eth0")
	if !ok || l.State != leases.Offered {
		t.Fatalf("memory changed after failed sweep: %#v ok=%t", l, ok)
	}
	if used, _ := s.Pools().Capacity("p"); used != 1 {
		t.Fatalf("pool claim lost after failed sweep: %d", used)
	}
}
