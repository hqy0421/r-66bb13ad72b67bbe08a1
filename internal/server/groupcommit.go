package server

import (
	"errors"
	"sync"
	"time"

	"leasecanvas/internal/journal"
	"leasecanvas/internal/leases"
	"leasecanvas/internal/pools"
)

// LeaseBuilder constructs the lease transition once its pool op has been
// resolved (for example after the committer selected a concrete resource).
// It runs inside the commit barrier against the simulated next state.
type LeaseBuilder func(resource string) (leases.Lease, error)

// commitItem is one prepared lease transition. A batch becomes visible in
// memory only after its frames are durable and every item in the batch has
// passed verification against the still-unmutated live state.
type commitItem struct {
	// lease is set directly when the transition already carries its concrete
	// resource (activate, renew, terminal, sweep).
	lease leases.Lease
	// builder is set for offers whose resource is selected inside the batch;
	// it is invoked with the resource resolved from the pool op.
	builder LeaseBuilder
	at      time.Time
	poolOp  pools.Op
	result  chan error
	// resolved records the built lease so the caller can build its reply.
	resolved leases.Lease
}

// CommitStats exposes the group commit behaviour to tests and diagnostics.
type CommitStats struct {
	Batches        uint64 `json:"batches"`
	Events         uint64 `json:"events"`
	SoloBatches    uint64 `json:"solo_batches"`
	MaxBatchSize   uint64 `json:"max_batch_size"`
	Syncs          uint64 `json:"syncs"`
	FailedBatches  uint64 `json:"failed_batches"`
	MaxWaitNanos   int64  `json:"max_wait_nanos"`
	TotalWaitNanos int64  `json:"total_wait_nanos"`
}

var errCommitterClosed = errors.New("server: group committer is closed")

// GroupCommitter coalesces prepared lease transitions into bounded durable
// batches. Every batch is written in one journal call (one write, one Sync).
//
// The service mutex is the commit barrier: preparers release it before
// waiting on their batch, so several requests prepare concurrently; the
// coordinator re-takes it exclusively to verify, sync and apply each batch,
// guaranteeing no preparer can read or build on state whose frame is not yet
// durable. No goroutine ever holds the barrier while waiting for the
// coordinator, so the lock dependency graph is acyclic.
type GroupCommitter struct {
	barrier   sync.Locker
	store     *leases.Store
	pm        *pools.Manager
	log       *journal.Log
	clock     Clock
	maxBatch  int
	maxWait   time.Duration
	queue     chan *commitItem
	closed    chan struct{}
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	inflight  sync.WaitGroup
	mu        sync.Mutex
	stats     CommitStats
}

// NewGroupCommitter starts a background coordinator. maxBatch caps how many
// events share one Sync; maxWait bounds how long low traffic waits for
// company, so a lone request is flushed on a timer instead of stalling.
func NewGroupCommitter(barrier sync.Locker, store *leases.Store, pm *pools.Manager, log *journal.Log, clock Clock, maxBatch int, maxWait time.Duration) *GroupCommitter {
	if maxBatch < 1 {
		maxBatch = 1
	}
	if maxWait <= 0 {
		maxWait = 5 * time.Millisecond
	}
	if clock == nil {
		clock = RealClock{}
	}
	g := &GroupCommitter{
		barrier:  barrier,
		store:    store,
		pm:       pm,
		log:      log,
		clock:    clock,
		maxBatch: maxBatch,
		maxWait:  maxWait,
		queue:    make(chan *commitItem, maxBatch),
		closed:   make(chan struct{}),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	go g.loop()
	return g
}

// Submit enqueues one prepared transition and blocks until its containing
// frame is durable and the batch's in-memory effects are applied. On success
// it returns the committed lease (which may have been built inside the
// barrier from a resolved resource). The caller must not hold the service
// mutex while waiting. Close must not start while new Submit calls are still
// being issued.
func (g *GroupCommitter) Submit(item *commitItem) (leases.Lease, error) {
	g.inflight.Add(1)
	defer g.inflight.Done()
	select {
	case <-g.closed:
		return leases.Lease{}, errCommitterClosed
	case g.queue <- item:
	}
	err := <-item.result
	return item.resolved, err
}

// SubmitBatch joins several prepared transitions (for example one sweeper
// pass) into a single durable batch and blocks until it has committed.
func (g *GroupCommitter) SubmitBatch(items []*commitItem) error {
	g.inflight.Add(1)
	defer g.inflight.Done()
	for _, item := range items {
		select {
		case <-g.closed:
			return errCommitterClosed
		case g.queue <- item:
		}
	}
	var firstErr error
	for _, item := range items {
		if err := <-item.result; err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Close stops accepting work, waits for every accepted enqueue to land, then
// drains the queue into final durable batches. It is safe to call more than
// once; callers must still stop issuing new Submit calls before invoking it.
func (g *GroupCommitter) Close() {
	g.closeOnce.Do(func() {
		close(g.closed)
		g.inflight.Wait()
		close(g.stop)
		<-g.done
	})
}

// Stats returns a point-in-time copy of the coordinator counters.
func (g *GroupCommitter) Stats() CommitStats {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stats
}

func (g *GroupCommitter) loop() {
	defer close(g.done)
	var wait <-chan time.Time
	var timer *time.Timer
	arm := func() <-chan time.Time {
		if timer == nil {
			timer = time.NewTimer(g.maxWait)
		} else {
			timer.Reset(g.maxWait)
		}
		return timer.C
	}
	stopTimer := func() {
		if timer != nil && !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		wait = nil
	}
	pending := make([]*commitItem, 0, g.maxBatch)
	flush := func() {
		if len(pending) == 0 {
			return
		}
		g.flush(pending)
		pending = pending[:0]
		stopTimer()
	}
	for {
		select {
		case item := <-g.queue:
			if wait == nil {
				wait = arm()
			}
			pending = append(pending, item)
			if len(pending) >= g.maxBatch {
				flush()
			}
		case <-wait:
			wait = nil
			flush()
		case <-g.stop:
			// No new enqueue can land: Close waits for in-flight senders
			// before closing stop, and closed rejects later Submit calls.
			for {
				select {
				case item := <-g.queue:
					pending = append(pending, item)
					if len(pending) >= g.maxBatch {
						flush()
					}
				default:
					flush()
					return
				}
			}
		}
	}
}

// flush runs the full commit protocol for one batch:
//  1. verify every lease and pool op on copies of the live state,
//  2. write all frames in one journal write and one Sync,
//  3. apply every in-memory effect in journal sequence order.
//
// The service barrier is held exclusively across all three steps, so state
// cannot change between verification and commit. A journal failure rolls the
// file back and skips step 3 entirely: no memory lease from a failed batch
// becomes visible, while earlier durable batches remain intact and
// recoverable. Sequences are assigned in the exact enqueue order, which is
// the order requests acquired the service mutex.
func (g *GroupCommitter) flush(items []*commitItem) {
	started := g.clock.Now()

	g.barrier.Lock()
	err := g.resolveAndBuildLocked(items)
	leaseEvents := make([]leases.Lease, len(items))
	poolOps := make([]pools.Op, len(items))
	if err == nil {
		for i, item := range items {
			leaseEvents[i] = item.resolved
			poolOps[i] = item.poolOp
		}
		if verifyErr := g.store.VerifyBatch(leaseEvents); verifyErr != nil {
			err = verifyErr
		}
	}
	// Selection and claim application run in one sequential simulation so
	// later claims in the same batch see earlier allocations; nothing live
	// changes until CommitBatch.
	var nextUsed, nextCursors map[string]string
	if err == nil {
		_, nextUsed, nextCursors, err = g.pm.VerifyBatch(poolOps)
	}
	events := make([]journal.Event, 0, len(items))
	if err == nil {
		for i := range items {
			lease := leaseEvents[i]
			events = append(events, journal.Event{Kind: journal.LeaseApplied, At: items[i].at, Lease: &lease})
		}
		_, err = g.log.AppendBatch(events)
	}
	if err == nil {
		if commitErr := g.pm.CommitBatch(nextUsed, nextCursors); commitErr != nil {
			err = commitErr
		}
	}
	if err == nil {
		if commitErr := g.store.CommitBatch(leaseEvents); commitErr != nil {
			err = commitErr
		}
	}
	g.barrier.Unlock()

	for _, item := range items {
		if err != nil {
			item.resolved = leases.Lease{}
		}
		item.result <- err
	}

	waited := g.clock.Now().Sub(started)
	g.mu.Lock()
	g.stats.Batches++
	g.stats.Events += uint64(len(items))
	if len(items) == 1 {
		g.stats.SoloBatches++
	}
	if uint64(len(items)) > g.stats.MaxBatchSize {
		g.stats.MaxBatchSize = uint64(len(items))
	}
	if err == nil {
		g.stats.Syncs++
	} else {
		g.stats.FailedBatches++
	}
	g.stats.TotalWaitNanos += waited.Nanoseconds()
	if waited.Nanoseconds() > g.stats.MaxWaitNanos {
		g.stats.MaxWaitNanos = waited.Nanoseconds()
	}
	g.mu.Unlock()
}

// resolveAndBuildLocked selects resources for every deferred claim on a
// simulated copy of the live pool state (in batch order, applying each claim
// as it is chosen so later claims see earlier allocations), builds each lease
// from its concrete resource, and writes the resulting lease ID back onto the
// pool op. It never mutates live state.
func (g *GroupCommitter) resolveAndBuildLocked(items []*commitItem) error {
	used, cursors := g.pm.SnapshotMaps()
	for _, item := range items {
		if item.builder == nil {
			item.resolved = item.lease
			continue
		}
		resource, _, err := g.pm.SelectFor(item.poolOp, used, cursors)
		if err != nil {
			return err
		}
		lease, err := item.builder(resource)
		if err != nil {
			return err
		}
		item.resolved = lease
		item.poolOp.Resource = resource
		item.poolOp.LeaseID = lease.ID
		// Record the allocation in the simulation so subsequent claims in the
		// same batch cannot select the same resource.
		if err := g.pm.ApplySimulated(item.poolOp, used); err != nil {
			return err
		}
		item.builder = nil
	}
	return nil
}
