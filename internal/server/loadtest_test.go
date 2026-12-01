package server

import (
	"context"
	"fmt"
	"io"
	"leasecanvas/internal/wire"
	"net"
	"sync"
	"testing"
	"time"
)

func TestUDPSurgeCoalescesIntoFewerSyncsThanRequests(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1000, 0).UTC()}
	cfg := groupedConfig(t.TempDir(), 64, 20*time.Millisecond)
	// Widen the pool so the surge has enough distinct resources.
	cfg.Pools.Pools[0].Start = "10.0.0.10"
	cfg.Pools.Pools[0].End = "10.0.0.200"
	s, _, err := Open(cfg, clock, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	u, err := Listen(ctx, cfg, s)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()

	const n = 40
	var wg sync.WaitGroup
	errs := make(chan error, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn, err := net.Dial("udp", u.Addr().String())
			if err != nil {
				errs <- err
				return
			}
			defer conn.Close()
			m := discoverMsg(uint32(500+i), fmt.Sprintf("surge-%02d", i))
			raw, _ := m.MarshalBinary()
			<-start
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			if _, err := conn.Write(raw); err != nil {
				errs <- err
				return
			}
			buf := make([]byte, wire.MaxDatagram)
			k, err := conn.Read(buf)
			if err != nil {
				errs <- err
				return
			}
			reply, err := wire.Unmarshal(buf[:k])
			if err != nil {
				errs <- err
				return
			}
			if reply.Type != wire.Offer {
				errs <- fmt.Errorf("client %d got %s: %s", i, reply.Type, reply.Error)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	stats := s.CommitStats()
	if stats.Events != n {
		t.Fatalf("events=%d want %d", stats.Events, n)
	}
	if stats.Syncs >= n {
		t.Fatalf("syncs=%d for %d requests: no coalescing", stats.Syncs, n)
	}
	if stats.Syncs == 0 || stats.MaxBatchSize < 2 {
		t.Fatalf("stats=%#v", stats)
	}
	t.Logf("requests=%d batches=%d syncs=%d maxBatch=%d", n, stats.Batches, stats.Syncs, stats.MaxBatchSize)
}
