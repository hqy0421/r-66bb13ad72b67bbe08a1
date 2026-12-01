package pools

import (
	"net/netip"
	"testing"
)

func configForTest() Config {
	return Config{Generation: 2, Pools: []PoolConfig{{ID: "default", Family: IPv4, Subnet: "10.0.0.0/24", Start: "10.0.0.10", End: "10.0.0.12", DefaultLease: 100, MinimumLease: 10, MaximumLease: 200, Reservations: map[string]string{"4:vip:eth0": "10.0.0.11"}}, {ID: "relay", Family: IPv4, Subnet: "10.1.0.0/24", Start: "10.1.0.10", End: "10.1.0.20", RelayCircuit: "rack", DefaultLease: 100, MinimumLease: 10, MaximumLease: 200}, {ID: "pd", Family: IPv6Prefix, Subnet: "2001:db8::/48", DelegatedBits: 56, DefaultLease: 100, MinimumLease: 10, MaximumLease: 200}}}
}
func TestReservationAndSequentialCandidate(t *testing.T) {
	m, err := NewManager(configForTest())
	if err != nil {
		t.Fatal(err)
	}
	vip, err := m.Candidate("default", "4:vip:eth0", "")
	if err != nil || vip != "10.0.0.11" {
		t.Fatalf("vip=%s err=%v", vip, err)
	}
	ordinary, err := m.Candidate("default", "4:other:eth0", "")
	if err != nil {
		t.Fatal(err)
	}
	if ordinary == vip {
		t.Fatal("reservation leaked to other identity")
	}
}
func TestClaimTransferRelease(t *testing.T) {
	m, _ := NewManager(configForTest())
	r, _ := m.Candidate("default", "4:a:x", "")
	if err := m.Claim("default", r, "offer"); err != nil {
		t.Fatal(err)
	}
	if err := m.Transfer("default", r, "offer", "active"); err != nil {
		t.Fatal(err)
	}
	if err := m.Release("default", r, "offer"); err == nil {
		t.Fatal("wrong owner release succeeded")
	}
	if err := m.Release("default", r, "active"); err != nil {
		t.Fatal(err)
	}
}
func TestRelaySelectionUsesCircuit(t *testing.T) {
	m, _ := NewManager(configForTest())
	p, err := m.SelectByLink(netip.MustParseAddr("10.1.0.1"), "rack", "", IPv4)
	if err != nil {
		t.Fatal(err)
	}
	if p.ID != "relay" {
		t.Fatalf("selected %s", p.ID)
	}
}
func TestPrefixDelegationProducesDistinctPrefixes(t *testing.T) {
	m, _ := NewManager(configForTest())
	a, err := m.Candidate("pd", "6:a:x", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Claim("pd", a, "a"); err != nil {
		t.Fatal(err)
	}
	b, err := m.Candidate("pd", "6:b:x", "")
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("prefix repeated")
	}
}
func TestSnapshotGenerationMismatch(t *testing.T) {
	m, _ := NewManager(configForTest())
	if err := m.Restore(Snapshot{Generation: 9, Used: map[string]string{}, Cursors: map[string]string{}}); err == nil {
		t.Fatal("expected generation mismatch")
	}
}

func TestDiffAndMigrationPlan(t *testing.T) {
	from := configForTest()
	to := configForTest()
	to.Generation = 3
	to.Pools[0].Start = "10.0.0.11"
	diff, err := DiffConfig(from, to)
	if err != nil {
		t.Fatal(err)
	}
	if len(diff.Changes) == 0 || !diff.Changes[0].Destructive {
		t.Fatalf("diff=%#v", diff)
	}
	plan, err := PlanMigration(from, to, []LiveBinding{{LeaseID: "l", Identity: "4:a:x", PoolID: "default", Resource: "10.0.0.10"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Blocking != 1 {
		t.Fatalf("plan=%#v", plan)
	}
}

func TestInventoryAndPagination(t *testing.T) {
	m, _ := NewManager(configForTest())
	r, _ := m.Candidate("default", "4:a:x", "")
	_ = m.Claim("default", r, "l")
	inventory, err := m.Inventory("default")
	if err != nil {
		t.Fatal(err)
	}
	if inventory.Total != 3 || inventory.Used != 1 {
		t.Fatalf("inventory=%#v", inventory)
	}
	page, err := m.ListResources("default", "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Resources) != 2 || page.Complete {
		t.Fatalf("page=%#v", page)
	}
}

func TestTopologyFindsAmbiguousPools(t *testing.T) {
	cfg := configForTest()
	cfg.Pools = append(cfg.Pools, PoolConfig{ID: "duplicate", Family: IPv4, Subnet: "10.0.0.0/24", Start: "10.0.0.30", End: "10.0.0.40", DefaultLease: 100, MinimumLease: 10, MaximumLease: 200})
	issues, err := ValidateTopology(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(issues) == 0 {
		t.Fatal("expected ambiguity")
	}
}

func claimOp(pool, identity, lease string) Op {
	return Op{Kind: OpClaim, PoolID: pool, Identity: identity, LeaseID: lease}
}

func TestVerifyBatchSelectsDistinctResourcesWithoutMutatingLive(t *testing.T) {
	m, _ := NewManager(configForTest())
	// relay pool spans 10.1.0.10-20, room for three distinct claims.
	ops := []Op{
		claimOp("relay", "4:b1:eth0", "l1"),
		claimOp("relay", "4:b2:eth0", "l2"),
		claimOp("relay", "4:b3:eth0", "l3"),
	}
	resolved, used, cursors, err := m.VerifyBatch(ops)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, op := range resolved {
		if op.Resource == "" || seen[op.Resource] {
			t.Fatalf("bad or duplicate resource in %#v", resolved)
		}
		seen[op.Resource] = true
	}
	if len(m.used) != 0 || len(m.cursors) != 0 {
		t.Fatalf("VerifyBatch mutated live state: used=%#v cursors=%#v", m.used, m.cursors)
	}
	if len(used) != 3 || len(cursors) != 1 {
		t.Fatalf("simulated state wrong: %#v %#v", used, cursors)
	}
}

func TestCommitBatchInstallsSimulatedStateAtomically(t *testing.T) {
	m, _ := NewManager(configForTest())
	ops := []Op{
		claimOp("relay", "4:c1:eth0", "lease-1"),
		claimOp("relay", "4:c2:eth0", "lease-2"),
	}
	_, used, cursors, err := m.VerifyBatch(ops)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.CommitBatch(used, cursors); err != nil {
		t.Fatal(err)
	}
	if n, _ := m.Capacity("relay"); n != 2 {
		t.Fatalf("capacity=%d", n)
	}
	// A rejected batch must not change anything.
	bad := []Op{{Kind: OpTransfer, PoolID: "relay", Resource: "10.1.0.99", FromID: "ghost", LeaseID: "x"}}
	if _, _, _, err := m.VerifyBatch(bad); err == nil {
		t.Fatal("expected conflict")
	}
	if n, _ := m.Capacity("relay"); n != 2 {
		t.Fatalf("failed verification changed live capacity=%d", n)
	}
}

func TestBatchExhaustionFailsWithoutCursorSideEffects(t *testing.T) {
	m, _ := NewManager(configForTest())
	// default pool only has 10.0.0.10-12 (three addresses, one reserved).
	ops := []Op{
		claimOp("default", "4:e1:eth0", "e1"),
		claimOp("default", "4:e2:eth0", "e2"),
		claimOp("default", "4:e3:eth0", "e3"),
		claimOp("default", "4:e4:eth0", "e4"),
	}
	if _, _, _, err := m.VerifyBatch(ops); err == nil {
		t.Fatal("expected exhaustion")
	}
	if len(m.used) != 0 || len(m.cursors) != 0 {
		t.Fatalf("exhausted batch leaked state: used=%#v cursors=%#v", m.used, m.cursors)
	}
}
