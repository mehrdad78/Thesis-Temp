package supervisor

import (
	"blockEmulator/core"
	"blockEmulator/params"
	"math/big"
	"testing"
	"time"
)

func testTransaction(sender, recipient string) *core.Transaction {
	return core.NewTransaction(sender, recipient, big.NewInt(1), 0, time.Now())
}

func TestAccountCandidatesUseIncomingAndOutgoingEdges(t *testing.T) {
	oldShardNum := params.ShardNum
	params.ShardNum = 4
	defer func() { params.ShardNum = oldShardNum }()

	sender := "0000000000000000000000000000000000000000"
	recipientOne := "1000000000000000000000000000000000000001"
	recipientTwo := "1000000000000000000000000000000000000005"
	collector := &AEROStateCollector{
		prefixStats:     make(map[string]*prefixWindowStats),
		prevPrefixStats: make(map[string]map[string]float64),
		cstx:            make(map[uint64]float64),
		istx:            make(map[uint64]float64),
		sourceLoads:     map[uint64]float64{0: 25, 1: 25, 2: 25, 3: 25},
	}

	collector.addPrefixTx(testTransaction(sender, recipientOne), true, 1)
	collector.addPrefixTx(testTransaction(sender, recipientTwo), true, 1)

	senderPrefix := params.AEROPrefixFromAddress(sender)
	recipientPrefix := params.AEROPrefixFromAddress(recipientOne)
	senderStats := collector.prefixStats[senderPrefix]
	if senderStats == nil || senderStats.TargetCounts[1] != 2 {
		t.Fatalf("sender target counts = %#v, want two edges to shard 1", senderStats)
	}
	if collector.prefixStats[recipientPrefix].TargetCounts[0] != 2 {
		t.Fatal("recipient did not record its incoming edge to sender shard")
	}

	loads := map[uint64]float64{0: 25, 1: 25, 2: 25, 3: 25}
	candidates := collector.sortedPrefixCandidates(100, loads)
	found := false
	for _, candidate := range candidates {
		if candidate["prefix"] == senderPrefix {
			found = true
			if candidate["best_target"] != uint64(1) {
				t.Fatalf("best target = %v, want shard 1", candidate["best_target"])
			}
			if candidate["migration_gain"] != float64(2) {
				t.Fatalf("migration gain = %v, want 2", candidate["migration_gain"])
			}
		}
	}
	if !found {
		t.Fatal("sender account was not emitted as a beneficial migration candidate")
	}
}

func TestCandidateRejectsSourceInjectionHotspot(t *testing.T) {
	oldShardNum := params.ShardNum
	params.ShardNum = 4
	defer func() { params.ShardNum = oldShardNum }()

	account := "0:0"
	collector := &AEROStateCollector{
		prefixStats: map[string]*prefixWindowStats{
			account: {
				Prefix:       account,
				Shard:        0,
				CSTX:         20,
				Total:        20,
				Outgoing:     20,
				TargetCounts: map[uint64]float64{1: 20},
			},
		},
		prevPrefixStats: make(map[string]map[string]float64),
		sourceLoads:     map[uint64]float64{0: 25, 1: 25, 2: 25, 3: 25},
	}
	loads := map[uint64]float64{0: 25, 1: 25, 2: 25, 3: 25}

	if candidates := collector.sortedPrefixCandidates(100, loads); len(candidates) != 0 {
		t.Fatalf("expected hotspot-producing migration to be rejected, got %#v", candidates)
	}
}

func TestCandidateRespectsConfiguredMinimumMigrationGain(t *testing.T) {
	oldShardNum := params.ShardNum
	oldMinGain := params.AEROMinMigrationGainFraction
	params.ShardNum = 4
	params.AEROMinMigrationGainFraction = 0.05
	defer func() {
		params.ShardNum = oldShardNum
		params.AEROMinMigrationGainFraction = oldMinGain
	}()

	account := "0:0"
	collector := &AEROStateCollector{
		prefixStats: map[string]*prefixWindowStats{
			account: {
				Prefix:       account,
				Shard:        0,
				CSTX:         2,
				Total:        2,
				Outgoing:     0,
				TargetCounts: map[uint64]float64{1: 2},
			},
		},
		prevPrefixStats: make(map[string]map[string]float64),
		sourceLoads:     map[uint64]float64{0: 25, 1: 25, 2: 25, 3: 25},
	}
	loads := map[uint64]float64{0: 25, 1: 25, 2: 25, 3: 25}

	if candidates := collector.sortedPrefixCandidates(100, loads); len(candidates) != 0 {
		t.Fatalf("expected gain below configured threshold to be rejected, got %#v", candidates)
	}
}

func TestWindowTPSUsesElapsedTime(t *testing.T) {
	collector := &AEROStateCollector{
		windowStart: time.Unix(10, 0),
		windowEnd:   time.Unix(12, 0),
	}
	if got := collector.windowTPS(100); got != 50 {
		t.Fatalf("windowTPS() = %v, want 50", got)
	}
}

func TestMigrationCooldownSuppressesRecentAccountMove(t *testing.T) {
	collector := &AEROStateCollector{
		epochIndex:         20,
		migrationCooldown:  16,
		lastMigrationEpoch: map[string]int{"a:0": 10},
	}
	if !collector.migrationOnCooldown("a:0") {
		t.Fatal("expected account migration to remain on cooldown")
	}

	collector.epochIndex = 27
	if collector.migrationOnCooldown("a:0") {
		t.Fatal("expected account migration cooldown to expire")
	}
}

func TestMigrationReverseCooldownBlocksDirectReturn(t *testing.T) {
	collector := &AEROStateCollector{
		epochIndex:         40,
		reversalCooldown:   48,
		lastMigrationEpoch: map[string]int{"a:0": 10},
		lastMigrationFrom:  map[string]uint64{"a:0": 0},
	}
	if !collector.migrationWouldReverse("a:0", 0) {
		t.Fatal("expected direct migration reversal to be blocked")
	}
	if collector.migrationWouldReverse("a:0", 2) {
		t.Fatal("expected migration to a different shard to remain available")
	}

	collector.epochIndex = 59
	if collector.migrationWouldReverse("a:0", 0) {
		t.Fatal("expected reversal cooldown to expire")
	}
}

func TestSanitizeMigrationsRespectsPendingBoundaryLimit(t *testing.T) {
	oldShardNum := params.ShardNum
	params.ShardNum = 4
	defer func() { params.ShardNum = oldShardNum }()

	collector := &AEROStateCollector{
		cstx:                 map[uint64]float64{0: 40, 1: 20, 2: 20, 3: 20},
		istx:                 map[uint64]float64{},
		sourceLoads:          map[uint64]float64{0: 40, 1: 20, 2: 20, 3: 20},
		prefixStats:          make(map[string]*prefixWindowStats),
		pendingMigrations:    []params.AEROMigration{{Prefix: "f:3", From: 3, To: 2}},
		maxPendingMigrations: 2,
	}
	for _, prefix := range []string{"a:0", "b:0"} {
		collector.prefixStats[prefix] = &prefixWindowStats{
			Prefix:       prefix,
			Shard:        0,
			CSTX:         10,
			Total:        10,
			Outgoing:     5,
			TargetCounts: map[uint64]float64{1: 10},
		}
	}

	got := collector.sanitizeMigrations(
		[]params.AEROMigration{
			{Prefix: "a:0", From: 0, To: 1},
			{Prefix: "b:0", From: 0, To: 1},
		},
		100,
	)
	if len(got) != 1 {
		t.Fatalf("accepted %d migrations, want one remaining boundary slot", len(got))
	}
}
