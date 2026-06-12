package params

import "testing"

func TestNormalizeAEROPrefixBuildsShardSafeGroupKey(t *testing.T) {
	oldShardNum := ShardNum
	ShardNum = 4
	defer func() { ShardNum = oldShardNum }()

	address := "0xABCDEF0123456789ABCDEF0123456789ABCDEF01"
	got := NormalizeAEROPrefix(address)
	want := "a:1"
	if got != want {
		t.Fatalf("NormalizeAEROPrefix() = %q, want %q", got, want)
	}
}

func TestAEROPrefixSeparatesSamePrefixByHomeShard(t *testing.T) {
	oldShardNum := ShardNum
	ShardNum = 4
	defer func() { ShardNum = oldShardNum }()

	shardZero := AEROPrefixFromAddress("a000000000000000000000000000000000000000")
	shardOne := AEROPrefixFromAddress("a000000000000000000000000000000000000001")
	if shardZero != "a:0" || shardOne != "a:1" {
		t.Fatalf("group keys = %q and %q, want a:0 and a:1", shardZero, shardOne)
	}
}

func TestNormalizeAEROPrefixRejectsMalformedGroup(t *testing.T) {
	if got := NormalizeAEROPrefix("not-a-group"); got != "" {
		t.Fatalf("NormalizeAEROPrefix() = %q, want empty", got)
	}
}

func TestGroupMigrationRoutesOnlyMatchingHomeShard(t *testing.T) {
	oldShardNum := ShardNum
	oldMap := SnapshotAEROPrefixShardMap()
	ShardNum = 4
	prefixShardMapLock.Lock()
	PrefixShardMap = make(map[string]uint64)
	prefixShardMapLock.Unlock()
	defer func() {
		ShardNum = oldShardNum
		prefixShardMapLock.Lock()
		PrefixShardMap = oldMap
		prefixShardMapLock.Unlock()
	}()

	first := "a000000000000000000000000000000000000000"
	sameGroup := "afffffffffffffffffffffffffffffffffffff00"
	differentHomeShard := "a000000000000000000000000000000000000001"

	if !SetAEROPrefixShard(AEROPrefixFromAddress(first), 2) {
		t.Fatal("failed to set group migration")
	}
	if got, ok := GetAEROPrefixShardForAddress(sameGroup); !ok || got != 2 {
		t.Fatalf("same group routed to (%d, %v), want (2, true)", got, ok)
	}
	if _, ok := GetAEROPrefixShardForAddress(differentHomeShard); ok {
		t.Fatal("migration leaked into the same prefix on another home shard")
	}
}
