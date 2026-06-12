package params

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
)

const (
	AEROAddressHexLength     = 40
	AEROGroupPrefixHexLength = 1
)

var prefixShardMapLock sync.RWMutex

func NormalizeAEROPrefix(prefix string) string {
	p := strings.ToLower(strings.TrimSpace(prefix))
	if parts := strings.Split(p, ":"); len(parts) == 2 {
		group := strings.TrimPrefix(parts[0], "0x")
		shard, err := strconv.Atoi(parts[1])
		if err != nil || shard < 0 || shard >= ShardNum || len(group) != AEROGroupPrefixHexLength {
			return ""
		}
		if _, err := strconv.ParseUint(group, 16, 64); err != nil {
			return ""
		}
		return fmt.Sprintf("%s:%d", group, shard)
	}
	return AEROPrefixFromAddress(p)
}

func AEROPrefixFromAddress(addr string) string {
	address := strings.ToLower(strings.TrimSpace(addr))
	address = strings.TrimPrefix(address, "0x")
	if len(address) != AEROAddressHexLength || ShardNum <= 0 {
		return ""
	}
	if _, err := strconv.ParseUint(address[:AEROGroupPrefixHexLength], 16, 64); err != nil {
		return ""
	}

	last8 := address
	if len(last8) > 8 {
		last8 = last8[len(last8)-8:]
	}
	value, err := strconv.ParseUint(last8, 16, 64)
	if err != nil {
		return ""
	}
	homeShard := value % uint64(ShardNum)
	return fmt.Sprintf("%s:%d", address[:AEROGroupPrefixHexLength], homeShard)
}

func GetAEROPrefixShard(prefix string) (uint64, bool) {
	prefix = NormalizeAEROPrefix(prefix)
	if prefix == "" {
		return 0, false
	}
	prefixShardMapLock.RLock()
	defer prefixShardMapLock.RUnlock()
	shard, ok := PrefixShardMap[prefix]
	return shard, ok
}

func GetAEROPrefixShardForAddress(addr string) (uint64, bool) {
	return GetAEROPrefixShard(AEROPrefixFromAddress(addr))
}

func SetAEROPrefixShard(prefix string, shard uint64) bool {
	prefix = NormalizeAEROPrefix(prefix)
	if prefix == "" {
		return false
	}
	prefixShardMapLock.Lock()
	defer prefixShardMapLock.Unlock()
	if PrefixShardMap == nil {
		PrefixShardMap = make(map[string]uint64)
	}
	PrefixShardMap[prefix] = shard
	return true
}

func ApplyAEROMigrations(migs []AEROMigration) int {
	applied := 0
	prefixShardMapLock.Lock()
	defer prefixShardMapLock.Unlock()
	if PrefixShardMap == nil {
		PrefixShardMap = make(map[string]uint64)
	}
	for _, mig := range migs {
		prefix := NormalizeAEROPrefix(mig.Prefix)
		if prefix == "" || mig.From == mig.To {
			continue
		}
		PrefixShardMap[prefix] = uint64(mig.To)
		applied++
	}
	return applied
}

func SnapshotAEROPrefixShardMap() map[string]uint64 {
	prefixShardMapLock.RLock()
	defer prefixShardMapLock.RUnlock()
	out := make(map[string]uint64, len(PrefixShardMap))
	for prefix, shard := range PrefixShardMap {
		out[prefix] = shard
	}
	return out
}
