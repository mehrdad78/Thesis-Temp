package utils

import "blockEmulator/params"

func PrefixAwareAddr2Shard(addr string) uint64 {
	if shard, ok := params.GetAEROPrefixShardForAddress(addr); ok {
		return shard
	}
	return uint64(Addr2Shard(Address(addr)))
}
