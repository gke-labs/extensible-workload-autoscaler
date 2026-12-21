package store

import (
	"hash/fnv"

	"github.com/gke-labs/extensible-workload-autoscaler/internal/policy"
)

// DefaultNumShards is the number of in-memory virtual shards used when
// persistence is not configured.
const DefaultNumShards uint32 = 64

// VShard maps a policy ID deterministically to a virtual shard index in
// [0, numShards). Changing numShards changes the mapping and is guarded by
// metadata.pb when persistence is enabled.
func VShard(id policy.ID, numShards uint32) uint32 {
	if numShards <= 1 {
		return 0
	}
	h := fnv.New64a()
	h.Write([]byte(id.Cluster))
	h.Write([]byte{0})
	h.Write([]byte(id.Namespace))
	h.Write([]byte{0})
	h.Write([]byte(id.Name))
	return uint32(h.Sum64() % uint64(numShards))
}
