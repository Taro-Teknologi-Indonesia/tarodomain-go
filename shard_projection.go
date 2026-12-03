package tarodomain

import (
	"fmt"
	"hash/fnv"
	"strconv"
)

// ShardKeyFunc returns the key that picks an event's shard, such as the
// account ID it concerns.
type ShardKeyFunc func(event DomainEvent) string

// ShardFor returns the shard of key among count shards: the FNV-1a 32-bit
// hash of the key modulo count (§12.1). count must be positive.
func ShardFor(key string, count int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(count))
}

// ShardName returns the name of a projection's shard: "<name>-shard-<i>".
func ShardName(projection string, shard int) string {
	return projection + "-shard-" + strconv.Itoa(shard)
}

// NewShardProjection splits a projection into shards handlers, one per shard,
// to subscribe side by side. The handler of shard i is named
// ShardName(name, i), handles only the events whose key falls in its shard,
// and marks them under the projection's name with the shard's name as
// instance (§12.3). Events of other shards are ignored without a mark. Every
// handler calls the same projection.
//
// Fewer than one shard or a nil key is INVALID_CONFIGURATION, as is anything
// NewProjectionHandler refuses. A ProjectionInstancer's InstanceID is not
// used: the shard is the instance.
func NewShardProjection(p Projection, processed ProcessedEventStore, shards int, key ShardKeyFunc, opts ...ProjectionOption) ([]*ProjectionHandler, error) {
	if shards < 1 {
		return nil, NewError(CodeInvalidConfiguration, fmt.Sprintf("a sharded projection needs at least one shard, not %d", shards)).
			WithContext("shards", shards)
	}
	if key == nil {
		return nil, NewError(CodeInvalidConfiguration, "a sharded projection needs a shard key")
	}
	handlers := make([]*ProjectionHandler, shards)
	for i := range shards {
		h, err := newProjectionHandler(p, processed, opts)
		if err != nil {
			return nil, err
		}
		shard, shardName := i, ShardName(h.markName, i)
		h.name = shardName
		h.instance = func(DomainEvent) string { return shardName }
		h.accepts = func(e DomainEvent) bool { return ShardFor(key(e), shards) == shard }
		handlers[i] = h
	}
	return handlers, nil
}
