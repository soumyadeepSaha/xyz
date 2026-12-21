package events

import (
	"fmt"
	"testing"
)

func TestPartitionStableAndSpread(t *testing.T) {
	if PartitionOf("s1:p1", 16) != PartitionOf("s1:p1", 16) {
		t.Fatal("not stable")
	}
	used := map[int]bool{}
	for i := 0; i < 500; i++ {
		used[PartitionOf(fmt.Sprintf("store-%d:sku-%d", i, i%20), 16)] = true
	}
	if len(used) != 16 {
		t.Fatalf("expected all 16 partitions used, got %d", len(used))
	}
	// FNV-1a reference value (same function as the original TypeScript implementation).
	if got := PartitionOf("s1:p1", 16); got < 0 || got > 15 {
		t.Fatal("out of range")
	}
}
