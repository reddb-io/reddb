package routing

import (
	"encoding/binary"
	"testing"
)

func TestHashShardKeyToSlotGoldenVectors(t *testing.T) {
	if HashSlotCount != 16384 {
		t.Fatalf("HashSlotCount=%d want 16384", HashSlotCount)
	}
	if len(HashSlotGoldenVectors) != 9 {
		t.Fatalf("golden vector count=%d want 9", len(HashSlotGoldenVectors))
	}
	for _, vec := range HashSlotGoldenVectors {
		got := HashShardKeyToSlot(vec.Key)
		if got != vec.Slot {
			t.Fatalf("key=%q slot=%d want %d", vec.Key, got, vec.Slot)
		}
		rk := HashShardKeyToRangeKey(vec.Key)
		if binary.BigEndian.Uint16(rk[:]) != vec.Slot {
			t.Fatalf("key=%q rangeKey=%x want slot %d", vec.Key, rk, vec.Slot)
		}
	}
}
