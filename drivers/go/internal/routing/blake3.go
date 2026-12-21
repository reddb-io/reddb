package routing

import (
	"encoding/binary"
	"math/bits"
)

// HashSlotCount is the canonical cluster hash-slot ring size shared across the
// server and all client drivers (B-118a/d).
const HashSlotCount uint16 = 16384

// HashSlotGoldenVector pairs a shard key with its canonical 16,384-slot index.
type HashSlotGoldenVector struct {
	Key  []byte
	Slot uint16
}

// HashSlotGoldenVectors matches reddb_wire::routing::HASH_SLOT_GOLDEN_VECTORS.
var HashSlotGoldenVectors = []HashSlotGoldenVector{
	{Key: []byte(""), Slot: 8614},
	{Key: []byte("a"), Slot: 9299},
	{Key: []byte("tenant-1"), Slot: 14328},
	{Key: []byte("tenant-2"), Slot: 7800},
	{Key: []byte("user:42"), Slot: 14733},
	{Key: []byte("orders:1001"), Slot: 5554},
	{Key: []byte{0x63, 0x61, 0x66, 0xc3, 0xa9}, Slot: 6232},
	{Key: []byte{0x00, 0x01, 0x02, 0xff}, Slot: 13669},
	{
		Key:  []byte("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef-long"),
		Slot: 7421,
	},
}

var blake3IV = [8]uint32{
	0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
	0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
}

var blake3MsgPermutation = [16]int{2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8}

const (
	blake3ChunkStart uint32 = 1 << 0
	blake3ChunkEnd   uint32 = 1 << 1
	blake3Parent     uint32 = 1 << 2
	blake3Root       uint32 = 1 << 3
	blake3BlockLen          = 64
	blake3ChunkLen          = 1024
)

type blake3Output struct {
	inputCV    [8]uint32
	blockWords [16]uint32
	counter    uint64
	blockLen   uint32
	flags      uint32
}

func blake3G(state *[16]uint32, a, b, c, d int, mx, my uint32) {
	state[a] = state[a] + state[b] + mx
	state[d] = bits.RotateLeft32(state[d]^state[a], -16)
	state[c] = state[c] + state[d]
	state[b] = bits.RotateLeft32(state[b]^state[c], -12)
	state[a] = state[a] + state[b] + my
	state[d] = bits.RotateLeft32(state[d]^state[a], -8)
	state[c] = state[c] + state[d]
	state[b] = bits.RotateLeft32(state[b]^state[c], -7)
}

func blake3Round(state *[16]uint32, m *[16]uint32) {
	blake3G(state, 0, 4, 8, 12, m[0], m[1])
	blake3G(state, 1, 5, 9, 13, m[2], m[3])
	blake3G(state, 2, 6, 10, 14, m[4], m[5])
	blake3G(state, 3, 7, 11, 15, m[6], m[7])
	blake3G(state, 0, 5, 10, 15, m[8], m[9])
	blake3G(state, 1, 6, 11, 12, m[10], m[11])
	blake3G(state, 2, 7, 8, 13, m[12], m[13])
	blake3G(state, 3, 4, 9, 14, m[14], m[15])
}

func blake3Permute(m [16]uint32) [16]uint32 {
	var out [16]uint32
	for i := 0; i < 16; i++ {
		out[i] = m[blake3MsgPermutation[i]]
	}
	return out
}

func blake3Compress(cv [8]uint32, blockWords [16]uint32, counter uint64, blockLen, flags uint32) [16]uint32 {
	state := [16]uint32{
		cv[0], cv[1], cv[2], cv[3],
		cv[4], cv[5], cv[6], cv[7],
		blake3IV[0], blake3IV[1], blake3IV[2], blake3IV[3],
		uint32(counter), uint32(counter >> 32), blockLen, flags,
	}
	m := blockWords
	for r := 0; r < 7; r++ {
		blake3Round(&state, &m)
		if r < 6 {
			m = blake3Permute(m)
		}
	}
	for i := 0; i < 8; i++ {
		state[i] ^= state[i+8]
		state[i+8] ^= cv[i]
	}
	return state
}

func blake3BlockWords(src []byte) [16]uint32 {
	var block [blake3BlockLen]byte
	copy(block[:], src)
	var words [16]uint32
	for i := 0; i < 16; i++ {
		words[i] = binary.LittleEndian.Uint32(block[i*4 : i*4+4])
	}
	return words
}

func (o blake3Output) chainingValue() [8]uint32 {
	state := blake3Compress(o.inputCV, o.blockWords, o.counter, o.blockLen, o.flags)
	var cv [8]uint32
	copy(cv[:], state[:8])
	return cv
}

func (o blake3Output) rootBytes32() [32]byte {
	state := blake3Compress(o.inputCV, o.blockWords, 0, o.blockLen, o.flags|blake3Root)
	var out [32]byte
	for i := 0; i < 8; i++ {
		binary.LittleEndian.PutUint32(out[i*4:i*4+4], state[i])
	}
	return out
}

func blake3ParentOutput(left, right [8]uint32) blake3Output {
	var words [16]uint32
	copy(words[:8], left[:])
	copy(words[8:], right[:])
	return blake3Output{
		inputCV:    blake3IV,
		blockWords: words,
		counter:    0,
		blockLen:   blake3BlockLen,
		flags:      blake3Parent,
	}
}

func blake3ChunkOutput(chunk []byte, counter uint64) blake3Output {
	cv := blake3IV
	if len(chunk) == 0 {
		return blake3Output{
			inputCV:  cv,
			counter:  counter,
			blockLen: 0,
			flags:    blake3ChunkStart | blake3ChunkEnd,
		}
	}
	blocksCompressed := 0
	pos := 0
	for len(chunk)-pos > blake3BlockLen {
		words := blake3BlockWords(chunk[pos : pos+blake3BlockLen])
		var startFlag uint32
		if blocksCompressed == 0 {
			startFlag = blake3ChunkStart
		}
		state := blake3Compress(cv, words, counter, blake3BlockLen, startFlag)
		copy(cv[:], state[:8])
		blocksCompressed++
		pos += blake3BlockLen
	}
	rem := chunk[pos:]
	words := blake3BlockWords(rem)
	var startFlag uint32
	if blocksCompressed == 0 {
		startFlag = blake3ChunkStart
	}
	return blake3Output{
		inputCV:    cv,
		blockWords: words,
		counter:    counter,
		blockLen:   uint32(len(rem)),
		flags:      startFlag | blake3ChunkEnd,
	}
}

// Blake3 computes the standard 32-byte BLAKE3 digest of input without external dependencies.
func Blake3(input []byte) [32]byte {
	if len(input) <= blake3ChunkLen {
		return blake3ChunkOutput(input, 0).rootBytes32()
	}
	var stack [][8]uint32
	var counter uint64
	offset := 0
	for len(input)-offset > blake3ChunkLen {
		cv := blake3ChunkOutput(input[offset:offset+blake3ChunkLen], counter).chainingValue()
		counter++
		offset += blake3ChunkLen
		totalChunks := counter
		for totalChunks&1 == 0 {
			left := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			cv = blake3ParentOutput(left, cv).chainingValue()
			totalChunks >>= 1
		}
		stack = append(stack, cv)
	}
	out := blake3ChunkOutput(input[offset:], counter)
	for len(stack) > 0 {
		left := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		out = blake3ParentOutput(left, out.chainingValue())
	}
	return out.rootBytes32()
}

// HashShardKeyToSlot maps shardKey into 0..16383 identically to
// reddb_wire::routing::hash_shard_key_to_slot:
// u64::from_be_bytes(blake3(shard_key)[..8]) % 16_384.
func HashShardKeyToSlot(shardKey []byte) uint16 {
	digest := Blake3(shardKey)
	prefix := binary.BigEndian.Uint64(digest[:8])
	return uint16(prefix % uint64(HashSlotCount))
}

// HashShardKeyToRangeKey returns the big-endian 2-byte range key for shardKey.
func HashShardKeyToRangeKey(shardKey []byte) [2]byte {
	slot := HashShardKeyToSlot(shardKey)
	return [2]byte{byte(slot >> 8), byte(slot)}
}
