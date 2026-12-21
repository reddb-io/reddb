/**
 * Pure-JS zero-dependency BLAKE3 implementation and canonical 16,384-slot
 * hash-slot mapper (`B-118d`).
 *
 * Imports zero `node:` built-ins so it stays 100% browser-portable.
 * Byte-for-byte identical to `reddb_wire::routing::hash_shard_key_to_slot`.
 */

export const HASH_SLOT_COUNT = 16384

const IV = new Uint32Array([
  0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
  0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
])

const MSG_PERMUTATION = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8]

const CHUNK_START = 1 << 0
const CHUNK_END = 1 << 1
const PARENT = 1 << 2
const ROOT = 1 << 3

const BLOCK_LEN = 64
const CHUNK_LEN = 1024

const encoder = new TextEncoder()

function rotr32(x, n) {
  return ((x >>> n) | (x << (32 - n))) >>> 0
}

function g(state, a, b, c, d, mx, my) {
  state[a] = (state[a] + state[b] + mx) >>> 0
  state[d] = rotr32(state[d] ^ state[a], 16)
  state[c] = (state[c] + state[d]) >>> 0
  state[b] = rotr32(state[b] ^ state[c], 12)
  state[a] = (state[a] + state[b] + my) >>> 0
  state[d] = rotr32(state[d] ^ state[a], 8)
  state[c] = (state[c] + state[d]) >>> 0
  state[b] = rotr32(state[b] ^ state[c], 7)
}

function round(state, m) {
  // Columns
  g(state, 0, 4, 8, 12, m[0], m[1])
  g(state, 1, 5, 9, 13, m[2], m[3])
  g(state, 2, 6, 10, 14, m[4], m[5])
  g(state, 3, 7, 11, 15, m[6], m[7])
  // Diagonals
  g(state, 0, 5, 10, 15, m[8], m[9])
  g(state, 1, 6, 11, 12, m[10], m[11])
  g(state, 2, 7, 8, 13, m[12], m[13])
  g(state, 3, 4, 9, 14, m[14], m[15])
}

function permute(m) {
  const permuted = new Uint32Array(16)
  for (let i = 0; i < 16; i++) {
    permuted[i] = m[MSG_PERMUTATION[i]]
  }
  return permuted
}

function compress(cv, blockWords, counterLow, counterHigh, blockLen, flags) {
  const state = new Uint32Array([
    cv[0], cv[1], cv[2], cv[3],
    cv[4], cv[5], cv[6], cv[7],
    IV[0], IV[1], IV[2], IV[3],
    counterLow >>> 0, counterHigh >>> 0, blockLen >>> 0, flags >>> 0,
  ])
  let m = blockWords
  for (let r = 0; r < 7; r++) {
    round(state, m)
    if (r < 6) m = permute(m)
  }
  for (let i = 0; i < 8; i++) {
    state[i] = (state[i] ^ state[i + 8]) >>> 0
    state[i + 8] = (state[i + 8] ^ cv[i]) >>> 0
  }
  return state
}

function bytesToWords(bytes, offset, len) {
  const block = new Uint8Array(BLOCK_LEN)
  if (len > 0) block.set(bytes.subarray(offset, offset + len), 0)
  const words = new Uint32Array(16)
  const view = new DataView(block.buffer)
  for (let i = 0; i < 16; i++) {
    words[i] = view.getUint32(i * 4, true)
  }
  return words
}

function wordsToBytes32(words) {
  const out = new Uint8Array(32)
  const view = new DataView(out.buffer)
  for (let i = 0; i < 8; i++) {
    view.setUint32(i * 4, words[i], true)
  }
  return out
}

function parentOutput(leftCv, rightCv) {
  const blockWords = new Uint32Array(16)
  blockWords.set(leftCv, 0)
  blockWords.set(rightCv, 8)
  return {
    inputCv: IV,
    blockWords,
    counterLow: 0,
    counterHigh: 0,
    blockLen: BLOCK_LEN,
    flags: PARENT,
  }
}

function chainingValue(output) {
  return compress(
    output.inputCv,
    output.blockWords,
    output.counterLow,
    output.counterHigh,
    output.blockLen,
    output.flags,
  ).subarray(0, 8)
}

function rootBytes32(output) {
  const words = compress(
    output.inputCv,
    output.blockWords,
    0,
    0,
    output.blockLen,
    output.flags | ROOT,
  )
  return wordsToBytes32(words)
}

function chunkOutput(input, chunkOffset, chunkLen, chunkCounter) {
  const counterLow = Number(chunkCounter & 0xffffffffn)
  const counterHigh = Number((chunkCounter >> 32n) & 0xffffffffn)
  let cv = IV.slice()
  let blocksCompressed = 0
  let pos = 0

  if (chunkLen === 0) {
    return {
      inputCv: cv,
      blockWords: new Uint32Array(16),
      counterLow,
      counterHigh,
      blockLen: 0,
      flags: CHUNK_START | CHUNK_END,
    }
  }

  while (chunkLen - pos > BLOCK_LEN) {
    const blockWords = bytesToWords(input, chunkOffset + pos, BLOCK_LEN)
    const startFlag = blocksCompressed === 0 ? CHUNK_START : 0
    cv = compress(cv, blockWords, counterLow, counterHigh, BLOCK_LEN, startFlag).subarray(0, 8)
    blocksCompressed++
    pos += BLOCK_LEN
  }

  const remaining = chunkLen - pos
  const blockWords = bytesToWords(input, chunkOffset + pos, remaining)
  const startFlag = blocksCompressed === 0 ? CHUNK_START : 0
  return {
    inputCv: cv,
    blockWords,
    counterLow,
    counterHigh,
    blockLen: remaining,
    flags: startFlag | CHUNK_END,
  }
}

/**
 * Compute the 32-byte BLAKE3 hash of `input` (`Uint8Array` or UTF-8 string).
 * @param {Uint8Array | string} input
 * @returns {Uint8Array}
 */
export function blake3(input) {
  const bytes = typeof input === 'string'
    ? encoder.encode(input)
    : (input instanceof Uint8Array ? input : new Uint8Array(input))

  if (bytes.length <= CHUNK_LEN) {
    return rootBytes32(chunkOutput(bytes, 0, bytes.length, 0n))
  }

  const cvStack = []
  let chunkCounter = 0n
  let offset = 0

  while (bytes.length - offset > CHUNK_LEN) {
    let cv = chainingValue(chunkOutput(bytes, offset, CHUNK_LEN, chunkCounter))
    chunkCounter++
    offset += CHUNK_LEN
    let totalChunks = chunkCounter
    while ((totalChunks & 1n) === 0n) {
      const left = cvStack.pop()
      cv = chainingValue(parentOutput(left, cv))
      totalChunks >>= 1n
    }
    cvStack.push(cv)
  }

  let output = chunkOutput(bytes, offset, bytes.length - offset, chunkCounter)
  while (cvStack.length > 0) {
    const left = cvStack.pop()
    output = parentOutput(left, chainingValue(output))
  }
  return rootBytes32(output)
}

/**
 * Canonical 16,384-slot BLAKE3 hash-slot mapping matching
 * `reddb_wire::routing::hash_shard_key_to_slot`:
 * `u64::from_be_bytes(blake3(shard_key)[..8]) % 16_384`.
 *
 * @param {Uint8Array | string} shardKey
 * @returns {number} Integer in `0..16383`.
 */
export function hashShardKeyToSlot(shardKey) {
  const digest = blake3(shardKey)
  // Since 16384 = 2^14, big-endian uint64(digest[0..8]) % 16384 equals
  // ((digest[6] << 8) | digest[7]) & 0x3fff.
  return ((digest[6] << 8) | digest[7]) & (HASH_SLOT_COUNT - 1)
}

/**
 * Big-endian 2-byte range key matching `reddb_wire::routing::hash_shard_key_to_range_key`.
 *
 * @param {Uint8Array | string} shardKey
 * @returns {Uint8Array}
 */
export function hashShardKeyToRangeKey(shardKey) {
  const slot = hashShardKeyToSlot(shardKey)
  return Uint8Array.from([(slot >>> 8) & 0xff, slot & 0xff])
}

/**
 * Canonical cross-language golden vectors matching
 * `reddb_wire::routing::HASH_SLOT_GOLDEN_VECTORS`.
 */
export const HASH_SLOT_GOLDEN_VECTORS = Object.freeze([
  [new Uint8Array([]), 8614],
  [encoder.encode('a'), 9299],
  [encoder.encode('tenant-1'), 14328],
  [encoder.encode('tenant-2'), 7800],
  [encoder.encode('user:42'), 14733],
  [encoder.encode('orders:1001'), 5554],
  [Uint8Array.from([0x63, 0x61, 0x66, 0xc3, 0xa9]), 6232],
  [Uint8Array.from([0x00, 0x01, 0x02, 0xff]), 13669],
  [
    encoder.encode(
      '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef-long',
    ),
    7421,
  ],
])
