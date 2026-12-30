package redwire

import (
	"errors"
	"sync"

	"github.com/klauspost/compress/zstd"
)

var (
	zstdInitOnce sync.Once
	zstdEncoder  *zstd.Encoder
	zstdDecoder  *zstd.Decoder
	zstdInitErr  error
)

var ErrCompressedButNoZstd = errors.New("redwire: COMPRESSED frame but zstd codec unavailable")

func ensureZstd() error {
	zstdInitOnce.Do(func() {
		enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			zstdInitErr = err
			return
		}
		dec, err := zstd.NewReader(nil)
		if err != nil {
			_ = enc.Close()
			zstdInitErr = err
			return
		}
		zstdEncoder = enc
		zstdDecoder = dec
	})
	return zstdInitErr
}

func compressZstd(plain []byte) ([]byte, error) {
	if err := ensureZstd(); err != nil {
		return nil, err
	}
	return zstdEncoder.EncodeAll(plain, nil), nil
}

func decompressZstd(compressed []byte) ([]byte, error) {
	if err := ensureZstd(); err != nil {
		return nil, ErrCompressedButNoZstd
	}
	return zstdDecoder.DecodeAll(compressed, nil)
}
