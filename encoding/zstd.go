package encoding

import (
	"sync"

	"github.com/klauspost/compress/zstd"
)

// 通过 sync.Pool 复用 Zstd 编解码器实例，避免高频块压缩场景下重复分配大内存字典缓冲区。
var (
	zstdEncoderPool sync.Pool
	zstdDecoderPool sync.Pool
)

func acquireZstdEncoder() *zstd.Encoder {
	if cached := zstdEncoderPool.Get(); cached != nil {
		return cached.(*zstd.Encoder)
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err != nil {
		panic(err)
	}
	return enc
}

func releaseZstdEncoder(enc *zstd.Encoder) {
	zstdEncoderPool.Put(enc)
}

func acquireZstdDecoder() *zstd.Decoder {
	if cached := zstdDecoderPool.Get(); cached != nil {
		return cached.(*zstd.Decoder)
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		panic(err)
	}
	return dec
}

func releaseZstdDecoder(dec *zstd.Decoder) {
	zstdDecoderPool.Put(dec)
}

// CompressZSTD 使用 Zstandard 压缩 src 并追加到 dst。
func CompressZSTD(dst, src []byte) []byte {
	enc := acquireZstdEncoder()
	out := enc.EncodeAll(src, dst)
	releaseZstdEncoder(enc)
	return out
}

// DecompressZSTD 解压 Zstandard 数据 src 并追加到 dst。
func DecompressZSTD(dst, src []byte) ([]byte, error) {
	dec := acquireZstdDecoder()
	out, err := dec.DecodeAll(src, dst)
	releaseZstdDecoder(dec)
	return out, err
}
