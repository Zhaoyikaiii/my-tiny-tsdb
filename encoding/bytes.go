package encoding

import (
	"encoding/binary"
	"fmt"
)

// MarshalUint16 将 uint16 按大端序编码并追加到 dst（大端序便于键按字典序排序）。
func MarshalUint16(dst []byte, val uint16) []byte {
	return binary.BigEndian.AppendUint16(dst, val)
}

// UnmarshalUint16 从 src 解码大端序 uint16。
func UnmarshalUint16(src []byte) uint16 {
	return binary.BigEndian.Uint16(src)
}

// MarshalUint32 将 uint32 按大端序编码并追加到 dst。
func MarshalUint32(dst []byte, val uint32) []byte {
	return binary.BigEndian.AppendUint32(dst, val)
}

// UnmarshalUint32 从 src 解码大端序 uint32。
func UnmarshalUint32(src []byte) uint32 {
	return binary.BigEndian.Uint32(src)
}

// MarshalUint64 将 uint64 按大端序编码并追加到 dst。
func MarshalUint64(dst []byte, val uint64) []byte {
	return binary.BigEndian.AppendUint64(dst, val)
}

// UnmarshalUint64 从 src 解码大端序 uint64。
func UnmarshalUint64(src []byte) uint64 {
	return binary.BigEndian.Uint64(src)
}

// MarshalInt16 将 int16 按大端序编码并追加到 dst。
func MarshalInt16(dst []byte, val int16) []byte {
	return binary.BigEndian.AppendUint16(dst, uint16(val))
}

// UnmarshalInt16 从 src 解码大端序 int16。
func UnmarshalInt16(src []byte) int16 {
	return int16(binary.BigEndian.Uint16(src))
}

// MarshalInt64 将 int64 按大端序编码并追加到 dst。
func MarshalInt64(dst []byte, val int64) []byte {
	return binary.BigEndian.AppendUint64(dst, uint64(val))
}

// UnmarshalInt64 从 src 解码大端序 int64。
func UnmarshalInt64(src []byte) int64 {
	return int64(binary.BigEndian.Uint64(src))
}

// MarshalVarUint64 将无符号整数编码为 LEB128 变长整数并追加到 dst。
func MarshalVarUint64(dst []byte, val uint64) []byte {
	return binary.AppendUvarint(dst, val)
}

// UnmarshalVarUint64 从 src 解码无符号变长整数，并返回剩余未读取的切片。
func UnmarshalVarUint64(src []byte) (uint64, []byte, error) {
	val, bytesRead := binary.Uvarint(src)
	if bytesRead <= 0 {
		return 0, nil, fmt.Errorf("invalid varuint64 encoding (code=%d)", bytesRead)
	}
	return val, src[bytesRead:], nil
}

// MarshalVarInt64 先对有符号整数做 ZigZag 映射（将小绝对值负数转为小正数），再做变长编码。
func MarshalVarInt64(dst []byte, val int64) []byte {
	encoded := uint64(val<<1) ^ uint64(val>>63)
	return binary.AppendUvarint(dst, encoded)
}

// UnmarshalVarInt64 解码 ZigZag 变长整数，并返回剩余未读取的切片。
func UnmarshalVarInt64(src []byte) (int64, []byte, error) {
	encoded, bytesRead := binary.Uvarint(src)
	if bytesRead <= 0 {
		return 0, nil, fmt.Errorf("invalid varint64 encoding (code=%d)", bytesRead)
	}
	val := int64(encoded>>1) ^ -int64(encoded&1)
	return val, src[bytesRead:], nil
}

// MarshalBytes 以“变长长度 + 原始字节”格式将 src 追加到 dst。
func MarshalBytes(dst []byte, src []byte) []byte {
	dst = MarshalVarUint64(dst, uint64(len(src)))
	return append(dst, src...)
}

// UnmarshalBytes 读取带长度前缀的字节切片，并返回剩余字节。
func UnmarshalBytes(src []byte) ([]byte, []byte, error) {
	length, tail, err := UnmarshalVarUint64(src)
	if err != nil {
		return nil, nil, err
	}
	if length > uint64(len(tail)) {
		return nil, nil, fmt.Errorf("unexpected EOF reading %d bytes from %d remaining bytes", length, len(tail))
	}
	return tail[:length], tail[length:], nil
}
