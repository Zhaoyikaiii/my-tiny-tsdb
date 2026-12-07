package storage

import (
	"fmt"
	"math"

	"my-tiny-tsdb/encoding"
)

const (
	// 对标 VictoriaMetrics：单数据块最多 8192 行，单索引块未压缩上限 64KB。
	maxRowsPerBlock      = 8192
	maxDataIndexBlockSz  = 64 * 1024
	defaultPrecisionBits = 64
)

// rawRow 表示进入列式存储引擎的最小时间序列行。
type rawRow struct {
	TSID      TSID
	Timestamp int64
	Value     float64
}

func compareRawRow(left, right rawRow) int {
	if cmp := left.TSID.Compare(right.TSID); cmp != 0 {
		return cmp
	}
	if left.Timestamp < right.Timestamp {
		return -1
	}
	if left.Timestamp > right.Timestamp {
		return 1
	}
	return 0
}

// blockData 保存单个 TSID 的一个未压缩时间序列列式块。
type blockData struct {
	TSID       TSID
	Timestamps []int64
	Values     []float64
}

func (bd *blockData) reset(tsid TSID) {
	bd.TSID = tsid
	bd.Timestamps = bd.Timestamps[:0]
	bd.Values = bd.Values[:0]
}

func (bd *blockData) rowsCount() int {
	return len(bd.Timestamps)
}

// blockHeader 描述单个已压缩数据块的 TSID、时间边界、首值、压缩算法以及在 timestamps.bin / values.bin 中的位置。
type blockHeader struct {
	TSID                  TSID
	MinTimestamp          int64
	MaxTimestamp          int64
	FirstTimestamp        int64
	FirstValue            int64
	TimestampsBlockOffset uint64
	ValuesBlockOffset     uint64
	TimestampsBlockSize   uint32
	ValuesBlockSize       uint32
	RowsCount             uint32
	TimestampsMarshalType encoding.MarshalType
	ValuesMarshalType     encoding.MarshalType
	PrecisionBits         uint8
}

func (bh *blockHeader) marshal(dst []byte) []byte {
	dst = bh.TSID.Marshal(dst)
	dst = encoding.MarshalInt64(dst, bh.MinTimestamp)
	dst = encoding.MarshalInt64(dst, bh.MaxTimestamp)
	dst = encoding.MarshalInt64(dst, bh.FirstTimestamp)
	dst = encoding.MarshalInt64(dst, bh.FirstValue)
	dst = encoding.MarshalVarUint64(dst, bh.TimestampsBlockOffset)
	dst = encoding.MarshalVarUint64(dst, bh.ValuesBlockOffset)
	dst = encoding.MarshalVarUint64(dst, uint64(bh.TimestampsBlockSize))
	dst = encoding.MarshalVarUint64(dst, uint64(bh.ValuesBlockSize))
	dst = encoding.MarshalVarUint64(dst, uint64(bh.RowsCount))
	dst = append(dst, byte(bh.TimestampsMarshalType), byte(bh.ValuesMarshalType), bh.PrecisionBits)
	return dst
}

func (bh *blockHeader) unmarshal(src []byte) ([]byte, error) {
	const fixedHeaderSize = marshaledTSIDSize + 4*8
	if len(src) < fixedHeaderSize {
		return nil, fmt.Errorf("truncated blockHeader fixed prefix: len=%d", len(src))
	}
	if err := bh.TSID.Unmarshal(src[:marshaledTSIDSize]); err != nil {
		return nil, err
	}
	bh.MinTimestamp = encoding.UnmarshalInt64(src[16:24])
	bh.MaxTimestamp = encoding.UnmarshalInt64(src[24:32])
	bh.FirstTimestamp = encoding.UnmarshalInt64(src[32:40])
	bh.FirstValue = encoding.UnmarshalInt64(src[40:48])
	cursor := src[fixedHeaderSize:]

	tsOffset, cursor, err := encoding.UnmarshalVarUint64(cursor)
	if err != nil {
		return nil, fmt.Errorf("unmarshal TimestampsBlockOffset: %w", err)
	}
	bh.TimestampsBlockOffset = tsOffset

	valOffset, cursor, err := encoding.UnmarshalVarUint64(cursor)
	if err != nil {
		return nil, fmt.Errorf("unmarshal ValuesBlockOffset: %w", err)
	}
	bh.ValuesBlockOffset = valOffset

	tsSize, cursor, err := encoding.UnmarshalVarUint64(cursor)
	if err != nil {
		return nil, fmt.Errorf("unmarshal TimestampsBlockSize: %w", err)
	}
	bh.TimestampsBlockSize = uint32(tsSize)

	valSize, cursor, err := encoding.UnmarshalVarUint64(cursor)
	if err != nil {
		return nil, fmt.Errorf("unmarshal ValuesBlockSize: %w", err)
	}
	bh.ValuesBlockSize = uint32(valSize)

	rowsCount, cursor, err := encoding.UnmarshalVarUint64(cursor)
	if err != nil {
		return nil, fmt.Errorf("unmarshal RowsCount: %w", err)
	}
	bh.RowsCount = uint32(rowsCount)

	if len(cursor) < 3 {
		return nil, fmt.Errorf("truncated blockHeader marshal types: len=%d", len(cursor))
	}
	bh.TimestampsMarshalType = encoding.MarshalType(cursor[0])
	bh.ValuesMarshalType = encoding.MarshalType(cursor[1])
	bh.PrecisionBits = cursor[2]
	return cursor[3:], nil
}

// dataMetaindexRow 是数据分片的顶级稀疏索引，同时记录 TSID 范围与时间戳边界以便四级剪枝。
type dataMetaindexRow struct {
	MinTSID           TSID
	MaxTSID           TSID
	MinTimestamp      int64
	MaxTimestamp      int64
	BlockHeadersCount uint32
	IndexBlockOffset  uint64
	IndexBlockSize    uint32
}

func marshalDataMetaindex(dst []byte, rows []dataMetaindexRow) []byte {
	var raw []byte
	raw = encoding.MarshalVarUint64(raw, uint64(len(rows)))
	for idx := range rows {
		row := &rows[idx]
		raw = row.MinTSID.Marshal(raw)
		raw = row.MaxTSID.Marshal(raw)
		raw = encoding.MarshalInt64(raw, row.MinTimestamp)
		raw = encoding.MarshalInt64(raw, row.MaxTimestamp)
		raw = encoding.MarshalVarUint64(raw, uint64(row.BlockHeadersCount))
		raw = encoding.MarshalVarUint64(raw, row.IndexBlockOffset)
		raw = encoding.MarshalVarUint64(raw, uint64(row.IndexBlockSize))
	}
	return encoding.CompressZSTD(dst, raw)
}

func unmarshalDataMetaindex(src []byte) ([]dataMetaindexRow, error) {
	if len(src) == 0 {
		return nil, nil
	}
	raw, err := encoding.DecompressZSTD(nil, src)
	if err != nil {
		return nil, fmt.Errorf("decompress data metaindex: %w", err)
	}
	count, cursor, err := encoding.UnmarshalVarUint64(raw)
	if err != nil {
		return nil, fmt.Errorf("unmarshal data metaindex count: %w", err)
	}
	rows := make([]dataMetaindexRow, count)
	const fixedRowSize = marshaledTSIDSize*2 + 2*8
	for idx := uint64(0); idx < count; idx++ {
		if len(cursor) < fixedRowSize {
			return nil, fmt.Errorf("truncated data metaindex row %d", idx)
		}
		if err := rows[idx].MinTSID.Unmarshal(cursor[:16]); err != nil {
			return nil, err
		}
		if err := rows[idx].MaxTSID.Unmarshal(cursor[16:32]); err != nil {
			return nil, err
		}
		rows[idx].MinTimestamp = encoding.UnmarshalInt64(cursor[32:40])
		rows[idx].MaxTimestamp = encoding.UnmarshalInt64(cursor[40:48])
		cursor = cursor[fixedRowSize:]

		bhCount, nextCursor, err := encoding.UnmarshalVarUint64(cursor)
		if err != nil {
			return nil, fmt.Errorf("unmarshal data metaindex blockHeadersCount: %w", err)
		}
		rows[idx].BlockHeadersCount = uint32(bhCount)

		offset, nextCursor, err := encoding.UnmarshalVarUint64(nextCursor)
		if err != nil {
			return nil, fmt.Errorf("unmarshal data metaindex indexBlockOffset: %w", err)
		}
		rows[idx].IndexBlockOffset = offset

		size, nextCursor, err := encoding.UnmarshalVarUint64(nextCursor)
		if err != nil {
			return nil, fmt.Errorf("unmarshal data metaindex indexBlockSize: %w", err)
		}
		rows[idx].IndexBlockSize = uint32(size)
		cursor = nextCursor
	}
	if len(cursor) != 0 {
		return nil, fmt.Errorf("unexpected %d trailing bytes in data metaindex", len(cursor))
	}
	return rows, nil
}

// marshalDataBlock 将单个 TSID 的有序采样列分别压缩为时间戳块和数值块。
func marshalDataBlock(bd *blockData, tsOffset, valsOffset uint64, precisionBits uint8) (bh blockHeader, compressedTs, compressedVals []byte) {
	compressedTs, tsMT, firstTs := encoding.MarshalTimestamps(nil, bd.Timestamps, precisionBits)
	compressedVals, valsMT, firstVal := encoding.MarshalValues(nil, bd.Values, precisionBits)

	minTs := int64(math.MaxInt64)
	maxTs := int64(math.MinInt64)
	for _, ts := range bd.Timestamps {
		if ts < minTs {
			minTs = ts
		}
		if ts > maxTs {
			maxTs = ts
		}
	}

	bh = blockHeader{
		TSID:                  bd.TSID,
		MinTimestamp:          minTs,
		MaxTimestamp:          maxTs,
		FirstTimestamp:        firstTs,
		FirstValue:            firstVal,
		TimestampsBlockOffset: tsOffset,
		ValuesBlockOffset:     valsOffset,
		TimestampsBlockSize:   uint32(len(compressedTs)),
		ValuesBlockSize:       uint32(len(compressedVals)),
		RowsCount:             uint32(len(bd.Timestamps)),
		TimestampsMarshalType: tsMT,
		ValuesMarshalType:     valsMT,
		PrecisionBits:         precisionBits,
	}
	return bh, compressedTs, compressedVals
}

// unmarshalDataBlock 解压还原单个数据块中的时间戳列与数值列。
func unmarshalDataBlock(dst *blockData, bh *blockHeader, compressedTs, compressedVals []byte) error {
	dst.reset(bh.TSID)
	count := int(bh.RowsCount)
	timestamps, err := encoding.UnmarshalTimestamps(dst.Timestamps[:0], compressedTs, bh.TimestampsMarshalType, bh.FirstTimestamp, count)
	if err != nil {
		return fmt.Errorf("unmarshal block timestamps: %w", err)
	}
	values, err := encoding.UnmarshalValues(dst.Values[:0], compressedVals, bh.ValuesMarshalType, bh.FirstValue, count)
	if err != nil {
		return fmt.Errorf("unmarshal block values: %w", err)
	}
	dst.Timestamps = timestamps
	dst.Values = values
	return nil
}
