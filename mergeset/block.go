package mergeset

import (
	"bytes"
	"fmt"
	"sort"

	"my-tiny-tsdb/encoding"
)

const (
	// 对标 VictoriaMetrics mergeset：单个未压缩数据块上限 64KB，单个索引块上限 64KB。
	maxUncompressedBlockSize = 64 * 1024
	maxIndexBlockSize        = 64 * 1024
)

type itemSpan struct {
	start uint32
	end   uint32
}

// inmemoryBlock 在内存中收集并排序有序字节条目，然后压缩写入 part 的数据文件。
type inmemoryBlock struct {
	data  []byte
	spans []itemSpan
}

func (ib *inmemoryBlock) reset() {
	ib.data = ib.data[:0]
	ib.spans = ib.spans[:0]
}

func (ib *inmemoryBlock) add(item []byte) bool {
	if len(ib.spans) > 0 && len(ib.data)+len(item) > maxUncompressedBlockSize {
		return false
	}
	start := uint32(len(ib.data))
	ib.data = append(ib.data, item...)
	end := uint32(len(ib.data))
	ib.spans = append(ib.spans, itemSpan{start: start, end: end})
	return true
}

func (ib *inmemoryBlock) itemAt(idx int) []byte {
	span := ib.spans[idx]
	return ib.data[span.start:span.end]
}

func (ib *inmemoryBlock) itemsCount() int {
	return len(ib.spans)
}

// sortAndDeduplicate 按字典序排序条目并原地去重，避免重复索引键浪费存储空间。
func (ib *inmemoryBlock) sortAndDeduplicate() {
	if len(ib.spans) <= 1 {
		return
	}
	isSorted := true
	for idx := 1; idx < len(ib.spans); idx++ {
		if bytes.Compare(ib.itemAt(idx-1), ib.itemAt(idx)) > 0 {
			isSorted = false
			break
		}
	}
	if !isSorted {
		sort.Slice(ib.spans, func(left, right int) bool {
			return bytes.Compare(ib.itemAt(left), ib.itemAt(right)) < 0
		})
	}
	writeIdx := 1
	for readIdx := 1; readIdx < len(ib.spans); readIdx++ {
		if !bytes.Equal(ib.itemAt(writeIdx-1), ib.itemAt(readIdx)) {
			ib.spans[writeIdx] = ib.spans[readIdx]
			writeIdx++
		}
	}
	ib.spans = ib.spans[:writeIdx]
}

// blockHeader 描述一个已压缩数据块的元信息、共同前缀及在 items.bin / lens.bin 中的偏移。
type blockHeader struct {
	commonPrefix     []byte
	firstItem        []byte
	itemsCount       uint32
	itemsBlockOffset uint64
	itemsBlockSize   uint32
	lensBlockOffset  uint64
	lensBlockSize    uint32
}

func (bh *blockHeader) marshal(dst []byte) []byte {
	dst = encoding.MarshalBytes(dst, bh.commonPrefix)
	dst = encoding.MarshalBytes(dst, bh.firstItem)
	dst = encoding.MarshalVarUint64(dst, uint64(bh.itemsCount))
	dst = encoding.MarshalVarUint64(dst, bh.itemsBlockOffset)
	dst = encoding.MarshalVarUint64(dst, uint64(bh.itemsBlockSize))
	dst = encoding.MarshalVarUint64(dst, bh.lensBlockOffset)
	dst = encoding.MarshalVarUint64(dst, uint64(bh.lensBlockSize))
	return dst
}

func (bh *blockHeader) unmarshal(src []byte) ([]byte, error) {
	prefix, tail, err := encoding.UnmarshalBytes(src)
	if err != nil {
		return nil, fmt.Errorf("unmarshal block commonPrefix: %w", err)
	}
	bh.commonPrefix = append(bh.commonPrefix[:0], prefix...)

	firstItem, tail, err := encoding.UnmarshalBytes(tail)
	if err != nil {
		return nil, fmt.Errorf("unmarshal block firstItem: %w", err)
	}
	bh.firstItem = append(bh.firstItem[:0], firstItem...)

	itemsCount, tail, err := encoding.UnmarshalVarUint64(tail)
	if err != nil {
		return nil, fmt.Errorf("unmarshal block itemsCount: %w", err)
	}
	bh.itemsCount = uint32(itemsCount)

	itemsOffset, tail, err := encoding.UnmarshalVarUint64(tail)
	if err != nil {
		return nil, fmt.Errorf("unmarshal block itemsBlockOffset: %w", err)
	}
	bh.itemsBlockOffset = itemsOffset

	itemsSize, tail, err := encoding.UnmarshalVarUint64(tail)
	if err != nil {
		return nil, fmt.Errorf("unmarshal block itemsBlockSize: %w", err)
	}
	bh.itemsBlockSize = uint32(itemsSize)

	lensOffset, tail, err := encoding.UnmarshalVarUint64(tail)
	if err != nil {
		return nil, fmt.Errorf("unmarshal block lensBlockOffset: %w", err)
	}
	bh.lensBlockOffset = lensOffset

	lensSize, tail, err := encoding.UnmarshalVarUint64(tail)
	if err != nil {
		return nil, fmt.Errorf("unmarshal block lensBlockSize: %w", err)
	}
	bh.lensBlockSize = uint32(lensSize)
	return tail, nil
}

// metaindexRow 是顶级稀疏索引项，将键空间定位到具体的 index.bin 压缩块。
type metaindexRow struct {
	firstItem         []byte
	blockHeadersCount uint32
	indexBlockOffset  uint64
	indexBlockSize    uint32
}

func marshalMetaindexRows(dst []byte, rows []metaindexRow) []byte {
	var raw []byte
	raw = encoding.MarshalVarUint64(raw, uint64(len(rows)))
	for idx := range rows {
		row := &rows[idx]
		raw = encoding.MarshalBytes(raw, row.firstItem)
		raw = encoding.MarshalVarUint64(raw, uint64(row.blockHeadersCount))
		raw = encoding.MarshalVarUint64(raw, row.indexBlockOffset)
		raw = encoding.MarshalVarUint64(raw, uint64(row.indexBlockSize))
	}
	return encoding.CompressZSTD(dst, raw)
}

func unmarshalMetaindexRows(src []byte) ([]metaindexRow, error) {
	if len(src) == 0 {
		return nil, nil
	}
	raw, err := encoding.DecompressZSTD(nil, src)
	if err != nil {
		return nil, fmt.Errorf("decompress metaindex: %w", err)
	}
	count, cursor, err := encoding.UnmarshalVarUint64(raw)
	if err != nil {
		return nil, fmt.Errorf("unmarshal metaindex count: %w", err)
	}
	rows := make([]metaindexRow, count)
	for idx := uint64(0); idx < count; idx++ {
		firstItem, tail, err := encoding.UnmarshalBytes(cursor)
		if err != nil {
			return nil, fmt.Errorf("unmarshal metaindex firstItem: %w", err)
		}
		rows[idx].firstItem = append([]byte(nil), firstItem...)

		bhCount, tail, err := encoding.UnmarshalVarUint64(tail)
		if err != nil {
			return nil, fmt.Errorf("unmarshal metaindex blockHeadersCount: %w", err)
		}
		rows[idx].blockHeadersCount = uint32(bhCount)

		offset, tail, err := encoding.UnmarshalVarUint64(tail)
		if err != nil {
			return nil, fmt.Errorf("unmarshal metaindex indexBlockOffset: %w", err)
		}
		rows[idx].indexBlockOffset = offset

		size, tail, err := encoding.UnmarshalVarUint64(tail)
		if err != nil {
			return nil, fmt.Errorf("unmarshal metaindex indexBlockSize: %w", err)
		}
		rows[idx].indexBlockSize = uint32(size)
		cursor = tail
	}
	if len(cursor) != 0 {
		return nil, fmt.Errorf("unexpected %d trailing bytes in metaindex", len(cursor))
	}
	return rows, nil
}

// marshalSortedBlock 利用有序键的“块公共前缀 + 相邻项增量前缀”压缩数据块并分别输出 items 与 lens 压缩块。
func marshalSortedBlock(ib *inmemoryBlock, itemsOffset, lensOffset uint64) (bh blockHeader, compressedItems, compressedLens []byte) {
	count := ib.itemsCount()
	firstItem := ib.itemAt(0)
	lastItem := ib.itemAt(count - 1)
	commonPrefix := findCommonPrefix(firstItem, lastItem)

	bh.commonPrefix = append([]byte(nil), commonPrefix...)
	bh.firstItem = append([]byte(nil), firstItem...)
	bh.itemsCount = uint32(count)
	bh.itemsBlockOffset = itemsOffset
	bh.lensBlockOffset = lensOffset

	var itemsRaw []byte
	var lensRaw []byte
	prefixLen := len(commonPrefix)
	var prevSuffix []byte
	for idx := 0; idx < count; idx++ {
		suffix := ib.itemAt(idx)[prefixLen:]
		shared := len(findCommonPrefix(prevSuffix, suffix))
		deltaSuffix := suffix[shared:]
		lensRaw = encoding.MarshalVarUint64(lensRaw, uint64(shared))
		lensRaw = encoding.MarshalVarUint64(lensRaw, uint64(len(deltaSuffix)))
		itemsRaw = append(itemsRaw, deltaSuffix...)
		prevSuffix = suffix
	}
	compressedItems = encoding.CompressZSTD(nil, itemsRaw)
	compressedLens = encoding.CompressZSTD(nil, lensRaw)
	bh.itemsBlockSize = uint32(len(compressedItems))
	bh.lensBlockSize = uint32(len(compressedLens))
	return bh, compressedItems, compressedLens
}

// unmarshalSortedBlock 解压数据块中的条目的有序切片，写入 dstBlock 以便检索或归并。
func unmarshalSortedBlock(dst *inmemoryBlock, bh *blockHeader, compressedItems, compressedLens []byte) error {
	dst.reset()
	itemsRaw, err := encoding.DecompressZSTD(nil, compressedItems)
	if err != nil {
		return fmt.Errorf("decompress block items: %w", err)
	}
	lensRaw, err := encoding.DecompressZSTD(nil, compressedLens)
	if err != nil {
		return fmt.Errorf("decompress block lens: %w", err)
	}
	itemsCursor := itemsRaw
	lensCursor := lensRaw
	var prevItem []byte
	prevItem = append(prevItem, bh.commonPrefix...)
	prefixLen := len(bh.commonPrefix)

	for idx := uint32(0); idx < bh.itemsCount; idx++ {
		shared, nextLens, err := encoding.UnmarshalVarUint64(lensCursor)
		if err != nil {
			return fmt.Errorf("unmarshal item shared prefix len: %w", err)
		}
		deltaLen, nextLens, err := encoding.UnmarshalVarUint64(nextLens)
		if err != nil {
			return fmt.Errorf("unmarshal item delta len: %w", err)
		}
		lensCursor = nextLens

		if uint64(prefixLen)+shared > uint64(len(prevItem)) {
			return fmt.Errorf("corrupted shared prefix length %d > %d", uint64(prefixLen)+shared, len(prevItem))
		}
		if deltaLen > uint64(len(itemsCursor)) {
			return fmt.Errorf("corrupted item delta length %d > %d", deltaLen, len(itemsCursor))
		}
		start := uint32(len(dst.data))
		dst.data = append(dst.data, prevItem[:uint64(prefixLen)+shared]...)
		dst.data = append(dst.data, itemsCursor[:deltaLen]...)
		end := uint32(len(dst.data))
		dst.spans = append(dst.spans, itemSpan{start: start, end: end})
		prevItem = dst.data[start:end]
		itemsCursor = itemsCursor[deltaLen:]
	}
	if len(itemsCursor) != 0 || len(lensCursor) != 0 {
		return fmt.Errorf("trailing bytes after block decode: items=%d lens=%d", len(itemsCursor), len(lensCursor))
	}
	return nil
}

func findCommonPrefix(left, right []byte) []byte {
	limit := len(left)
	if len(right) < limit {
		limit = len(right)
	}
	idx := 0
	for idx < limit && left[idx] == right[idx] {
		idx++
	}
	return left[:idx]
}
