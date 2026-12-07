package mergeset

import (
	"bytes"
	"sort"

	"my-tiny-tsdb/encoding"
)

// partSearch 是单个 part 上的只读前向游标，结合 metaindex、indexBlock 与数据块两级二分实现 O(log N) 定位。
type partSearch struct {
	CurrItem []byte
	err      error

	pt             *part
	metaindexIdx   int
	blockHeaders   []blockHeader
	blockHeaderIdx int
	currentBlock   inmemoryBlock
	itemIdx        int
	exhausted      bool
}

func (ps *partSearch) reset(pt *part) {
	ps.CurrItem = nil
	ps.err = nil
	ps.pt = pt
	ps.metaindexIdx = -1
	ps.blockHeaders = nil
	ps.blockHeaderIdx = -1
	ps.currentBlock.reset()
	ps.itemIdx = 0
	ps.exhausted = pt == nil || pt.meta.ItemsCount == 0 || len(pt.metaindex) == 0
}

// Seek 将游标定位到第一条大于等于 key 的记录；若 part 中不存在此类记录则返回 false。
func (ps *partSearch) Seek(key []byte) bool {
	if ps.exhausted || ps.err != nil {
		return false
	}
	if bytes.Compare(key, ps.pt.meta.LastItem) > 0 {
		ps.exhausted = true
		return false
	}
	if bytes.Compare(key, ps.pt.meta.FirstItem) <= 0 {
		if !ps.loadMetaindexRow(0) {
			return false
		}
		if !ps.loadBlockHeader(0) {
			return false
		}
		ps.itemIdx = 0
		ps.CurrItem = ps.currentBlock.itemAt(0)
		return true
	}

	metaIdx := sort.Search(len(ps.pt.metaindex), func(idx int) bool {
		return bytes.Compare(ps.pt.metaindex[idx].firstItem, key) > 0
	}) - 1
	if metaIdx < 0 {
		metaIdx = 0
	}
	if metaIdx != ps.metaindexIdx {
		if !ps.loadMetaindexRow(metaIdx) {
			return false
		}
	}

	bhIdx := sort.Search(len(ps.blockHeaders), func(idx int) bool {
		return bytes.Compare(ps.blockHeaders[idx].firstItem, key) > 0
	}) - 1
	if bhIdx < 0 {
		bhIdx = 0
	}
	if bhIdx != ps.blockHeaderIdx || ps.currentBlock.itemsCount() == 0 {
		if !ps.loadBlockHeader(bhIdx) {
			return false
		}
	}

	itemIdx := sort.Search(ps.currentBlock.itemsCount(), func(idx int) bool {
		return bytes.Compare(ps.currentBlock.itemAt(idx), key) >= 0
	})
	if itemIdx < ps.currentBlock.itemsCount() {
		ps.itemIdx = itemIdx
		ps.CurrItem = ps.currentBlock.itemAt(itemIdx)
		return true
	}
	// 当前块末尾记录仍小于 key 时，顺序推进到下一块的首条记录。
	ps.itemIdx = ps.currentBlock.itemsCount()
	return ps.NextItem()
}

// NextItem 推进到下一条记录，若到达分片末尾或发生读取错误则返回 false。
func (ps *partSearch) NextItem() bool {
	if ps.exhausted || ps.err != nil {
		return false
	}
	if ps.metaindexIdx < 0 {
		return ps.Seek(ps.pt.meta.FirstItem)
	}
	ps.itemIdx++
	if ps.itemIdx < ps.currentBlock.itemsCount() {
		ps.CurrItem = ps.currentBlock.itemAt(ps.itemIdx)
		return true
	}
	if ps.blockHeaderIdx+1 < len(ps.blockHeaders) {
		if !ps.loadBlockHeader(ps.blockHeaderIdx + 1) {
			return false
		}
		ps.itemIdx = 0
		ps.CurrItem = ps.currentBlock.itemAt(0)
		return true
	}
	if ps.metaindexIdx+1 < len(ps.pt.metaindex) {
		if !ps.loadMetaindexRow(ps.metaindexIdx + 1) {
			return false
		}
		if !ps.loadBlockHeader(0) {
			return false
		}
		ps.itemIdx = 0
		ps.CurrItem = ps.currentBlock.itemAt(0)
		return true
	}
	ps.exhausted = true
	ps.CurrItem = nil
	return false
}

func (ps *partSearch) loadMetaindexRow(idx int) bool {
	row := &ps.pt.metaindex[idx]
	compressedIndex, err := ps.pt.readIndexAt(row.indexBlockOffset, row.indexBlockSize)
	if err != nil {
		ps.err = err
		return false
	}
	rawIndex, err := encoding.DecompressZSTD(nil, compressedIndex)
	if err != nil {
		ps.err = err
		return false
	}
	headers := make([]blockHeader, row.blockHeadersCount)
	cursor := rawIndex
	for bhIdx := uint32(0); bhIdx < row.blockHeadersCount; bhIdx++ {
		nextCursor, err := headers[bhIdx].unmarshal(cursor)
		if err != nil {
			ps.err = err
			return false
		}
		cursor = nextCursor
	}
	ps.metaindexIdx = idx
	ps.blockHeaders = headers
	ps.blockHeaderIdx = -1
	ps.currentBlock.reset()
	return true
}

func (ps *partSearch) loadBlockHeader(idx int) bool {
	bh := &ps.blockHeaders[idx]
	compressedItems, err := ps.pt.readItemsAt(bh.itemsBlockOffset, bh.itemsBlockSize)
	if err != nil {
		ps.err = err
		return false
	}
	compressedLens, err := ps.pt.readLensAt(bh.lensBlockOffset, bh.lensBlockSize)
	if err != nil {
		ps.err = err
		return false
	}
	if err := unmarshalSortedBlock(&ps.currentBlock, bh, compressedItems, compressedLens); err != nil {
		ps.err = err
		return false
	}
	ps.blockHeaderIdx = idx
	return true
}
