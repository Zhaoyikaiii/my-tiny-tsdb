package mergeset

import (
	"bytes"
	"container/heap"
)

type searchHeap []*partSearch

func (sh searchHeap) Len() int { return len(sh) }

func (sh searchHeap) Less(left, right int) bool {
	return bytes.Compare(sh[left].CurrItem, sh[right].CurrItem) < 0
}

func (sh searchHeap) Swap(left, right int) {
	sh[left], sh[right] = sh[right], sh[left]
}

func (sh *searchHeap) Push(elem any) {
	*sh = append(*sh, elem.(*partSearch))
}

func (sh *searchHeap) Pop() any {
	old := *sh
	length := len(old)
	item := old[length-1]
	old[length-1] = nil
	*sh = old[:length-1]
	return item
}

// TableSearch 对 Table 内全部活跃 part 提供统一有序、自动去重的跨分片检索游标。
type TableSearch struct {
	CurrItem []byte

	parts        []*partWrapper
	cursors      []partSearch
	heap         searchHeap
	err          error
	hasLast      bool
	lastReturned []byte
}

// NewSearch 创建一个持有当前活跃分片快照的 TableSearch 游标，使用完毕后必须调用 Close 释放引用。
func (tb *Table) NewSearch() (*TableSearch, error) {
	parts, err := tb.getPartsSnapshot()
	if err != nil {
		return nil, err
	}
	ts := &TableSearch{
		parts:   parts,
		cursors: make([]partSearch, len(parts)),
	}
	return ts, nil
}

// Seek 将跨分片最小堆定位到第一条大于等于 key 的记录。
func (ts *TableSearch) Seek(key []byte) {
	ts.CurrItem = nil
	ts.hasLast = false
	ts.lastReturned = ts.lastReturned[:0]
	ts.heap = ts.heap[:0]
	ts.err = nil

	for idx, pw := range ts.parts {
		cursor := &ts.cursors[idx]
		cursor.reset(pw.pt)
		if cursor.Seek(key) {
			ts.heap = append(ts.heap, cursor)
		} else if cursor.err != nil {
			ts.err = cursor.err
			return
		}
	}
	heap.Init(&ts.heap)
}

// NextItem 推进到下一条去重后的记录，读到有效条目返回 true。
func (ts *TableSearch) NextItem() bool {
	if ts.err != nil {
		return false
	}
	for len(ts.heap) > 0 {
		top := heap.Pop(&ts.heap).(*partSearch)
		item := append([]byte(nil), top.CurrItem...)
		if top.NextItem() {
			heap.Push(&ts.heap, top)
		} else if top.err != nil {
			ts.err = top.err
			ts.CurrItem = nil
			return false
		}
		if ts.hasLast && bytes.Equal(item, ts.lastReturned) {
			continue
		}
		ts.lastReturned = append(ts.lastReturned[:0], item...)
		ts.hasLast = true
		ts.CurrItem = ts.lastReturned
		return true
	}
	ts.CurrItem = nil
	return false
}

// FirstItemWithPrefix 定位到第一条以 prefix 开头的记录，命中时将其存入 CurrItem 并返回 true。
func (ts *TableSearch) FirstItemWithPrefix(prefix []byte) bool {
	ts.Seek(prefix)
	if !ts.NextItem() {
		return false
	}
	if !bytes.HasPrefix(ts.CurrItem, prefix) {
		ts.CurrItem = nil
		return false
	}
	return true
}

// Error 返回检索过程中遇到的底层读取或解压错误。
func (ts *TableSearch) Error() error {
	return ts.err
}

// Close 释放游标持有的分片引用计数，允许后台安全清理已被合并淘汰的旧分片。
func (ts *TableSearch) Close() {
	for _, pw := range ts.parts {
		pw.decRef()
	}
	ts.parts = nil
	ts.cursors = nil
	ts.heap = nil
}
