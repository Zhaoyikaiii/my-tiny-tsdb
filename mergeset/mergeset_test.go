package mergeset

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestTableBasicSeekAndDeduplicate(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "indexdb")
	table, err := OpenTable(dir, &TableOptions{FlushInterval: 50 * time.Millisecond})
	if err != nil {
		tb.Fatalf("OpenTable failed: %v", err)
	}
	defer table.Close()

	batch1 := [][]byte{
		[]byte("key/003"),
		[]byte("key/001"),
		[]byte("key/002"),
		[]byte("key/002"),
	}
	batch2 := [][]byte{
		[]byte("key/002"),
		[]byte("key/004"),
		[]byte("key/000"),
	}
	if err := table.AddItems(batch1); err != nil {
		tb.Fatalf("AddItems batch1 failed: %v", err)
	}
	if err := table.AddItems(batch2); err != nil {
		tb.Fatalf("AddItems batch2 failed: %v", err)
	}

	// 写入后立即可查，验证写后即读可见性。
	search, err := table.NewSearch()
	if err != nil {
		tb.Fatalf("NewSearch failed: %v", err)
	}
	defer search.Close()

	search.Seek([]byte("key/001"))
	var got []string
	for search.NextItem() {
		got = append(got, string(search.CurrItem))
	}
	if search.Error() != nil {
		tb.Fatalf("search error: %v", search.Error())
	}
	want := []string{"key/001", "key/002", "key/003", "key/004"}
	if len(got) != len(want) {
		tb.Fatalf("unexpected count: got=%v want=%v", got, want)
	}
	for idx := range want {
		if got[idx] != want[idx] {
			tb.Fatalf("item[%d] mismatch: got=%q want=%q", idx, got[idx], want[idx])
		}
	}

	if !search.FirstItemWithPrefix([]byte("key/002")) || string(search.CurrItem) != "key/002" {
		tb.Fatalf("expected FirstItemWithPrefix hit key/002, got %q", search.CurrItem)
	}
	if search.FirstItemWithPrefix([]byte("key/999")) {
		tb.Fatalf("expected FirstItemWithPrefix miss for key/999, got %q", search.CurrItem)
	}
}

func TestTablePersistReopenAndMerge(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "mergeset")
	table, err := OpenTable(dir, &TableOptions{
		FlushInterval:    20 * time.Millisecond,
		MaxRawItemsBytes: 16 * 1024,
	})
	if err != nil {
		tb.Fatalf("OpenTable failed: %v", err)
	}

	const totalItems = 12000
	for batch := 0; batch < 12; batch++ {
		var items [][]byte
		for idx := 0; idx < 1000; idx++ {
			itemID := batch*1000 + idx
			items = append(items, []byte(fmt.Sprintf("tag\x00host\x00server-%03d\x00%08d", itemID%200, itemID)))
		}
		if err := table.AddItems(items); err != nil {
			tb.Fatalf("AddItems batch %d failed: %v", batch, err)
		}
		if err := table.Flush(); err != nil {
			tb.Fatalf("Flush batch %d failed: %v", batch, err)
		}
	}

	stats := table.Stats()
	if stats.MergedPartsTotal == 0 {
		tb.Fatalf("expected background merges to happen, stats=%+v", stats)
	}
	if err := table.Close(); err != nil {
		tb.Fatalf("Close failed: %v", err)
	}

	reopened, err := OpenTable(dir, nil)
	if err != nil {
		tb.Fatalf("reopen OpenTable failed: %v", err)
	}
	defer reopened.Close()

	search, err := reopened.NewSearch()
	if err != nil {
		tb.Fatalf("NewSearch failed: %v", err)
	}
	defer search.Close()

	search.Seek(nil)
	count := 0
	var prev string
	for search.NextItem() {
		curr := string(search.CurrItem)
		if count > 0 && curr <= prev {
			tb.Fatalf("items not strictly sorted/deduped: %q <= %q", curr, prev)
		}
		prev = curr
		count++
	}
	if search.Error() != nil {
		tb.Fatalf("search error: %v", search.Error())
	}
	if count != totalItems {
		tb.Fatalf("unexpected total items after reopen: got=%d want=%d", count, totalItems)
	}
}

func TestTableConcurrentReadWrite(tb *testing.T) {
	dir := filepath.Join(tb.TempDir(), "concurrent")
	table, err := OpenTable(dir, &TableOptions{
		FlushInterval:    15 * time.Millisecond,
		MaxRawItemsBytes: 4096,
	})
	if err != nil {
		tb.Fatalf("OpenTable failed: %v", err)
	}
	defer table.Close()

	var wg sync.WaitGroup
	for writerID := 0; writerID < 4; writerID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for seq := 0; seq < 200; seq++ {
				item := []byte(fmt.Sprintf("w%02d/seq/%05d", id, seq))
				if err := table.AddItems([][]byte{item}); err != nil {
					tb.Errorf("AddItems failed: %v", err)
					return
				}
			}
		}(writerID)
	}
	for readerID := 0; readerID < 4; readerID++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 30; round++ {
				search, err := table.NewSearch()
				if err != nil {
					tb.Errorf("NewSearch failed: %v", err)
					return
				}
				search.Seek([]byte("w00/"))
				for search.NextItem() {
				}
				if search.Error() != nil {
					tb.Errorf("search error: %v", search.Error())
				}
				search.Close()
				time.Sleep(2 * time.Millisecond)
			}
		}()
	}
	wg.Wait()

	search, err := table.NewSearch()
	if err != nil {
		tb.Fatalf("final NewSearch failed: %v", err)
	}
	defer search.Close()
	search.Seek(nil)
	count := 0
	for search.NextItem() {
		count++
	}
	if count != 800 {
		tb.Fatalf("expected 800 total items, got %d", count)
	}
}
