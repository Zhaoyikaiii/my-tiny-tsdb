package mergeset

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"

	"my-tiny-tsdb/encoding"
	"my-tiny-tsdb/fsutil"
)

const (
	metaindexFilename = "metaindex.bin"
	indexFilename     = "index.bin"
	itemsFilename     = "items.bin"
	lensFilename      = "lens.bin"
	metadataFilename  = "metadata.json"
)

// partMetadata 记录 part 的统计摘要与起止键边界。
type partMetadata struct {
	ItemsCount  uint64 `json:"itemsCount"`
	BlocksCount uint64 `json:"blocksCount"`
	FirstItem   []byte `json:"firstItem"`
	LastItem    []byte `json:"lastItem"`
}

// part 表示 mergeset 中的一个不可变有序分片，既可以是纯内存分片，也可以是落盘目录分片。
type part struct {
	path      string
	meta      partMetadata
	metaindex []metaindexRow
	size      uint64

	inMemory bool
	indexBuf []byte
	itemsBuf []byte
	lensBuf  []byte

	indexFile *os.File
	itemsFile *os.File
	lensFile  *os.File
}

func (pt *part) readIndexAt(offset uint64, size uint32) ([]byte, error) {
	return pt.readChunk(pt.indexBuf, pt.indexFile, offset, size)
}

func (pt *part) readItemsAt(offset uint64, size uint32) ([]byte, error) {
	return pt.readChunk(pt.itemsBuf, pt.itemsFile, offset, size)
}

func (pt *part) readLensAt(offset uint64, size uint32) ([]byte, error) {
	return pt.readChunk(pt.lensBuf, pt.lensFile, offset, size)
}

func (pt *part) readChunk(memBuf []byte, file *os.File, offset uint64, size uint32) ([]byte, error) {
	end := offset + uint64(size)
	if pt.inMemory {
		if end > uint64(len(memBuf)) {
			return nil, fmt.Errorf("in-memory read out of bounds: offset=%d size=%d len=%d", offset, size, len(memBuf))
		}
		return memBuf[offset:end], nil
	}
	buf := make([]byte, size)
	bytesRead, err := file.ReadAt(buf, int64(offset))
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if uint32(bytesRead) != size {
		return nil, fmt.Errorf("short readAt in %q: got=%d want=%d", pt.path, bytesRead, size)
	}
	return buf, nil
}

func (pt *part) close() error {
	if pt.inMemory {
		return nil
	}
	var errs []error
	if pt.indexFile != nil {
		errs = append(errs, pt.indexFile.Close())
		pt.indexFile = nil
	}
	if pt.itemsFile != nil {
		errs = append(errs, pt.itemsFile.Close())
		pt.itemsFile = nil
	}
	if pt.lensFile != nil {
		errs = append(errs, pt.lensFile.Close())
		pt.lensFile = nil
	}
	return errors.Join(errs...)
}

// partWrapper 为 part 增加引用计数和延迟删除标记，确保后台合并淘汰旧分片时正在执行的查询安全完成。
type partWrapper struct {
	pt            *part
	refCount      atomic.Int32
	mustBeDeleted atomic.Bool
	isInMerge     bool
}

func newPartWrapper(pt *part) *partWrapper {
	pw := &partWrapper{pt: pt}
	pw.refCount.Store(1)
	return pw
}

func (pw *partWrapper) incRef() {
	pw.refCount.Add(1)
}

func (pw *partWrapper) decRef() {
	if pw.refCount.Add(-1) != 0 {
		return
	}
	_ = pw.pt.close()
	if pw.mustBeDeleted.Load() && !pw.pt.inMemory && pw.pt.path != "" {
		_ = fsutil.RemoveDirAtomically(pw.pt.path)
	}
}

// openDiskPart 从磁盘目录加载一个已落盘的不可变 part。
func openDiskPart(path string) (*part, error) {
	metaBytes, err := os.ReadFile(filepath.Join(path, metadataFilename))
	if err != nil {
		return nil, fmt.Errorf("read metadata for %q: %w", path, err)
	}
	var meta partMetadata
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return nil, fmt.Errorf("decode metadata for %q: %w", path, err)
	}
	metaindexBytes, err := os.ReadFile(filepath.Join(path, metaindexFilename))
	if err != nil {
		return nil, fmt.Errorf("read metaindex for %q: %w", path, err)
	}
	metaindex, err := unmarshalMetaindexRows(metaindexBytes)
	if err != nil {
		return nil, fmt.Errorf("decode metaindex for %q: %w", path, err)
	}
	indexFile, err := os.Open(filepath.Join(path, indexFilename))
	if err != nil {
		return nil, fmt.Errorf("open index for %q: %w", path, err)
	}
	itemsFile, err := os.Open(filepath.Join(path, itemsFilename))
	if err != nil {
		_ = indexFile.Close()
		return nil, fmt.Errorf("open items for %q: %w", path, err)
	}
	lensFile, err := os.Open(filepath.Join(path, lensFilename))
	if err != nil {
		_ = indexFile.Close()
		_ = itemsFile.Close()
		return nil, fmt.Errorf("open lens for %q: %w", path, err)
	}

	var totalSize uint64
	for _, file := range []*os.File{indexFile, itemsFile, lensFile} {
		if stat, statErr := file.Stat(); statErr == nil {
			totalSize += uint64(stat.Size())
		}
	}
	totalSize += uint64(len(metaindexBytes) + len(metaBytes))

	return &part{
		path:      path,
		meta:      meta,
		metaindex: metaindex,
		size:      totalSize,
		indexFile: indexFile,
		itemsFile: itemsFile,
		lensFile:  lensFile,
	}, nil
}

// partStreamWriter 流式接收已排序且去重的条目，切分为 64KB 压缩块并写入磁盘或内存缓冲。
type partStreamWriter struct {
	currentBlock inmemoryBlock
	lastItem     []byte
	hasLastItem  bool

	meta            partMetadata
	metaindex       []metaindexRow
	indexBlockRaw   []byte
	indexBlockCount uint32
	indexFirstItem  []byte

	indexWriter io.Writer
	itemsWriter io.Writer
	lensWriter  io.Writer
	indexOffset uint64
	itemsOffset uint64
	lensOffset  uint64
}

func newPartStreamWriter(indexWriter, itemsWriter, lensWriter io.Writer) *partStreamWriter {
	return &partStreamWriter{
		indexWriter: indexWriter,
		itemsWriter: itemsWriter,
		lensWriter:  lensWriter,
	}
}

// writeItem 接收一条字典序不小于上一条的键；若与上一条完全重复则自动跳过。
func (pw *partStreamWriter) writeItem(item []byte) error {
	if pw.hasLastItem {
		cmp := bytes.Compare(item, pw.lastItem)
		if cmp < 0 {
			return fmt.Errorf("items out of order during part write")
		}
		if cmp == 0 {
			return nil
		}
	} else {
		pw.meta.FirstItem = append([]byte(nil), item...)
		pw.hasLastItem = true
	}
	pw.lastItem = append(pw.lastItem[:0], item...)
	pw.meta.ItemsCount++

	if !pw.currentBlock.add(item) {
		if err := pw.flushCurrentBlock(); err != nil {
			return err
		}
		pw.currentBlock.add(item)
	}
	return nil
}

func (pw *partStreamWriter) flushCurrentBlock() error {
	if pw.currentBlock.itemsCount() == 0 {
		return nil
	}
	bh, compressedItems, compressedLens := marshalSortedBlock(&pw.currentBlock, pw.itemsOffset, pw.lensOffset)
	if _, err := pw.itemsWriter.Write(compressedItems); err != nil {
		return err
	}
	if _, err := pw.lensWriter.Write(compressedLens); err != nil {
		return err
	}
	pw.itemsOffset += uint64(len(compressedItems))
	pw.lensOffset += uint64(len(compressedLens))
	pw.meta.BlocksCount++

	if pw.indexBlockCount == 0 {
		pw.indexFirstItem = append(pw.indexFirstItem[:0], bh.firstItem...)
	}
	pw.indexBlockRaw = bh.marshal(pw.indexBlockRaw)
	pw.indexBlockCount++
	if len(pw.indexBlockRaw) >= maxIndexBlockSize {
		if err := pw.flushIndexBlock(); err != nil {
			return err
		}
	}
	pw.currentBlock.reset()
	return nil
}

func (pw *partStreamWriter) flushIndexBlock() error {
	if pw.indexBlockCount == 0 {
		return nil
	}
	compressedIndex := encoding.CompressZSTD(nil, pw.indexBlockRaw)
	if _, err := pw.indexWriter.Write(compressedIndex); err != nil {
		return err
	}
	pw.metaindex = append(pw.metaindex, metaindexRow{
		firstItem:         append([]byte(nil), pw.indexFirstItem...),
		blockHeadersCount: pw.indexBlockCount,
		indexBlockOffset:  pw.indexOffset,
		indexBlockSize:    uint32(len(compressedIndex)),
	})
	pw.indexOffset += uint64(len(compressedIndex))
	pw.indexBlockRaw = pw.indexBlockRaw[:0]
	pw.indexBlockCount = 0
	return nil
}

func (pw *partStreamWriter) finalize() (partMetadata, []metaindexRow, error) {
	if err := pw.flushCurrentBlock(); err != nil {
		return partMetadata{}, nil, err
	}
	if err := pw.flushIndexBlock(); err != nil {
		return partMetadata{}, nil, err
	}
	if pw.hasLastItem {
		pw.meta.LastItem = append([]byte(nil), pw.lastItem...)
	}
	return pw.meta, pw.metaindex, nil
}

// buildInmemoryPart 将原始未排序条目整理为完整的内存不可变 part。
func buildInmemoryPart(items [][]byte) *part {
	var block inmemoryBlock
	for _, item := range items {
		start := uint32(len(block.data))
		block.data = append(block.data, item...)
		end := uint32(len(block.data))
		block.spans = append(block.spans, itemSpan{start: start, end: end})
	}
	block.sortAndDeduplicate()

	var indexBuf bytes.Buffer
	var itemsBuf bytes.Buffer
	var lensBuf bytes.Buffer
	writer := newPartStreamWriter(&indexBuf, &itemsBuf, &lensBuf)
	for idx := 0; idx < block.itemsCount(); idx++ {
		if err := writer.writeItem(block.itemAt(idx)); err != nil {
			panic(err)
		}
	}
	meta, metaindex, err := writer.finalize()
	if err != nil {
		panic(err)
	}
	size := uint64(indexBuf.Len() + itemsBuf.Len() + lensBuf.Len())
	return &part{
		meta:      meta,
		metaindex: metaindex,
		size:      size,
		inMemory:  true,
		indexBuf:  indexBuf.Bytes(),
		itemsBuf:  itemsBuf.Bytes(),
		lensBuf:   lensBuf.Bytes(),
	}
}

// persistInmemoryPart 将内存 part 快速落盘为原子目录分片，然后重新以文件句柄形式打开。
func persistInmemoryPart(pt *part, targetDir string) (*part, error) {
	if err := fsutil.MkdirAllFailIfExist(targetDir); err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = fsutil.RemoveDirAtomically(targetDir)
		}
	}()
	if err := writeFileSynced(filepath.Join(targetDir, indexFilename), pt.indexBuf); err != nil {
		return nil, err
	}
	if err := writeFileSynced(filepath.Join(targetDir, itemsFilename), pt.itemsBuf); err != nil {
		return nil, err
	}
	if err := writeFileSynced(filepath.Join(targetDir, lensFilename), pt.lensBuf); err != nil {
		return nil, err
	}
	metaindexBytes := marshalMetaindexRows(nil, pt.metaindex)
	if err := writeFileSynced(filepath.Join(targetDir, metaindexFilename), metaindexBytes); err != nil {
		return nil, err
	}
	metaBytes, err := json.Marshal(pt.meta)
	if err != nil {
		return nil, err
	}
	if err := writeFileSynced(filepath.Join(targetDir, metadataFilename), metaBytes); err != nil {
		return nil, err
	}
	if err := fsutil.SyncPath(targetDir); err != nil {
		return nil, err
	}
	cleanup = false
	return openDiskPart(targetDir)
}

func writeFileSynced(path string, data []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	written := 0
	for written < len(data) {
		count, writeErr := file.Write(data[written:])
		written += count
		if writeErr != nil {
			_ = file.Close()
			return writeErr
		}
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}
