package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"

	"my-tiny-tsdb/encoding"
	"my-tiny-tsdb/fsutil"
)

const (
	dataMetaindexFilename  = "metaindex.bin"
	dataIndexFilename      = "index.bin"
	dataTimestampsFilename = "timestamps.bin"
	dataValuesFilename     = "values.bin"
	dataMetadataFilename   = "metadata.json"
)

// dataPartMetadata 记录单个数据分片的统计信息、时间边界及起止 TSID。
type dataPartMetadata struct {
	RowsCount    uint64 `json:"rowsCount"`
	BlocksCount  uint64 `json:"blocksCount"`
	MinTimestamp int64  `json:"minTimestamp"`
	MaxTimestamp int64  `json:"maxTimestamp"`
	MinTSID      TSID   `json:"minTSID"`
	MaxTSID      TSID   `json:"maxTSID"`
}

// dataPart 表示一个不可变的列式时间序列分片（纯内存或已落盘目录）。
type dataPart struct {
	path      string
	meta      dataPartMetadata
	metaindex []dataMetaindexRow
	size      uint64

	inMemory      bool
	indexBuf      []byte
	timestampsBuf []byte
	valuesBuf     []byte

	indexFile      *os.File
	timestampsFile *os.File
	valuesFile     *os.File
}

func (pt *dataPart) readIndexAt(offset uint64, size uint32) ([]byte, error) {
	return pt.readChunk(pt.indexBuf, pt.indexFile, offset, size)
}

func (pt *dataPart) readTimestampsAt(offset uint64, size uint32) ([]byte, error) {
	return pt.readChunk(pt.timestampsBuf, pt.timestampsFile, offset, size)
}

func (pt *dataPart) readValuesAt(offset uint64, size uint32) ([]byte, error) {
	return pt.readChunk(pt.valuesBuf, pt.valuesFile, offset, size)
}

func (pt *dataPart) readChunk(memBuf []byte, file *os.File, offset uint64, size uint32) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	end := offset + uint64(size)
	if pt.inMemory {
		if end > uint64(len(memBuf)) {
			return nil, fmt.Errorf("in-memory data read out of bounds: offset=%d size=%d len=%d", offset, size, len(memBuf))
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

func (pt *dataPart) close() error {
	if pt.inMemory {
		return nil
	}
	var errs []error
	if pt.indexFile != nil {
		errs = append(errs, pt.indexFile.Close())
		pt.indexFile = nil
	}
	if pt.timestampsFile != nil {
		errs = append(errs, pt.timestampsFile.Close())
		pt.timestampsFile = nil
	}
	if pt.valuesFile != nil {
		errs = append(errs, pt.valuesFile.Close())
		pt.valuesFile = nil
	}
	return errors.Join(errs...)
}

// dataPartWrapper 为 dataPart 提供引用计数与延迟安全删除机制。
type dataPartWrapper struct {
	pt            *dataPart
	refCount      atomic.Int32
	mustBeDeleted atomic.Bool
	isInMerge     bool
}

func newDataPartWrapper(pt *dataPart) *dataPartWrapper {
	pw := &dataPartWrapper{pt: pt}
	pw.refCount.Store(1)
	return pw
}

func (pw *dataPartWrapper) incRef() {
	pw.refCount.Add(1)
}

func (pw *dataPartWrapper) decRef() {
	if pw.refCount.Add(-1) != 0 {
		return
	}
	_ = pw.pt.close()
	if pw.mustBeDeleted.Load() && !pw.pt.inMemory && pw.pt.path != "" {
		_ = fsutil.RemoveDirAtomically(pw.pt.path)
	}
}

// openDiskDataPart 从磁盘目录加载一个已落盘的列式数据分片。
func openDiskDataPart(path string) (*dataPart, error) {
	metaBytes, err := os.ReadFile(filepath.Join(path, dataMetadataFilename))
	if err != nil {
		return nil, fmt.Errorf("read data part metadata %q: %w", path, err)
	}
	var meta dataPartMetadata
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return nil, fmt.Errorf("decode data part metadata %q: %w", path, err)
	}
	metaindexBytes, err := os.ReadFile(filepath.Join(path, dataMetaindexFilename))
	if err != nil {
		return nil, fmt.Errorf("read data part metaindex %q: %w", path, err)
	}
	metaindex, err := unmarshalDataMetaindex(metaindexBytes)
	if err != nil {
		return nil, fmt.Errorf("decode data part metaindex %q: %w", path, err)
	}

	indexFile, err := os.Open(filepath.Join(path, dataIndexFilename))
	if err != nil {
		return nil, fmt.Errorf("open data part index %q: %w", path, err)
	}
	timestampsFile, err := os.Open(filepath.Join(path, dataTimestampsFilename))
	if err != nil {
		_ = indexFile.Close()
		return nil, fmt.Errorf("open data part timestamps %q: %w", path, err)
	}
	valuesFile, err := os.Open(filepath.Join(path, dataValuesFilename))
	if err != nil {
		_ = indexFile.Close()
		_ = timestampsFile.Close()
		return nil, fmt.Errorf("open data part values %q: %w", path, err)
	}

	var totalSize uint64
	for _, file := range []*os.File{indexFile, timestampsFile, valuesFile} {
		if stat, statErr := file.Stat(); statErr == nil {
			totalSize += uint64(stat.Size())
		}
	}
	totalSize += uint64(len(metaindexBytes) + len(metaBytes))

	return &dataPart{
		path:           path,
		meta:           meta,
		metaindex:      metaindex,
		size:           totalSize,
		indexFile:      indexFile,
		timestampsFile: timestampsFile,
		valuesFile:     valuesFile,
	}, nil
}

// dataPartStreamWriter 流式接收按 (TSID, Timestamp) 升序排列的采样行，切分为列式压缩块写入目标流。
type dataPartStreamWriter struct {
	precisionBits uint8
	currentBlock  blockData
	hasLastRow    bool
	lastTSID      TSID
	lastTimestamp int64

	meta              dataPartMetadata
	metaindex         []dataMetaindexRow
	indexBlockRaw     []byte
	indexBlockCount   uint32
	indexMinTSID      TSID
	indexMaxTSID      TSID
	indexMinTimestamp int64
	indexMaxTimestamp int64

	indexWriter      io.Writer
	timestampsWriter io.Writer
	valuesWriter     io.Writer
	indexOffset      uint64
	timestampsOffset uint64
	valuesOffset     uint64
}

func newDataPartStreamWriter(indexWriter, timestampsWriter, valuesWriter io.Writer, precisionBits uint8) *dataPartStreamWriter {
	if precisionBits == 0 {
		precisionBits = defaultPrecisionBits
	}
	return &dataPartStreamWriter{
		precisionBits:    precisionBits,
		indexWriter:      indexWriter,
		timestampsWriter: timestampsWriter,
		valuesWriter:     valuesWriter,
		meta: dataPartMetadata{
			MinTimestamp: math.MaxInt64,
			MaxTimestamp: math.MinInt64,
		},
	}
}

// writeRow 写入单条有序采样行；若遇到相同 (TSID, Timestamp) 则跳过较旧的重复项。
func (pw *dataPartStreamWriter) writeRow(row rawRow) error {
	if pw.hasLastRow {
		cmp := row.TSID.Compare(pw.lastTSID)
		if cmp < 0 || (cmp == 0 && row.Timestamp < pw.lastTimestamp) {
			return fmt.Errorf("rows out of order during data part write")
		}
		if cmp == 0 && row.Timestamp == pw.lastTimestamp {
			return nil
		}
	} else {
		pw.meta.MinTSID = row.TSID
		pw.hasLastRow = true
	}
	pw.lastTSID = row.TSID
	pw.lastTimestamp = row.Timestamp
	pw.meta.MaxTSID = row.TSID
	pw.meta.RowsCount++
	if row.Timestamp < pw.meta.MinTimestamp {
		pw.meta.MinTimestamp = row.Timestamp
	}
	if row.Timestamp > pw.meta.MaxTimestamp {
		pw.meta.MaxTimestamp = row.Timestamp
	}

	if pw.currentBlock.rowsCount() > 0 && (pw.currentBlock.TSID != row.TSID || pw.currentBlock.rowsCount() >= maxRowsPerBlock) {
		if err := pw.flushCurrentBlock(); err != nil {
			return err
		}
	}
	if pw.currentBlock.rowsCount() == 0 {
		pw.currentBlock.reset(row.TSID)
	}
	pw.currentBlock.Timestamps = append(pw.currentBlock.Timestamps, row.Timestamp)
	pw.currentBlock.Values = append(pw.currentBlock.Values, row.Value)
	return nil
}

func (pw *dataPartStreamWriter) flushCurrentBlock() error {
	if pw.currentBlock.rowsCount() == 0 {
		return nil
	}
	bh, compressedTs, compressedVals := marshalDataBlock(&pw.currentBlock, pw.timestampsOffset, pw.valuesOffset, pw.precisionBits)
	if len(compressedTs) > 0 {
		if _, err := pw.timestampsWriter.Write(compressedTs); err != nil {
			return err
		}
	}
	if len(compressedVals) > 0 {
		if _, err := pw.valuesWriter.Write(compressedVals); err != nil {
			return err
		}
	}
	pw.timestampsOffset += uint64(len(compressedTs))
	pw.valuesOffset += uint64(len(compressedVals))
	pw.meta.BlocksCount++

	if pw.indexBlockCount == 0 {
		pw.indexMinTSID = bh.TSID
		pw.indexMinTimestamp = bh.MinTimestamp
		pw.indexMaxTimestamp = bh.MaxTimestamp
	} else {
		if bh.MinTimestamp < pw.indexMinTimestamp {
			pw.indexMinTimestamp = bh.MinTimestamp
		}
		if bh.MaxTimestamp > pw.indexMaxTimestamp {
			pw.indexMaxTimestamp = bh.MaxTimestamp
		}
	}
	pw.indexMaxTSID = bh.TSID
	pw.indexBlockRaw = bh.marshal(pw.indexBlockRaw)
	pw.indexBlockCount++
	if len(pw.indexBlockRaw) >= maxDataIndexBlockSz {
		if err := pw.flushIndexBlock(); err != nil {
			return err
		}
	}
	pw.currentBlock.reset(TSID{})
	return nil
}

func (pw *dataPartStreamWriter) flushIndexBlock() error {
	if pw.indexBlockCount == 0 {
		return nil
	}
	compressedIndex := encoding.CompressZSTD(nil, pw.indexBlockRaw)
	if _, err := pw.indexWriter.Write(compressedIndex); err != nil {
		return err
	}
	pw.metaindex = append(pw.metaindex, dataMetaindexRow{
		MinTSID:           pw.indexMinTSID,
		MaxTSID:           pw.indexMaxTSID,
		MinTimestamp:      pw.indexMinTimestamp,
		MaxTimestamp:      pw.indexMaxTimestamp,
		BlockHeadersCount: pw.indexBlockCount,
		IndexBlockOffset:  pw.indexOffset,
		IndexBlockSize:    uint32(len(compressedIndex)),
	})
	pw.indexOffset += uint64(len(compressedIndex))
	pw.indexBlockRaw = pw.indexBlockRaw[:0]
	pw.indexBlockCount = 0
	return nil
}

func (pw *dataPartStreamWriter) finalize() (dataPartMetadata, []dataMetaindexRow, error) {
	if err := pw.flushCurrentBlock(); err != nil {
		return dataPartMetadata{}, nil, err
	}
	if err := pw.flushIndexBlock(); err != nil {
		return dataPartMetadata{}, nil, err
	}
	if pw.meta.RowsCount == 0 {
		pw.meta.MinTimestamp = 0
		pw.meta.MaxTimestamp = 0
	}
	return pw.meta, pw.metaindex, nil
}

// buildInmemoryDataPart 对一批原始采样行稳定排序并按最新写入优先去重，生成不可变内存数据分片。
func buildInmemoryDataPart(rows []rawRow, precisionBits uint8) *dataPart {
	sorted := make([]rawRow, len(rows))
	copy(sorted, rows)
	sort.SliceStable(sorted, func(left, right int) bool {
		return compareRawRow(sorted[left], sorted[right]) < 0
	})
	// 同一 (TSID, Timestamp) 保留最后写入的采样值。
	deduped := sorted[:0]
	for idx := range sorted {
		if len(deduped) > 0 && deduped[len(deduped)-1].TSID == sorted[idx].TSID && deduped[len(deduped)-1].Timestamp == sorted[idx].Timestamp {
			deduped[len(deduped)-1].Value = sorted[idx].Value
			continue
		}
		deduped = append(deduped, sorted[idx])
	}

	var indexBuf bytes.Buffer
	var timestampsBuf bytes.Buffer
	var valuesBuf bytes.Buffer
	writer := newDataPartStreamWriter(&indexBuf, &timestampsBuf, &valuesBuf, precisionBits)
	for idx := range deduped {
		if err := writer.writeRow(deduped[idx]); err != nil {
			panic(err)
		}
	}
	meta, metaindex, err := writer.finalize()
	if err != nil {
		panic(err)
	}
	size := uint64(indexBuf.Len() + timestampsBuf.Len() + valuesBuf.Len())
	return &dataPart{
		meta:          meta,
		metaindex:     metaindex,
		size:          size,
		inMemory:      true,
		indexBuf:      indexBuf.Bytes(),
		timestampsBuf: timestampsBuf.Bytes(),
		valuesBuf:     valuesBuf.Bytes(),
	}
}

// persistInmemoryDataPart 将内存数据分片原子落盘并重新以只读文件句柄打开。
func persistInmemoryDataPart(pt *dataPart, targetDir string) (*dataPart, error) {
	if err := fsutil.MkdirAllFailIfExist(targetDir); err != nil {
		return nil, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = fsutil.RemoveDirAtomically(targetDir)
		}
	}()
	if err := writeFileSynced(filepath.Join(targetDir, dataIndexFilename), pt.indexBuf); err != nil {
		return nil, err
	}
	if err := writeFileSynced(filepath.Join(targetDir, dataTimestampsFilename), pt.timestampsBuf); err != nil {
		return nil, err
	}
	if err := writeFileSynced(filepath.Join(targetDir, dataValuesFilename), pt.valuesBuf); err != nil {
		return nil, err
	}
	metaindexBytes := marshalDataMetaindex(nil, pt.metaindex)
	if err := writeFileSynced(filepath.Join(targetDir, dataMetaindexFilename), metaindexBytes); err != nil {
		return nil, err
	}
	metaBytes, err := json.Marshal(pt.meta)
	if err != nil {
		return nil, err
	}
	if err := writeFileSynced(filepath.Join(targetDir, dataMetadataFilename), metaBytes); err != nil {
		return nil, err
	}
	if err := fsutil.SyncPath(targetDir); err != nil {
		return nil, err
	}
	cleanup = false
	return openDiskDataPart(targetDir)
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

// dataPartCursor 用于 LSM 合并阶段按顺序流式遍历一个数据分片中的全部 rawRow。
type dataPartCursor struct {
	pt             *dataPart
	partOrder      int
	currRow        rawRow
	err            error
	metaindexIdx   int
	blockHeaders   []blockHeader
	blockHeaderIdx int
	currentBlock   blockData
	rowIdx         int
	exhausted      bool
}

func newDataPartCursor(pt *dataPart, partOrder int) *dataPartCursor {
	return &dataPartCursor{
		pt:             pt,
		partOrder:      partOrder,
		metaindexIdx:   -1,
		blockHeaderIdx: -1,
		exhausted:      pt == nil || pt.meta.RowsCount == 0 || len(pt.metaindex) == 0,
	}
}

func (cursor *dataPartCursor) nextRow() bool {
	if cursor.exhausted || cursor.err != nil {
		return false
	}
	for {
		if cursor.rowIdx < cursor.currentBlock.rowsCount() {
			cursor.currRow = rawRow{
				TSID:      cursor.currentBlock.TSID,
				Timestamp: cursor.currentBlock.Timestamps[cursor.rowIdx],
				Value:     cursor.currentBlock.Values[cursor.rowIdx],
			}
			cursor.rowIdx++
			return true
		}
		if cursor.blockHeaderIdx+1 < len(cursor.blockHeaders) {
			if !cursor.loadBlock(cursor.blockHeaderIdx + 1) {
				return false
			}
			continue
		}
		if cursor.metaindexIdx+1 < len(cursor.pt.metaindex) {
			if !cursor.loadIndexBlock(cursor.metaindexIdx + 1) {
				return false
			}
			continue
		}
		cursor.exhausted = true
		return false
	}
}

func (cursor *dataPartCursor) loadIndexBlock(metaIdx int) bool {
	headers, err := loadDataPartIndexBlock(cursor.pt, metaIdx)
	if err != nil {
		cursor.err = err
		return false
	}
	cursor.metaindexIdx = metaIdx
	cursor.blockHeaders = headers
	cursor.blockHeaderIdx = -1
	cursor.currentBlock.reset(TSID{})
	cursor.rowIdx = 0
	return true
}

func (cursor *dataPartCursor) loadBlock(bhIdx int) bool {
	bh := &cursor.blockHeaders[bhIdx]
	compressedTs, err := cursor.pt.readTimestampsAt(bh.TimestampsBlockOffset, bh.TimestampsBlockSize)
	if err != nil {
		cursor.err = err
		return false
	}
	compressedVals, err := cursor.pt.readValuesAt(bh.ValuesBlockOffset, bh.ValuesBlockSize)
	if err != nil {
		cursor.err = err
		return false
	}
	if err := unmarshalDataBlock(&cursor.currentBlock, bh, compressedTs, compressedVals); err != nil {
		cursor.err = err
		return false
	}
	cursor.blockHeaderIdx = bhIdx
	cursor.rowIdx = 0
	return true
}

// dataPartSearcher 在单个数据分片内按有序 TSID 列表执行两级二分与时间范围剪枝检索。
type dataPartSearcher struct {
	pt            *dataPart
	loadedMetaIdx int
	loadedHeaders []blockHeader
	scratchBlock  blockData
}

func newDataPartSearcher(pt *dataPart) *dataPartSearcher {
	return &dataPartSearcher{
		pt:            pt,
		loadedMetaIdx: -1,
	}
}

func (searcher *dataPartSearcher) searchTSID(target TSID, tr TimeRange, dst []Sample) ([]Sample, error) {
	pt := searcher.pt
	if pt == nil || pt.meta.RowsCount == 0 || len(pt.metaindex) == 0 {
		return dst, nil
	}
	if pt.meta.MaxTimestamp < tr.MinTimestamp || pt.meta.MinTimestamp > tr.MaxTimestamp {
		return dst, nil
	}
	if target.Compare(pt.meta.MinTSID) < 0 || target.Compare(pt.meta.MaxTSID) > 0 {
		return dst, nil
	}

	startMetaIdx := sort.Search(len(pt.metaindex), func(idx int) bool {
		return pt.metaindex[idx].MaxTSID.Compare(target) >= 0
	})
	for metaIdx := startMetaIdx; metaIdx < len(pt.metaindex); metaIdx++ {
		row := &pt.metaindex[metaIdx]
		if row.MinTSID.Compare(target) > 0 {
			break
		}
		if row.MaxTimestamp < tr.MinTimestamp || row.MinTimestamp > tr.MaxTimestamp {
			continue
		}
		if metaIdx != searcher.loadedMetaIdx {
			headers, err := loadDataPartIndexBlock(pt, metaIdx)
			if err != nil {
				return nil, err
			}
			searcher.loadedMetaIdx = metaIdx
			searcher.loadedHeaders = headers
		}

		headers := searcher.loadedHeaders
		startBHIdx := sort.Search(len(headers), func(idx int) bool {
			return headers[idx].TSID.Compare(target) >= 0
		})
		for bhIdx := startBHIdx; bhIdx < len(headers); bhIdx++ {
			bh := &headers[bhIdx]
			if bh.TSID != target {
				break
			}
			if bh.MaxTimestamp < tr.MinTimestamp || bh.MinTimestamp > tr.MaxTimestamp {
				continue
			}
			compressedTs, err := pt.readTimestampsAt(bh.TimestampsBlockOffset, bh.TimestampsBlockSize)
			if err != nil {
				return nil, err
			}
			compressedVals, err := pt.readValuesAt(bh.ValuesBlockOffset, bh.ValuesBlockSize)
			if err != nil {
				return nil, err
			}
			if err := unmarshalDataBlock(&searcher.scratchBlock, bh, compressedTs, compressedVals); err != nil {
				return nil, err
			}
			for idx, ts := range searcher.scratchBlock.Timestamps {
				if ts < tr.MinTimestamp {
					continue
				}
				if ts > tr.MaxTimestamp {
					break
				}
				dst = append(dst, Sample{Timestamp: ts, Value: searcher.scratchBlock.Values[idx]})
			}
		}
	}
	return dst, nil
}

func loadDataPartIndexBlock(pt *dataPart, metaIdx int) ([]blockHeader, error) {
	row := &pt.metaindex[metaIdx]
	compressedIndex, err := pt.readIndexAt(row.IndexBlockOffset, row.IndexBlockSize)
	if err != nil {
		return nil, err
	}
	rawIndex, err := encoding.DecompressZSTD(nil, compressedIndex)
	if err != nil {
		return nil, fmt.Errorf("decompress data index block: %w", err)
	}
	headers := make([]blockHeader, row.BlockHeadersCount)
	cursor := rawIndex
	for bhIdx := uint32(0); bhIdx < row.BlockHeadersCount; bhIdx++ {
		nextCursor, err := headers[bhIdx].unmarshal(cursor)
		if err != nil {
			return nil, err
		}
		cursor = nextCursor
	}
	if len(cursor) != 0 {
		return nil, fmt.Errorf("unexpected %d trailing bytes in data index block", len(cursor))
	}
	return headers, nil
}
