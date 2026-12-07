package storage

import (
	"bytes"
	"fmt"
	"math"
	"sort"
	"sync"

	"github.com/cespare/xxhash/v2"
	"my-tiny-tsdb/encoding"
	"my-tiny-tsdb/mergeset"
)

const (
	// 倒排索引命名空间前缀（对标 VictoriaMetrics indexdb 键布局）。
	nsPrefixMetricNameToTSID     byte = 1
	nsPrefixMetricIDToMetricName byte = 2
	nsPrefixTagToMetricID        byte = 3
	nsPrefixDateTagToMetricID    byte = 4
	nsPrefixDateMetricID         byte = 5
	nsPrefixGlobalMetricID       byte = 6
	nsPrefixDeletedMetricID      byte = 7

	escapeChar       byte = 0
	tagSeparatorChar byte = 1

	msecPerDay          int64  = 24 * 3600 * 1000
	dayBias             int64  = 1 << 32
	maxPerDaySearchSpan uint64 = 40
	maxIndexCacheSize   int    = 100_000
)

type dateMetricKey struct {
	date     uint64
	metricID uint64
}

// IndexDB 基于 mergeset.Table 实现时间线元数据双向映射与按天/全局倒排索引。
type IndexDB struct {
	tb *mergeset.Table

	createMu sync.Mutex
	cacheMu  sync.RWMutex

	metricNameToTSID map[string]TSID
	metricIDToName   map[uint64]MetricName
	metricIDToGroup  map[uint64]uint64
	dateMetricSeen   map[dateMetricKey]struct{}
	deletedMetricIDs map[uint64]struct{}
}

// OpenIndexDB 打开或初始化指定目录的倒排索引库。
func OpenIndexDB(path string, opts *mergeset.TableOptions) (*IndexDB, error) {
	tb, err := mergeset.OpenTable(path, opts)
	if err != nil {
		return nil, fmt.Errorf("open indexdb mergeset: %w", err)
	}
	idb := &IndexDB{
		tb:               tb,
		metricNameToTSID: make(map[string]TSID),
		metricIDToName:   make(map[uint64]MetricName),
		metricIDToGroup:  make(map[uint64]uint64),
		dateMetricSeen:   make(map[dateMetricKey]struct{}),
		deletedMetricIDs: make(map[uint64]struct{}),
	}
	if err := idb.loadDeletedMetricIDs(); err != nil {
		_ = tb.Close()
		return nil, err
	}
	return idb, nil
}

func (idb *IndexDB) loadDeletedMetricIDs() error {
	search, err := idb.tb.NewSearch()
	if err != nil {
		return err
	}
	defer search.Close()

	prefix := []byte{nsPrefixDeletedMetricID}
	search.Seek(prefix)
	for search.NextItem() {
		item := search.CurrItem
		if len(item) == 0 || item[0] != nsPrefixDeletedMetricID {
			break
		}
		if len(item) != 1+8 {
			continue
		}
		metricID := encoding.UnmarshalUint64(item[1:])
		idb.deletedMetricIDs[metricID] = struct{}{}
	}
	return search.Error()
}

// GetOrCreateTSID 获取指标对应的 TSID（若不存在则分配并写入倒排索引），同时按需注册当天的按日倒排索引。
func (idb *IndexDB) GetOrCreateTSID(mn MetricName, timestamp int64) (TSID, error) {
	canonical := mn.Clone()
	canonical.Canonicalize()
	rawKey := string(canonical.MarshalRaw(nil))
	date := dateFromTimestamp(timestamp)

	idb.cacheMu.RLock()
	tsid, found := idb.metricNameToTSID[rawKey]
	dateSeen := false
	if found {
		_, dateSeen = idb.dateMetricSeen[dateMetricKey{date: date, metricID: tsid.MetricID}]
	}
	idb.cacheMu.RUnlock()

	if found && dateSeen {
		return tsid, nil
	}

	if !found {
		var err error
		tsid, err = idb.resolveOrCreateTSID(canonical, rawKey)
		if err != nil {
			return TSID{}, err
		}
	}
	if err := idb.ensureDateIndex(canonical, tsid.MetricID, date); err != nil {
		return TSID{}, err
	}
	return tsid, nil
}

func (idb *IndexDB) resolveOrCreateTSID(mn MetricName, rawKey string) (TSID, error) {
	idb.createMu.Lock()
	defer idb.createMu.Unlock()

	idb.cacheMu.RLock()
	if tsid, ok := idb.metricNameToTSID[rawKey]; ok {
		idb.cacheMu.RUnlock()
		return tsid, nil
	}
	idb.cacheMu.RUnlock()

	rawBytes := []byte(rawKey)
	search, err := idb.tb.NewSearch()
	if err != nil {
		return TSID{}, err
	}
	defer search.Close()

	lookupPrefix := make([]byte, 0, 1+len(rawBytes))
	lookupPrefix = append(lookupPrefix, nsPrefixMetricNameToTSID)
	lookupPrefix = append(lookupPrefix, rawBytes...)

	search.Seek(lookupPrefix)
	for search.NextItem() {
		item := search.CurrItem
		if !bytes.HasPrefix(item, lookupPrefix) {
			break
		}
		suffix := item[len(lookupPrefix):]
		if len(suffix) != marshaledTSIDSize {
			continue
		}
		var candidate TSID
		if unmarshalErr := candidate.Unmarshal(suffix); unmarshalErr != nil {
			continue
		}
		if !idb.isDeleted(candidate.MetricID) {
			idb.putMetricCaches(rawKey, mn, candidate)
			return candidate, nil
		}
	}
	if err := search.Error(); err != nil {
		return TSID{}, err
	}

	metricID, err := idb.allocateMetricID(search, rawBytes)
	if err != nil {
		return TSID{}, err
	}
	tsid := TSID{
		MetricGroupID: hashMetricGroup(mn.MetricGroup),
		MetricID:      metricID,
	}

	items := make([][]byte, 0, 4+len(mn.Tags))

	nameToTSIDKey := make([]byte, 0, 1+len(rawBytes)+marshaledTSIDSize)
	nameToTSIDKey = append(nameToTSIDKey, nsPrefixMetricNameToTSID)
	nameToTSIDKey = append(nameToTSIDKey, rawBytes...)
	nameToTSIDKey = tsid.Marshal(nameToTSIDKey)
	items = append(items, nameToTSIDKey)

	idToNameKey := make([]byte, 0, 1+marshaledTSIDSize+len(rawBytes))
	idToNameKey = append(idToNameKey, nsPrefixMetricIDToMetricName)
	idToNameKey = encoding.MarshalUint64(idToNameKey, tsid.MetricID)
	idToNameKey = encoding.MarshalUint64(idToNameKey, tsid.MetricGroupID)
	idToNameKey = append(idToNameKey, rawBytes...)
	items = append(items, idToNameKey)

	globalMetricKey := make([]byte, 0, 1+8)
	globalMetricKey = append(globalMetricKey, nsPrefixGlobalMetricID)
	globalMetricKey = encoding.MarshalUint64(globalMetricKey, tsid.MetricID)
	items = append(items, globalMetricKey)

	items = appendGlobalTagItems(items, mn, tsid.MetricID)

	if err := idb.tb.AddItems(items); err != nil {
		return TSID{}, err
	}
	idb.putMetricCaches(rawKey, mn, tsid)
	return tsid, nil
}

func (idb *IndexDB) allocateMetricID(search *mergeset.TableSearch, rawMetricName []byte) (uint64, error) {
	candidate := xxhash.Sum64(rawMetricName)
	if candidate == 0 {
		candidate = 1
	}
	var prefix [9]byte
	prefix[0] = nsPrefixMetricIDToMetricName
	for {
		buf := encoding.MarshalUint64(prefix[:1], candidate)
		if !search.FirstItemWithPrefix(buf) {
			if err := search.Error(); err != nil {
				return 0, err
			}
			if !idb.isDeleted(candidate) {
				return candidate, nil
			}
		}
		candidate++
		if candidate == 0 {
			candidate = 1
		}
	}
}

func (idb *IndexDB) ensureDateIndex(mn MetricName, metricID uint64, date uint64) error {
	key := dateMetricKey{date: date, metricID: metricID}
	idb.cacheMu.RLock()
	_, seen := idb.dateMetricSeen[key]
	idb.cacheMu.RUnlock()
	if seen {
		return nil
	}

	items := make([][]byte, 0, 2+len(mn.Tags))
	dateMetricItem := make([]byte, 0, 1+8+8)
	dateMetricItem = append(dateMetricItem, nsPrefixDateMetricID)
	dateMetricItem = encoding.MarshalUint64(dateMetricItem, date)
	dateMetricItem = encoding.MarshalUint64(dateMetricItem, metricID)
	items = append(items, dateMetricItem)

	items = appendDateTagItems(items, date, mn, metricID)

	if err := idb.tb.AddItems(items); err != nil {
		return err
	}

	idb.cacheMu.Lock()
	if len(idb.dateMetricSeen) >= maxIndexCacheSize {
		idb.dateMetricSeen = make(map[dateMetricKey]struct{})
	}
	idb.dateMetricSeen[key] = struct{}{}
	idb.cacheMu.Unlock()
	return nil
}

func (idb *IndexDB) putMetricCaches(rawKey string, mn MetricName, tsid TSID) {
	idb.cacheMu.Lock()
	defer idb.cacheMu.Unlock()
	if _, deleted := idb.deletedMetricIDs[tsid.MetricID]; deleted {
		return
	}
	if len(idb.metricNameToTSID) >= maxIndexCacheSize {
		idb.metricNameToTSID = make(map[string]TSID)
		idb.metricIDToName = make(map[uint64]MetricName)
		idb.metricIDToGroup = make(map[uint64]uint64)
	}
	idb.metricNameToTSID[rawKey] = tsid
	idb.metricIDToName[tsid.MetricID] = mn.Clone()
	idb.metricIDToGroup[tsid.MetricID] = tsid.MetricGroupID
}

func (idb *IndexDB) isDeleted(metricID uint64) bool {
	idb.cacheMu.RLock()
	_, deleted := idb.deletedMetricIDs[metricID]
	idb.cacheMu.RUnlock()
	return deleted
}

// SearchMetricName 根据 MetricID 反查对应的规范化 MetricName。
func (idb *IndexDB) SearchMetricName(metricID uint64) (MetricName, bool, error) {
	idb.cacheMu.RLock()
	mn, ok := idb.metricIDToName[metricID]
	idb.cacheMu.RUnlock()
	if ok {
		return mn.Clone(), true, nil
	}
	search, err := idb.tb.NewSearch()
	if err != nil {
		return MetricName{}, false, err
	}
	defer search.Close()
	return idb.lookupMetricNameWithSearch(search, metricID)
}

func (idb *IndexDB) lookupMetricNameWithSearch(search *mergeset.TableSearch, metricID uint64) (MetricName, bool, error) {
	idb.cacheMu.RLock()
	mn, ok := idb.metricIDToName[metricID]
	idb.cacheMu.RUnlock()
	if ok {
		return mn.Clone(), true, nil
	}
	prefix := make([]byte, 0, 9)
	prefix = append(prefix, nsPrefixMetricIDToMetricName)
	prefix = encoding.MarshalUint64(prefix, metricID)
	if !search.FirstItemWithPrefix(prefix) {
		return MetricName{}, false, search.Error()
	}
	item := search.CurrItem
	if len(item) < 1+16 {
		return MetricName{}, false, fmt.Errorf("corrupted metricID->metricName entry len=%d", len(item))
	}
	metricGroupID := encoding.UnmarshalUint64(item[9:17])
	var decoded MetricName
	if _, err := decoded.UnmarshalRaw(item[17:]); err != nil {
		return MetricName{}, false, err
	}
	idb.cacheMu.Lock()
	if len(idb.metricIDToName) >= maxIndexCacheSize {
		idb.metricIDToName = make(map[uint64]MetricName)
		idb.metricIDToGroup = make(map[uint64]uint64)
	}
	idb.metricIDToName[metricID] = decoded.Clone()
	idb.metricIDToGroup[metricID] = metricGroupID
	idb.cacheMu.Unlock()
	return decoded, true, nil
}

func (idb *IndexDB) lookupMetricGroupID(search *mergeset.TableSearch, metricID uint64) (uint64, bool, error) {
	idb.cacheMu.RLock()
	groupID, ok := idb.metricIDToGroup[metricID]
	idb.cacheMu.RUnlock()
	if ok {
		return groupID, true, nil
	}
	mn, found, err := idb.lookupMetricNameWithSearch(search, metricID)
	if err != nil || !found {
		return 0, found, err
	}
	return hashMetricGroup(mn.MetricGroup), true, nil
}

// SearchTSIDs 根据时间范围与标签过滤条件检索所有匹配的活跃 TSID，结果按 TSID 物理顺序排序。
func (idb *IndexDB) SearchTSIDs(tr TimeRange, filters []TagFilter) ([]TSID, error) {
	compiled := make([]*compiledTagFilter, 0, len(filters))
	for _, tf := range filters {
		cf, err := compileTagFilter(tf)
		if err != nil {
			return nil, err
		}
		compiled = append(compiled, cf)
	}

	search, err := idb.tb.NewSearch()
	if err != nil {
		return nil, err
	}
	defer search.Close()

	metricIDs, err := idb.searchMetricIDs(search, tr, compiled)
	if err != nil {
		return nil, err
	}
	if len(metricIDs) == 0 {
		return nil, nil
	}

	tsids := make([]TSID, 0, len(metricIDs))
	for metricID := range metricIDs {
		if idb.isDeleted(metricID) {
			continue
		}
		groupID, found, lookupErr := idb.lookupMetricGroupID(search, metricID)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if !found {
			continue
		}
		tsids = append(tsids, TSID{MetricGroupID: groupID, MetricID: metricID})
	}
	sort.Slice(tsids, func(left, right int) bool {
		return tsids[left].Compare(tsids[right]) < 0
	})
	return tsids, nil
}

func (idb *IndexDB) searchMetricIDs(search *mergeset.TableSearch, tr TimeRange, filters []*compiledTagFilter) (map[uint64]struct{}, error) {
	if usePerDay, minDate, maxDate := shouldUsePerDayIndex(tr); usePerDay {
		combined := make(map[uint64]struct{})
		for date := minDate; date <= maxDate; date++ {
			dayIDs, err := idb.searchMetricIDsInScope(search, true, date, filters)
			if err != nil {
				return nil, err
			}
			for metricID := range dayIDs {
				combined[metricID] = struct{}{}
			}
		}
		return combined, nil
	}
	return idb.searchMetricIDsInScope(search, false, 0, filters)
}

func (idb *IndexDB) searchMetricIDsInScope(search *mergeset.TableSearch, byDate bool, date uint64, filters []*compiledTagFilter) (map[uint64]struct{}, error) {
	var positives []*compiledTagFilter
	var negatives []*compiledTagFilter
	for _, cf := range filters {
		if cf.isPositiveSelective() {
			positives = append(positives, cf)
		} else {
			negatives = append(negatives, cf)
		}
	}

	// 优先执行精确等值过滤以最小化初始候选集。
	sort.SliceStable(positives, func(left, right int) bool {
		return filterSelectivityRank(positives[left]) < filterSelectivityRank(positives[right])
	})

	var candidates map[uint64]struct{}
	if len(positives) == 0 {
		var err error
		candidates, err = scanScopeAllMetricIDs(search, byDate, date)
		if err != nil {
			return nil, err
		}
	} else {
		for idx, cf := range positives {
			matched, err := scanPositiveFilter(search, byDate, date, cf)
			if err != nil {
				return nil, err
			}
			if idx == 0 {
				candidates = matched
			} else {
				candidates = intersectSets(candidates, matched)
			}
			if len(candidates) == 0 {
				return nil, nil
			}
		}
	}

	for _, cf := range negatives {
		if len(candidates) == 0 {
			return nil, nil
		}
		excluded, err := scanNegativeExclusions(search, byDate, date, cf)
		if err != nil {
			return nil, err
		}
		for metricID := range excluded {
			delete(candidates, metricID)
		}
	}
	return candidates, nil
}

func filterSelectivityRank(cf *compiledTagFilter) int {
	if !cf.isRegexp && !cf.isNegative {
		return 0
	}
	if cf.isRegexp && cf.rePrefix != "" {
		return 1
	}
	return 2
}

// SearchMetricNames 检索所有满足条件的活跃 MetricName。
func (idb *IndexDB) SearchMetricNames(tr TimeRange, filters []TagFilter) ([]MetricName, error) {
	tsids, err := idb.SearchTSIDs(tr, filters)
	if err != nil {
		return nil, err
	}
	if len(tsids) == 0 {
		return nil, nil
	}
	search, err := idb.tb.NewSearch()
	if err != nil {
		return nil, err
	}
	defer search.Close()

	result := make([]MetricName, 0, len(tsids))
	for _, tsid := range tsids {
		mn, found, lookupErr := idb.lookupMetricNameWithSearch(search, tsid.MetricID)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if found {
			result = append(result, mn)
		}
	}
	return result, nil
}

// SearchLabelNames 返回指定时间范围与过滤条件下出现的所有标签名（含 __name__），按字典序排列。
func (idb *IndexDB) SearchLabelNames(tr TimeRange, filters []TagFilter) ([]string, error) {
	metricNames, err := idb.SearchMetricNames(tr, filters)
	if err != nil {
		return nil, err
	}
	nameSet := make(map[string]struct{})
	for _, mn := range metricNames {
		if mn.MetricGroup != "" {
			nameSet["__name__"] = struct{}{}
		}
		for _, tag := range mn.Tags {
			nameSet[tag.Key] = struct{}{}
		}
	}
	result := make([]string, 0, len(nameSet))
	for name := range nameSet {
		result = append(result, name)
	}
	sort.Strings(result)
	return result, nil
}

// SearchLabelValues 返回指定标签名在时间范围与过滤条件下的所有去重标签值，按字典序排列。
func (idb *IndexDB) SearchLabelValues(labelName string, tr TimeRange, filters []TagFilter) ([]string, error) {
	if len(filters) == 0 {
		return idb.searchLabelValuesFast(labelName, tr)
	}
	metricNames, err := idb.SearchMetricNames(tr, filters)
	if err != nil {
		return nil, err
	}
	valSet := make(map[string]struct{})
	for _, mn := range metricNames {
		if val := mn.GetTagValue(labelName); val != "" {
			valSet[val] = struct{}{}
		}
	}
	result := make([]string, 0, len(valSet))
	for val := range valSet {
		result = append(result, val)
	}
	sort.Strings(result)
	return result, nil
}

func (idb *IndexDB) searchLabelValuesFast(labelName string, tr TimeRange) ([]string, error) {
	key := labelName
	if key == "__name__" {
		key = ""
	}
	search, err := idb.tb.NewSearch()
	if err != nil {
		return nil, err
	}
	defer search.Close()

	valSet := make(map[string]struct{})
	scanScope := func(byDate bool, date uint64) error {
		prefix := makeTagKeyPrefix(byDate, date, key)
		search.Seek(prefix)
		for search.NextItem() {
			item := search.CurrItem
			if !bytes.HasPrefix(item, prefix) {
				break
			}
			val, tail, parseErr := unmarshalTagValue(item[len(prefix):])
			if parseErr != nil || len(tail) != 8 {
				continue
			}
			metricID := encoding.UnmarshalUint64(tail)
			if idb.isDeleted(metricID) {
				continue
			}
			valSet[val] = struct{}{}
		}
		return search.Error()
	}

	if usePerDay, minDate, maxDate := shouldUsePerDayIndex(tr); usePerDay {
		for date := minDate; date <= maxDate; date++ {
			if err := scanScope(true, date); err != nil {
				return nil, err
			}
		}
	} else {
		if err := scanScope(false, 0); err != nil {
			return nil, err
		}
	}

	result := make([]string, 0, len(valSet))
	for val := range valSet {
		result = append(result, val)
	}
	sort.Strings(result)
	return result, nil
}

// DeleteSeries 将所有匹配过滤条件的时间线标记为已删除，返回本次新删除的时间线数量。
func (idb *IndexDB) DeleteSeries(filters []TagFilter) (int, error) {
	if len(filters) == 0 {
		return 0, nil
	}
	idb.createMu.Lock()
	defer idb.createMu.Unlock()
	tsids, err := idb.SearchTSIDs(AllTimeRange, filters)
	if err != nil {
		return 0, err
	}
	if len(tsids) == 0 {
		return 0, nil
	}

	items := make([][]byte, 0, len(tsids))
	deletedIDs := make([]uint64, 0, len(tsids))
	for _, tsid := range tsids {
		if idb.isDeleted(tsid.MetricID) {
			continue
		}
		key := make([]byte, 0, 9)
		key = append(key, nsPrefixDeletedMetricID)
		key = encoding.MarshalUint64(key, tsid.MetricID)
		items = append(items, key)
		deletedIDs = append(deletedIDs, tsid.MetricID)
	}
	if len(items) == 0 {
		return 0, nil
	}
	if err := idb.tb.AddItems(items); err != nil {
		return 0, err
	}

	idb.cacheMu.Lock()
	for _, metricID := range deletedIDs {
		idb.deletedMetricIDs[metricID] = struct{}{}
		if mn, ok := idb.metricIDToName[metricID]; ok {
			delete(idb.metricNameToTSID, string(mn.MarshalRaw(nil)))
			delete(idb.metricIDToName, metricID)
		}
		delete(idb.metricIDToGroup, metricID)
	}
	// 清空未命中的正向映射残留，确保重新写入同名指标时能分配新的 MetricID。
	for rawKey, tsid := range idb.metricNameToTSID {
		if _, removed := idb.deletedMetricIDs[tsid.MetricID]; removed {
			delete(idb.metricNameToTSID, rawKey)
		}
	}
	idb.cacheMu.Unlock()
	return len(deletedIDs), nil
}

// Flush 强制将底层 mergeset 索引刷盘。
func (idb *IndexDB) Flush() error {
	return idb.tb.Flush()
}

// Stats 返回底层 mergeset 索引统计信息。
func (idb *IndexDB) Stats() mergeset.TableStats {
	return idb.tb.Stats()
}

// Close 刷新并关闭倒排索引库。
func (idb *IndexDB) Close() error {
	return idb.tb.Close()
}

func dateFromTimestamp(ts int64) uint64 {
	day := ts / msecPerDay
	if ts < 0 && ts%msecPerDay != 0 {
		day--
	}
	return uint64(day + dayBias)
}

func shouldUsePerDayIndex(tr TimeRange) (bool, uint64, uint64) {
	if tr.MinTimestamp > tr.MaxTimestamp {
		return false, 0, 0
	}
	if tr.MinTimestamp <= math.MinInt64/2 || tr.MaxTimestamp >= math.MaxInt64/2 {
		return false, 0, 0
	}
	minDate := dateFromTimestamp(tr.MinTimestamp)
	maxDate := dateFromTimestamp(tr.MaxTimestamp)
	if maxDate < minDate || maxDate-minDate > maxPerDaySearchSpan {
		return false, 0, 0
	}
	return true, minDate, maxDate
}

func appendGlobalTagItems(items [][]byte, mn MetricName, metricID uint64) [][]byte {
	if mn.MetricGroup != "" {
		items = append(items, makeTagItem(false, 0, "", mn.MetricGroup, metricID))
	}
	for _, tag := range mn.Tags {
		items = append(items, makeTagItem(false, 0, tag.Key, tag.Value, metricID))
	}
	return items
}

func appendDateTagItems(items [][]byte, date uint64, mn MetricName, metricID uint64) [][]byte {
	if mn.MetricGroup != "" {
		items = append(items, makeTagItem(true, date, "", mn.MetricGroup, metricID))
	}
	for _, tag := range mn.Tags {
		items = append(items, makeTagItem(true, date, tag.Key, tag.Value, metricID))
	}
	return items
}

func makeTagItem(byDate bool, date uint64, key, val string, metricID uint64) []byte {
	buf := makeTagKeyPrefix(byDate, date, key)
	buf = marshalTagValue(buf, val)
	buf = encoding.MarshalUint64(buf, metricID)
	return buf
}

func makeTagKeyPrefix(byDate bool, date uint64, key string) []byte {
	var buf []byte
	if byDate {
		buf = make([]byte, 0, 1+8+len(key)+2)
		buf = append(buf, nsPrefixDateTagToMetricID)
		buf = encoding.MarshalUint64(buf, date)
	} else {
		buf = make([]byte, 0, 1+len(key)+2)
		buf = append(buf, nsPrefixTagToMetricID)
	}
	buf = marshalTagValue(buf, key)
	return buf
}

func marshalTagValueNoTrailingSeparator(dst []byte, src string) []byte {
	for idx := 0; idx < len(src); idx++ {
		ch := src[idx]
		if ch == escapeChar || ch == tagSeparatorChar {
			dst = append(dst, escapeChar, ch)
		} else {
			dst = append(dst, ch)
		}
	}
	return dst
}

func marshalTagValue(dst []byte, src string) []byte {
	dst = marshalTagValueNoTrailingSeparator(dst, src)
	return append(dst, tagSeparatorChar)
}

func unmarshalTagValue(src []byte) (string, []byte, error) {
	var out []byte
	for idx := 0; idx < len(src); idx++ {
		ch := src[idx]
		if ch == tagSeparatorChar {
			return string(out), src[idx+1:], nil
		}
		if ch == escapeChar {
			idx++
			if idx >= len(src) {
				return "", nil, fmt.Errorf("truncated escape sequence in tag value")
			}
			out = append(out, src[idx])
			continue
		}
		out = append(out, ch)
	}
	return "", nil, fmt.Errorf("missing tag separator in tag value")
}

func scanScopeAllMetricIDs(search *mergeset.TableSearch, byDate bool, date uint64) (map[uint64]struct{}, error) {
	var prefix []byte
	if byDate {
		prefix = make([]byte, 0, 9)
		prefix = append(prefix, nsPrefixDateMetricID)
		prefix = encoding.MarshalUint64(prefix, date)
	} else {
		prefix = []byte{nsPrefixGlobalMetricID}
	}
	result := make(map[uint64]struct{})
	search.Seek(prefix)
	for search.NextItem() {
		item := search.CurrItem
		if !bytes.HasPrefix(item, prefix) {
			break
		}
		tail := item[len(prefix):]
		if len(tail) != 8 {
			continue
		}
		result[encoding.UnmarshalUint64(tail)] = struct{}{}
	}
	return result, search.Error()
}

func scanPositiveFilter(search *mergeset.TableSearch, byDate bool, date uint64, cf *compiledTagFilter) (map[uint64]struct{}, error) {
	keyPrefix := makeTagKeyPrefix(byDate, date, cf.key)
	if !cf.isRegexp {
		if !cf.isNegative {
			// 精确等值 key="val"
			fullPrefix := marshalTagValue(append([]byte(nil), keyPrefix...), cf.value)
			return scanExactTagPrefix(search, fullPrefix)
		}
		// 非空存在 key!=""
		return scanKeyAllMetricIDs(search, keyPrefix)
	}

	// 正则筛选：优先利用字面前缀缩小 mergeset 扫描范围。
	scanPrefix := append([]byte(nil), keyPrefix...)
	if !cf.isNegative && cf.rePrefix != "" {
		scanPrefix = marshalTagValueNoTrailingSeparator(scanPrefix, cf.rePrefix)
	}
	result := make(map[uint64]struct{})
	search.Seek(scanPrefix)
	for search.NextItem() {
		item := search.CurrItem
		if !bytes.HasPrefix(item, scanPrefix) {
			break
		}
		val, tail, err := unmarshalTagValue(item[len(keyPrefix):])
		if err != nil || len(tail) != 8 {
			continue
		}
		if cf.matchValue(val) {
			result[encoding.UnmarshalUint64(tail)] = struct{}{}
		}
	}
	return result, search.Error()
}

func scanNegativeExclusions(search *mergeset.TableSearch, byDate bool, date uint64, cf *compiledTagFilter) (map[uint64]struct{}, error) {
	keyPrefix := makeTagKeyPrefix(byDate, date, cf.key)
	if !cf.isRegexp {
		if !cf.isNegative {
			// key=""：排除所有带有该标签的时间线。
			return scanKeyAllMetricIDs(search, keyPrefix)
		}
		// key!="val"：排除所有该标签等于 val 的时间线。
		fullPrefix := marshalTagValue(append([]byte(nil), keyPrefix...), cf.value)
		return scanExactTagPrefix(search, fullPrefix)
	}

	// 对 !~（且不匹配空串）或 =~（且匹配空串），排除标签存在但不满足过滤条件的时间线。
	scanPrefix := append([]byte(nil), keyPrefix...)
	if cf.isNegative && cf.rePrefix != "" {
		scanPrefix = marshalTagValueNoTrailingSeparator(scanPrefix, cf.rePrefix)
	}
	excluded := make(map[uint64]struct{})
	search.Seek(scanPrefix)
	for search.NextItem() {
		item := search.CurrItem
		if !bytes.HasPrefix(item, scanPrefix) {
			break
		}
		val, tail, err := unmarshalTagValue(item[len(keyPrefix):])
		if err != nil || len(tail) != 8 {
			continue
		}
		if !cf.matchValue(val) {
			excluded[encoding.UnmarshalUint64(tail)] = struct{}{}
		}
	}
	return excluded, search.Error()
}

func scanExactTagPrefix(search *mergeset.TableSearch, prefix []byte) (map[uint64]struct{}, error) {
	result := make(map[uint64]struct{})
	search.Seek(prefix)
	for search.NextItem() {
		item := search.CurrItem
		if !bytes.HasPrefix(item, prefix) {
			break
		}
		tail := item[len(prefix):]
		if len(tail) != 8 {
			continue
		}
		result[encoding.UnmarshalUint64(tail)] = struct{}{}
	}
	return result, search.Error()
}

func scanKeyAllMetricIDs(search *mergeset.TableSearch, keyPrefix []byte) (map[uint64]struct{}, error) {
	result := make(map[uint64]struct{})
	search.Seek(keyPrefix)
	for search.NextItem() {
		item := search.CurrItem
		if !bytes.HasPrefix(item, keyPrefix) {
			break
		}
		_, tail, err := unmarshalTagValue(item[len(keyPrefix):])
		if err != nil || len(tail) != 8 {
			continue
		}
		result[encoding.UnmarshalUint64(tail)] = struct{}{}
	}
	return result, search.Error()
}

func intersectSets(left, right map[uint64]struct{}) map[uint64]struct{} {
	if len(left) > len(right) {
		left, right = right, left
	}
	result := make(map[uint64]struct{}, len(left))
	for item := range left {
		if _, ok := right[item]; ok {
			result[item] = struct{}{}
		}
	}
	return result
}
