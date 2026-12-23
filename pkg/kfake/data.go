package kfake

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/internal/decompress"
	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

var (
	noID   uuid
	crc32c = crc32.MakeTable(crc32.Castagnoli)
)

type (
	uuid [16]byte

	data struct {
		c   *Cluster
		tps tps[partData]

		id2t      map[uuid]string               // topic IDs => topic name
		t2id      map[string]uuid               // topic name => topic IDs
		treplicas map[string]int                // topic name => # replicas
		tcfgs     map[string]map[string]*string // topic name => config name => config value
		tnorms    map[string][]string           // normalized name (. replaced with _) => topic names
	}

	abortedTxnEntry struct {
		producerID  int64
		firstOffset int64 // first data offset of this txn on this partition
		lastOffset  int64 // offset of the abort control record
	}

	// segmentInfo tracks per-segment metadata. Designed for future
	// LRU eviction of per-segment indexes (seg.index = nil to evict,
	// rebuild by reading segment file).
	//
	// File handle strategy: readFile is a lazily-opened read handle
	// for sealed (non-active) segments. The active segment uses
	// pd.activeSegFile for both writes and reads. All I/O runs in
	// the single Cluster.run() goroutine so no locking is needed.
	// readFile is closed on segment trim (trimLeft) and topic delete.
	segmentInfo struct {
		base     int64       // base offset of first batch
		endOff   int64       // offset after last batch (exclusive), 0 while active
		minEpoch int32       // min epoch across all batches
		maxEpoch int32       // max epoch across all batches
		size     int64       // file size in bytes
		index    []batchMeta // per-batch metadata, nil = evicted
		readFile file        // cached read handle for sealed segments, nil = not yet opened

		// maxTimestamp and maxBatch are a real segment's
		// maxTimestampSoFar and maxTimestampAndOffsetSoFar: the max
		// timestamp over every batch in the file, floored at -1, and
		// the first batch in the file to carry it. Unlike the index,
		// they keep counting batches deleted from below the log start
		// offset: their bytes stay in the file until the whole segment
		// goes, and the broker still answers ListOffsets -3 with them.
		// A batch whose max timestamp is below -1 never raises
		// maxTimestamp; when nothing has, maxBatch is the first batch
		// at exactly -1 (the broker searches for its -1 running max),
		// or empty (nbytes 0) if there is none.
		maxTimestamp int64
		maxBatch     batchMeta
		// lastModified is the file's modification time in ms, which a
		// real segment answers as its largest timestamp while no batch
		// has a timestamp at or above zero, and which ListOffsets v0
		// lists by.
		lastModified int64
		// maxEarlierTimestamp is the max of largestTimestamp over this
		// and every earlier segment, so ListOffsets can binary search
		// for the first segment that reaches a timestamp. Set on
		// append; rebuildMaxTimestampMeta recomputes it when segments
		// are dropped or loaded.
		maxEarlierTimestamp int64
	}

	// batchMeta is the in-memory index entry for a batch stored in a segment file.
	batchMeta struct {
		firstOffset         int64 // first record offset
		segPos              int64 // byte position of the entry within segment file
		maxEarlierTimestamp int64 // max timestamp of this and all earlier batches, for ListOffsets binary search
		firstTimestamp      int64
		maxTimestamp        int64
		producerID          int64 // needed for isBatchAborted in compaction
		lastOffsetDelta     int32
		nbytes              int32 // serialized batch size (RecordBatch wire bytes)
		epoch               int32
		numRecords          int32
		inTx                bool // was produced in a transaction, which may have ended
		control             bool // a transaction marker
	}

	partData struct {
		abortedTxns []abortedTxnEntry // sorted by lastOffset, for read_committed fetch
		t           string
		p           int32

		highWatermark    int64
		lastStableOffset int64
		logStartOffset   int64
		epoch            int32 // current epoch
		maxTimestampSeen int64 // max MaxTimestamp across all batches (the running max for maxEarlierTimestamp)
		maxTimestampSeg  int   // index of the segment with the greatest max timestamp, the earliest on a tie
		nbytes           int64

		// PID-based LSO tracking: maps producer ID to earliest
		// uncommitted offset on this partition. LSO = min of all
		// values, or HWM if empty. Replaces per-batch inTx scanning.
		uncommittedPIDs map[int64]int64

		// dirs is the log dir each broker, by node ID, keeps its
		// replica in, which the log dir requests report and move; a
		// broker not here uses the first configured dir.
		dirs map[int32]string

		leader    *broker
		followers followers

		// failed is set when a compaction swap leaves the partition's
		// directories in a state we cannot settle. Like Kafka for a
		// partition on an offline log dir, we then answer produce and
		// fetch with KAFKA_STORAGE_ERROR, and we write nothing to it.
		failed bool

		// swapRetry is set when the next compaction tries to finish the
		// swap that failed the partition. swapSegs and swapBytes are the
		// new files' while they are still beside the live directory.
		swapRetry bool
		swapSegs  []segmentInfo
		swapBytes int64

		watch      map[*watchFetch]struct{}
		shareWatch map[*watchShareFetch]struct{}

		createdAt time.Time
		// rolledAt is when the log last became empty (creation, or the
		// trim or compaction that removed every segment): a real broker
		// then rolls an empty segment, whose modification time
		// ListOffsets v0 lists by while no batch exists.
		rolledAt time.Time

		// Segment state - used in all modes (memFS for in-memory, osFS for disk).
		activeSegFile file          // open handle for active segment
		segments      []segmentInfo // all segments, sorted by base offset
	}

	followers []int32

	partBatch struct {
		kmsg.RecordBatch
		nbytes int
		epoch  int32 // epoch when appended

		// For list offsets, we may need to return the first offset
		// after a given requested timestamp. Client provided
		// timestamps can go forwards and backwards. We answer list
		// offsets with a binary search over the running max of
		// MaxTimestamp: even if this batch has a small timestamp,
		// this is produced _after_ a potentially higher timestamp,
		// so it is after it in the list offset response.
		//
		// When we drop batches, rebuildMaxTimestampMeta recomputes
		// the running max over the batches that remain.
		maxEarlierTimestamp int64

		inTx bool
	}
)

// MarshalText implements encoding.TextMarshaler, encoding uuid as base64.
// This enables uuid as JSON map keys and struct fields.
func (u uuid) MarshalText() ([]byte, error) {
	dst := make([]byte, base64.StdEncoding.EncodedLen(len(u)))
	base64.StdEncoding.Encode(dst, u[:])
	return dst, nil
}

// UnmarshalText implements encoding.TextUnmarshaler, decoding uuid from base64.
func (u *uuid) UnmarshalText(text []byte) error {
	_, err := base64.StdEncoding.Decode(u[:], text)
	return err
}

func (b *partBatch) meta(segPos int64) batchMeta {
	return batchMeta{
		firstOffset:         b.FirstOffset,
		segPos:              segPos,
		maxEarlierTimestamp: b.maxEarlierTimestamp,
		firstTimestamp:      b.FirstTimestamp,
		maxTimestamp:        b.MaxTimestamp,
		producerID:          b.ProducerID,
		lastOffsetDelta:     b.LastOffsetDelta,
		nbytes:              int32(b.nbytes),
		epoch:               b.epoch,
		numRecords:          b.NumRecords,
		inTx:                b.inTx,
		control:             b.Attributes&0x0020 != 0,
	}
}

// normalizeTopicName normalizes a topic name for collision detection.
// Kafka considers topics that differ only in . vs _ as colliding.
func normalizeTopicName(t string) string {
	return strings.ReplaceAll(t, ".", "_")
}

func (d *data) dropNorm(t string) {
	norm := normalizeTopicName(t)
	d.tnorms[norm] = slices.DeleteFunc(d.tnorms[norm], func(n string) bool { return n == t })
	if len(d.tnorms[norm]) == 0 {
		delete(d.tnorms, norm)
	}
}

func (d *data) mkt(t string, nparts, nreplicas int, configs map[string]*string) {
	if d.tps != nil {
		if _, exists := d.tps[t]; exists {
			panic("should have checked existence already")
		}
	}
	var id uuid
	for {
		id = randUUID()
		if _, exists := d.id2t[id]; !exists {
			break
		}
	}

	if nparts < 0 {
		nparts = d.c.cfg.defaultNumParts
	}
	if nreplicas < 0 {
		nreplicas = min(3, len(d.c.bs)) // cluster default
	}
	d.id2t[id] = t
	d.t2id[t] = id
	d.treplicas[t] = nreplicas
	norm := normalizeTopicName(t)
	d.tnorms[norm] = append(d.tnorms[norm], t)
	if configs != nil {
		d.tcfgs[t] = configs
	}
	for i := 0; i < nparts; i++ {
		p := int32(i)
		pd := d.tps.mkp(t, p, d.c.newPartData(p))
		pd.t = t
	}
}

func (c *Cluster) noLeader() *broker {
	return &broker{
		c:    c,
		node: -1,
	}
}

func (c *Cluster) newPartData(p int32) func() *partData {
	return func() *partData {
		return &partData{
			p:          p,
			leader:     c.bs[rand.Intn(len(c.bs))],
			watch:      make(map[*watchFetch]struct{}),
			shareWatch: make(map[*watchShareFetch]struct{}),
			createdAt:  time.Now(),
			rolledAt:   time.Now(),
		}
	}
}

// pushBatch appends a batch to the partition, writing it to the active
// segment file and building a batchMeta index entry. Returns the
// firstOffset assigned to the batch, or -1 if the segment write failed.
//
// If transactional, the producer's PID is registered in uncommittedPIDs
// so the LSO stays at the earliest uncommitted offset.
func (c *Cluster) pushBatch(pd *partData, nbytes int, b kmsg.RecordBatch, inTx bool) int64 {
	b.FirstOffset = pd.highWatermark
	b.PartitionLeaderEpoch = pd.epoch

	// A blackholed cluster skips the segment write and index but keeps
	// the offset, txn, and lso accounting below, so the producer still
	// sees a well formed response.
	if !c.cfg.blackholeProduce {
		maxEarlierTimestamp := b.MaxTimestamp
		if pd.hasBatches() && pd.maxTimestampSeen > maxEarlierTimestamp {
			maxEarlierTimestamp = pd.maxTimestampSeen
		}

		// Build the partBatch for segment encoding
		pb := &partBatch{
			RecordBatch:         b,
			nbytes:              nbytes,
			epoch:               pd.epoch,
			maxEarlierTimestamp: maxEarlierTimestamp,
			inTx:                inTx,
		}

		// Write to segment file and build index entry.
		// persistBatchToSegment creates the segment if needed.
		segPos := c.persistBatchToSegment(pd, pb)
		if segPos < 0 {
			return -1
		}
		active := &pd.segments[len(pd.segments)-1]
		meta := pb.meta(segPos)
		active.index = append(active.index, meta)
		active.updateEpochRange(pd.epoch)
		active.updateMaxBatch(meta, segPos == 0)
		active.lastModified = time.Now().UnixMilli()
		if n := len(pd.segments); n > 1 {
			active.maxEarlierTimestamp = max(active.largestTimestamp(), pd.segments[n-2].maxEarlierTimestamp)
		} else {
			active.maxEarlierTimestamp = active.largestTimestamp()
		}
		if active.maxTimestamp > pd.segments[pd.maxTimestampSeg].maxTimestamp {
			pd.maxTimestampSeg = len(pd.segments) - 1
		}
		pd.maxTimestampSeen = maxEarlierTimestamp
	}

	firstOffset := b.FirstOffset
	pd.highWatermark += int64(b.NumRecords)
	if inTx {
		if pd.uncommittedPIDs == nil {
			pd.uncommittedPIDs = make(map[int64]int64)
		}
		if existing, ok := pd.uncommittedPIDs[b.ProducerID]; !ok || b.FirstOffset < existing {
			pd.uncommittedPIDs[b.ProducerID] = b.FirstOffset
		}
	}
	if len(pd.uncommittedPIDs) == 0 {
		pd.lastStableOffset += int64(b.NumRecords)
	}
	pd.nbytes += int64(nbytes)
	for w := range pd.watch {
		w.push(pd, nbytes, inTx)
	}
	for w := range pd.shareWatch {
		w.fire()
	}
	return firstOffset
}

// updateMaxBatch folds a batch into the segment's maxTimestamp and
// maxBatch. first is true for the batch at the start of the file. On a
// tie the earlier batch keeps maxBatch, as on a real broker.
func (si *segmentInfo) updateMaxBatch(m batchMeta, first bool) {
	if first {
		si.maxTimestamp = -1
		si.maxBatch = batchMeta{}
	}
	switch {
	case m.maxTimestamp > si.maxTimestamp:
		si.maxTimestamp = m.maxTimestamp
		si.maxBatch = m
	case m.maxTimestamp == -1 && si.maxBatch.nbytes == 0:
		si.maxBatch = m
	}
}

// largestTimestamp is what a real segment's largestTimestamp answers:
// the max batch timestamp, or the file's modification time while no
// batch has a timestamp at or above zero.
func (si *segmentInfo) largestTimestamp() int64 {
	if si.maxTimestamp >= 0 {
		return si.maxTimestamp
	}
	return si.lastModified
}

// updateEpochRange updates the segment's min/max epoch from a batch epoch.
func (si *segmentInfo) updateEpochRange(epoch int32) {
	if len(si.index) <= 1 {
		si.minEpoch = epoch
		si.maxEpoch = epoch
	} else {
		if epoch < si.minEpoch {
			si.minEpoch = epoch
		}
		if epoch > si.maxEpoch {
			si.maxEpoch = epoch
		}
	}
}

// maxTimestampSegment returns the index of the segment with the greatest
// max timestamp, the earliest on a tie, or -1 if there are no segments.
// This is the segment a real broker answers ListOffsets -3 from.
func (pd *partData) maxTimestampSegment() int {
	if len(pd.segments) == 0 {
		return -1
	}
	return pd.maxTimestampSeg
}

// rebuildMaxTimestampMeta rebuilds each batch's maxEarlierTimestamp, each
// segment's maxEarlierTimestamp, maxTimestampSeg, and maxTimestampSeen
// from the batchMeta index and the segments' max batches. Called after
// loading segments from disk and after batches are dropped, so the
// running max only covers batches that still exist.
func (pd *partData) rebuildMaxTimestampMeta() {
	pd.maxTimestampSeg = 0
	for si := range pd.segments {
		seg := &pd.segments[si]
		seg.maxEarlierTimestamp = seg.largestTimestamp()
		if si > 0 {
			seg.maxEarlierTimestamp = max(seg.maxEarlierTimestamp, pd.segments[si-1].maxEarlierTimestamp)
		}
		if seg.maxTimestamp > pd.segments[pd.maxTimestampSeg].maxTimestamp {
			pd.maxTimestampSeg = si
		}
	}
	pd.maxTimestampSeen = 0
	first := true
	pd.eachBatchMeta(func(_, _ int, m *batchMeta) bool {
		if first || m.maxTimestamp > pd.maxTimestampSeen {
			pd.maxTimestampSeen = m.maxTimestamp
		}
		first = false
		m.maxEarlierTimestamp = pd.maxTimestampSeen
		return true
	})
}

// hasBatches returns true if there is at least one batch in any segment.
func (pd *partData) hasBatches() bool {
	for i := range pd.segments {
		if len(pd.segments[i].index) > 0 {
			return true
		}
	}
	return false
}

// hasNBatches returns true if there are at least n batches across all segments.
func (pd *partData) hasNBatches(n int) bool {
	count := 0
	for i := range pd.segments {
		count += len(pd.segments[i].index)
		if count >= n {
			return true
		}
	}
	return false
}

// totalBatches returns the total number of batches across all segments.
func (pd *partData) totalBatches() int {
	n := 0
	for i := range pd.segments {
		n += len(pd.segments[i].index)
	}
	return n
}

// pruneEmptySegments removes segments with no index entries (entirely
// corrupt segment files). Must be called after loading before any code
// that indexes into segment indices.
func (pd *partData) pruneEmptySegments() {
	n := 0
	for i := range pd.segments {
		if len(pd.segments[i].index) > 0 {
			pd.segments[n] = pd.segments[i]
			n++
		}
	}
	pd.segments = pd.segments[:n]
}

// eachBatchMeta calls fn for each batchMeta across all segments.
func (pd *partData) eachBatchMeta(fn func(segIdx, metaIdx int, m *batchMeta) bool) {
	for si := range pd.segments {
		seg := &pd.segments[si]
		for mi := range seg.index {
			if !fn(si, mi, &seg.index[mi]) {
				return
			}
		}
	}
}

// findBatchMeta does a two-level binary search for the first batch where
// field(batch) >= target. The field must be monotonically non-decreasing
// across batches (e.g. epoch). Returns (-1, -1, nil) if no batch
// satisfies the condition.
func (pd *partData) findBatchMeta(target int64, field func(*batchMeta) int64) (segIdx, metaIdx int, meta *batchMeta) {
	// Level 1: find first segment whose last batch has field >= target.
	si := sort.Search(len(pd.segments), func(i int) bool {
		seg := &pd.segments[i]
		return len(seg.index) > 0 && field(&seg.index[len(seg.index)-1]) >= target
	})
	if si >= len(pd.segments) {
		return -1, -1, nil
	}
	// Level 2: find first batch in that segment with field >= target.
	seg := &pd.segments[si]
	mi := sort.Search(len(seg.index), func(i int) bool {
		return field(&seg.index[i]) >= target
	})
	if mi >= len(seg.index) {
		return -1, -1, nil
	}
	return si, mi, &seg.index[mi]
}

// searchOffset finds the batch containing offset o in the batchMeta index.
// Uses a two-level binary search: first find the segment (by base offset),
// then search within that segment's index.
//
// segIdx, metaIdx: position of the found batch within pd.segments
// found: if the offset was found
// atEnd: if true, the requested offset is at or past the HWM - "requesting at the end, wait"
func (pd *partData) searchOffset(o int64) (segIdx, metaIdx int, found, atEnd bool) {
	if o < pd.logStartOffset || o > pd.highWatermark {
		return 0, 0, false, false
	}
	if len(pd.segments) == 0 || !pd.hasBatches() {
		return 0, 0, false, o == pd.logStartOffset
	}

	// Check if at the end (at or past last batch's end offset).
	lastSeg := &pd.segments[len(pd.segments)-1]
	if len(lastSeg.index) > 0 {
		lastMeta := &lastSeg.index[len(lastSeg.index)-1]
		if endOff := lastMeta.firstOffset + int64(lastMeta.lastOffsetDelta) + 1; o >= endOff {
			return 0, 0, false, true
		}
	}

	// Level 1: binary search for the segment containing offset o.
	// sort.Search returns the first segment whose base is > o; we want
	// the segment before that (the last segment whose base <= o).
	si := max(sort.Search(len(pd.segments), func(i int) bool {
		return pd.segments[i].base > o
	})-1, 0)

	// Level 2: binary search within the segment's index.
	idx := &pd.segments[si].index
	mi, ok := sort.Find(len(*idx), func(i int) int {
		m := &(*idx)[i]
		if o < m.firstOffset {
			return -1
		}
		if o >= m.firstOffset+int64(m.lastOffsetDelta)+1 {
			return 1
		}
		return 0
	})

	// After compaction, offsets may land in gaps between batches.
	// Skip forward to the next available batch in this or later segments.
	if !ok {
		if mi < len(*idx) {
			return si, mi, true, false
		}
		// Past end of this segment's index - try next segment.
		for si++; si < len(pd.segments); si++ {
			if len(pd.segments[si].index) > 0 {
				return si, 0, true, false
			}
		}
		return 0, 0, false, false
	}
	return si, mi, true, false
}

// trimLeft moves the log start offset to start and drops what lies below it,
// and returns whether it did. We save the log start offset before we delete
// any segment file, so a crash never restarts the log below it; if the save
// fails, nothing moves.
func (c *Cluster) trimLeft(pd *partData, start int64) bool {
	prev := pd.logStartOffset
	pd.logStartOffset = start
	if !c.persistLogStart(pd) {
		pd.logStartOffset = prev
		return false
	}
	c.dropBelowLogStart(pd)
	pd.recalculateLSO()
	return true
}

// dropBelowLogStart drops the batches below the log start offset from the
// index, and deletes the segment files left with none.
func (c *Cluster) dropBelowLogStart(pd *partData) {
	pdir := c.partDir(pd)
outer:
	for len(pd.segments) > 0 {
		seg := &pd.segments[0]
		for len(seg.index) > 0 {
			m := &seg.index[0]
			finRec := m.firstOffset + int64(m.lastOffsetDelta)
			if finRec >= pd.logStartOffset {
				break outer
			}
			pd.nbytes -= int64(m.nbytes)
			seg.index = seg.index[1:]
		}
		if seg.readFile != nil {
			seg.readFile.Close()
		}
		c.fs.Remove(filepath.Join(pdir, segmentFileName(seg.base)))
		pd.segments = pd.segments[1:]
	}
	// If all segments were trimmed, close active handles
	// so the next produce creates fresh files.
	if len(pd.segments) == 0 {
		pd.closeActiveFiles(false)
		pd.rolledAt = time.Now()
	}
	pd.rebuildMaxTimestampMeta()
	pd.trimAbortedTxns()
}

// legacyOffsetsBefore answers ListOffsets v0 the way a broker that still
// served it did (UnifiedLog.legacyFetchOffsetsBefore): up to maxNum
// offsets, descending, from the start offset of each segment last
// modified at or before ts, plus the log end offset as of now. -1 lists
// from the end, -2 from the start.
func (pd *partData) legacyOffsetsBefore(ts int64, maxNum int32) []int64 {
	type offsetTime struct{ offset, modified int64 }
	var entries []offsetTime
	for i := range pd.segments {
		seg := &pd.segments[i]
		entries = append(entries, offsetTime{max(seg.base, pd.logStartOffset), seg.lastModified})
	}
	if len(pd.segments) == 0 {
		entries = append(entries, offsetTime{pd.logStartOffset, pd.rolledAt.UnixMilli()})
	} else {
		entries = append(entries, offsetTime{pd.highWatermark, time.Now().UnixMilli()})
	}
	start := len(entries) - 1
	switch ts {
	case -1:
	case -2:
		start = 0
	default:
		for start >= 0 && entries[start].modified > ts {
			start--
		}
	}
	var offsets []int64
	for ; start >= 0 && int32(len(offsets)) < maxNum; start-- {
		offsets = append(offsets, entries[start].offset)
	}
	return offsets
}

func (pd *partData) closeActiveFiles(doSync bool) (err error) {
	if pd.activeSegFile != nil {
		if doSync {
			err = pd.activeSegFile.Sync()
		}
		pd.activeSegFile.Close()
		pd.activeSegFile = nil
	}
	return err
}

// closeAllFiles closes active write handles and all cached read handles.
// Used on shutdown and topic deletion.
func (pd *partData) closeAllFiles(doSync bool) error {
	err := pd.closeActiveFiles(doSync)
	for i := range pd.segments {
		if pd.segments[i].readFile != nil {
			pd.segments[i].readFile.Close()
			pd.segments[i].readFile = nil
		}
	}
	return err
}

// recalculateLSO recalculates the last stable offset from uncommittedPIDs.
// LSO = min of all uncommittedPIDs values, or HWM if empty. Like Kafka, we
// never put it below the log start offset: a read_committed consumer
// listing the latest offset must get one it can fetch.
func (pd *partData) recalculateLSO() {
	lso := pd.highWatermark
	for _, off := range pd.uncommittedPIDs {
		if off < lso {
			lso = off
		}
	}
	pd.lastStableOffset = max(lso, pd.logStartOffset)
}

/////////////
// CONFIGS //
/////////////

// brokerConfigs calls fn for all:
//   - static broker configs (read only)
//   - default configs
//   - dynamic broker configs
func (c *Cluster) brokerConfigs(node int32, fn func(k string, v *string, src kmsg.ConfigSource, sensitive bool)) {
	if node >= 0 && c.nodeBroker(node) != nil {
		id := strconv.Itoa(int(node))
		fn("broker.id", &id, kmsg.ConfigSourceStaticBrokerConfig, false)
	}
	for _, c := range []struct {
		k    string
		v    string
		sens bool
	}{
		{k: "broker.rack", v: "krack"},
		{k: "sasl.enabled.mechanisms", v: "PLAIN,SCRAM-SHA-256,SCRAM-SHA-512"},
		{k: "super.users", sens: true},
	} {
		v := c.v
		fn(c.k, &v, kmsg.ConfigSourceStaticBrokerConfig, c.sens)
	}

	for k, v := range configDefaults {
		if _, ok := validBrokerConfigs[k]; ok {
			// The session timeout options change these defaults.
			switch k {
			case "group.min.session.timeout.ms":
				v = strconv.Itoa(int(c.cfg.minSessionTimeout.Milliseconds()))
			case "group.max.session.timeout.ms":
				v = strconv.Itoa(int(c.cfg.maxSessionTimeout.Milliseconds()))
			}
			fn(k, &v, kmsg.ConfigSourceDefaultConfig, false)
		}
	}
	// Kafka has no default for these two, and falls back to
	// log.retention.hours and log.roll.hours.
	for _, k := range []string{"log.retention.ms", "log.roll.ms"} {
		fn(k, nil, kmsg.ConfigSourceDefaultConfig, false)
	}

	for k, v := range c.bcfgs {
		fn(k, v, kmsg.ConfigSourceDynamicBrokerConfig, false)
	}
}

// configs calls fn for all
//   - static broker configs (read only)
//   - default configs
//   - dynamic broker configs
//   - dynamic topic configs
//
// This differs from brokerConfigs by also including dynamic topic configs.
func (d *data) configs(t string, fn func(k string, v *string, src kmsg.ConfigSource, sensitive bool)) {
	for k, v := range configDefaults {
		if _, ok := validTopicConfigs[k]; ok {
			v := v
			fn(k, &v, kmsg.ConfigSourceDefaultConfig, false)
		}
	}
	for k, v := range d.c.bcfgs {
		if topicEquiv, ok := validBrokerConfigs[k]; ok && topicEquiv != "" {
			fn(topicEquiv, v, kmsg.ConfigSourceDynamicBrokerConfig, false)
		}
	}
	for k, v := range d.tcfgs[t] {
		fn(k, v, kmsg.ConfigSourceDynamicTopicConfig, false)
	}
}

// alterResource is one resource of an AlterConfigs or IncrementalAlterConfigs
// request, for alterConfigsPrecheck: its config names, and the names whose
// op sets a null value.
type alterResource struct {
	typ   kmsg.ConfigResourceType
	name  string
	keys  []string
	nulls []string
}

// alterConfigsPrecheck returns, per resource, the INVALID_REQUEST message
// Kafka answers before it authorizes the resource, or "": every copy of a
// resource listed twice, a config named twice, and a null value.
func alterConfigsPrecheck(rs []alterResource) []string {
	msgs := make([]string, len(rs))
	type id struct {
		typ  kmsg.ConfigResourceType
		name string
	}
	first := make(map[id]int, len(rs))
	for i, r := range rs {
		if j, ok := first[id{r.typ, r.name}]; ok {
			msgs[i] = "Each resource must appear at most once."
			msgs[j] = msgs[i]
			continue
		}
		first[id{r.typ, r.name}] = i
	}
	for i, r := range rs {
		if msgs[i] != "" {
			continue
		}
		if len(r.keys) != len(slices.Compact(slices.Sorted(slices.Values(r.keys)))) {
			msgs[i] = "Error due to duplicate config keys"
		} else if len(r.nulls) > 0 {
			msgs[i] = "Null value not supported for : " + strings.Join(r.nulls, ", ")
		}
	}
	return msgs
}

// configListOp applies an APPEND or SUBTRACT of val, a comma separated list,
// to the list config current, which is def when unset. As in Kafka, APPEND
// adds each value not already present, and SUBTRACT removes one occurrence of
// each value. The caller rejects a nil val.
func configListOp(op kmsg.IncrementalAlterConfigOp, current *string, def string, val *string) *string {
	cur := def
	if current != nil {
		cur = *current
	}
	var parts []string
	for _, p := range strings.Split(cur, ",") {
		if p != "" {
			parts = append(parts, p)
		}
	}
	var vals []string // like Java's split, which drops trailing empty values
	if t := strings.TrimRight(*val, ","); t != "" || *val == "" {
		vals = strings.Split(t, ",")
	}
	for _, v := range vals {
		i := slices.Index(parts, v)
		switch {
		case op == kmsg.IncrementalAlterConfigOpAppend && i < 0:
			parts = append(parts, v)
		case op == kmsg.IncrementalAlterConfigOpSubtract && i >= 0:
			parts = slices.Delete(parts, i, i+1)
		}
	}
	s := strings.Join(parts, ",")
	return &s
}

// isListConfig returns whether the named config is a list type.
func isListConfig(name string) bool {
	ct, ok := configTypes[name]
	return ok && ct == kmsg.ConfigTypeList
}

// validateBrokerConfig returns whether v is a valid value for broker config k:
// a value of the key's type, and for the two intervals we start tickers with
// and producer.id.expiration.ms, one Kafka accepts. A key we do not know
// accepts any value.
func validateBrokerConfig(k string, v *string) bool {
	if v == nil {
		return true
	}
	if !validConfigType(k, *v) {
		return false
	}
	switch k {
	case "log.cleaner.backoff.ms": // Kafka: at least 0
		n, _ := strconv.ParseInt(*v, 10, 64)
		return n >= 0
	case "controller.max.records.per.batch", "offsets.retention.minutes", "offsets.retention.check.interval.ms", "producer.id.expiration.ms", "socket.request.max.bytes": // Kafka: at least 1
		n, _ := strconv.ParseInt(*v, 10, 64)
		return n >= 1
	}
	return true
}

// validConfigType returns whether v parses as the type of config k. A key
// with no type, or a type we do not parse, accepts any value.
func validConfigType(k, v string) bool {
	var err error
	switch configTypes[k] {
	case kmsg.ConfigTypeInt:
		_, err = strconv.ParseInt(v, 10, 32)
	case kmsg.ConfigTypeLong:
		_, err = strconv.ParseInt(v, 10, 64)
	default: // Boolean, String, List, etc. accept any string value
	}
	return err == nil
}

// validTopicConfig returns whether v is a valid value for topic config k:
// non-nil, and of the key's type if we know the key. We accept any name,
// so that you can stub configs we do not model.
func validTopicConfig(k string, v *string) bool {
	if v == nil {
		return false
	}
	if _, ok := validTopicConfigs[k]; !ok {
		return true
	}
	return validConfigType(k, *v)
}

// setTopicConfig sets a topic config, or with dry, only returns whether the
// value is valid.
func (d *data) setTopicConfig(t, k string, v *string, dry bool) bool {
	if dry {
		return validTopicConfig(k, v)
	}
	if _, ok := d.tcfgs[t]; !ok {
		d.tcfgs[t] = make(map[string]*string)
	}
	d.tcfgs[t][k] = v
	return true
}

// All valid topic configs we support, as well as the equivalent broker
// config if there is one.
var validTopicConfigs = map[string]string{
	"cleanup.policy":         "",
	"compression.type":       "compression.type",
	"delete.retention.ms":    "",
	"kfake.is_internal":      "",
	"max.message.bytes":      "message.max.bytes",
	"message.timestamp.type": "log.message.timestamp.type",
	"min.insync.replicas":    "min.insync.replicas",
	"retention.bytes":        "log.retention.bytes",
	"retention.ms":           "log.retention.ms",
	"segment.bytes":          "log.segment.bytes",
	"segment.ms":             "log.roll.ms",
}

// topicDefaultSynonyms names the broker static default each topic config
// falls back to in Kafka, which is at our default for the topic config. Kafka
// lists log.retention.hours and log.roll.hours, 168 by default, only after a
// log.retention.ms or log.roll.ms synonym, since those two have no default.
var topicDefaultSynonyms = map[string]struct {
	k     string
	hours bool
}{
	"cleanup.policy":         {k: "log.cleanup.policy"},
	"compression.type":       {k: "compression.type"},
	"delete.retention.ms":    {k: "log.cleaner.delete.retention.ms"},
	"max.message.bytes":      {k: "message.max.bytes"},
	"message.timestamp.type": {k: "log.message.timestamp.type"},
	"min.insync.replicas":    {k: "min.insync.replicas"},
	"retention.bytes":        {k: "log.retention.bytes"},
	"retention.ms":           {k: "log.retention.hours", hours: true},
	"segment.bytes":          {k: "log.segment.bytes"},
	"segment.ms":             {k: "log.roll.hours", hours: true},
}

// All valid broker configs we support, as well as their equivalent
// topic config if there is one.
var validBrokerConfigs = map[string]string{
	"broker.id":                                 "",
	"broker.rack":                               "",
	"compression.type":                          "compression.type",
	"connections.max.reauth.ms":                 "",
	"controller.max.records.per.batch":          "",
	"default.replication.factor":                "",
	"fetch.max.bytes":                           "",
	"max.incremental.fetch.session.cache.slots": "",
	"group.consumer.heartbeat.interval.ms":      "",
	"group.consumer.session.timeout.ms":         "",
	"group.consumer.max.size":                   "",
	"group.max.size":                            "",
	"group.min.session.timeout.ms":              "",
	"group.max.session.timeout.ms":              "",
	"log.cleaner.backoff.ms":                    "",
	"log.dir":                                   "",
	"log.message.timestamp.type":                "message.timestamp.type",
	"transaction.max.timeout.ms":                "",
	"transactional.id.expiration.ms":            "",
	"producer.id.expiration.ms":                 "",
	"log.retention.bytes":                       "retention.bytes",
	"log.retention.ms":                          "retention.ms",
	"log.segment.bytes":                         "segment.bytes",
	"log.roll.ms":                               "segment.ms",
	"message.max.bytes":                         "max.message.bytes",
	"min.insync.replicas":                       "min.insync.replicas",
	"offsets.retention.minutes":                 "",
	"offset.retention.ms":                       "",
	"offsets.retention.check.interval.ms":       "",
	"sasl.enabled.mechanisms":                   "",
	"socket.request.max.bytes":                  "",
	"group.share.heartbeat.interval.ms":         "",
	"group.share.session.timeout.ms":            "",
	"group.share.delivery.count.limit":          "",
	"group.share.record.lock.duration.ms":       "",
	"share.record.lock.sweep.interval.ms":       "",
	"group.share.partition.max.record.locks":    "",
	"group.share.max.share.sessions":            "",
	"group.share.max.size":                      "",
	"state.log.compact.bytes":                   "",
	"super.users":                               "",
}

// validGroupConfigs is the set of per-group configs accepted by
// IncrementalAlterConfigs with GROUP resource type. These are the
// UNPREFIXED names -- the "group." prefix belongs to the broker-level
// defaults in validBrokerConfigs. Real Kafka returns INVALID_CONFIG
// for unknown names here.
var validGroupConfigs = map[string]bool{
	"consumer.session.timeout.ms":      true,
	"consumer.heartbeat.interval.ms":   true,
	"share.auto.offset.reset":          true,
	"share.isolation.level":            true,
	"share.record.lock.duration.ms":    true,
	"share.delivery.count.limit":       true,
	"share.session.timeout.ms":         true,
	"share.heartbeat.interval.ms":      true,
	"share.partition.max.record.locks": true,
	"share.renew.acknowledge.enable":   true,
}

// groupConfigDefaults are the defaults of the group configs that have no
// broker config to fall back to.
var groupConfigDefaults = map[string]string{
	"share.auto.offset.reset":        "latest",
	"share.isolation.level":          "read_uncommitted",
	"share.renew.acknowledge.enable": "true",
}

// validClientMetricsConfigs is the set of keys a KIP-714 client metrics
// subscription accepts, a CLIENT_METRICS config resource, with the default
// we describe when a key is unset. The metrics and match values are comma
// separated lists.
var validClientMetricsConfigs = map[string]string{
	"metrics":     "",
	"interval.ms": "300000",
	"match":       "",
}

// validClientMetricsMatchKeys are the client properties a subscription's
// match config can select on, each as key=regex.
var validClientMetricsMatchKeys = map[string]bool{
	"client_instance_id":      true,
	"client_id":               true,
	"client_software_name":    true,
	"client_software_version": true,
	"client_source_address":   true,
	"client_source_port":      true,
}

// validateClientMetricsConfig returns the error Kafka answers for setting k
// to v on a client metrics subscription, or nil if the value is valid. Kafka
// answers INVALID_REQUEST for an unknown key or an interval outside 100ms to
// one hour, and INVALID_CONFIG for a value that does not parse: a nil value,
// a non-integer interval, or a match entry that is not key=regex with a
// known key.
func validateClientMetricsConfig(k string, v *string) *kerr.Error {
	if _, ok := validClientMetricsConfigs[k]; !ok {
		return kerr.InvalidRequest
	}
	if v == nil {
		return kerr.InvalidConfig
	}
	switch k {
	case "interval.ms":
		n, err := strconv.Atoi(strings.TrimSpace(*v))
		if err != nil {
			return kerr.InvalidConfig
		}
		if n < 100 || n > 3600000 {
			return kerr.InvalidRequest
		}
	case "match":
		for _, m := range splitConfigList(v) {
			// Kafka splits at the first =, so the regex can hold
			// one (KAFKA-21041).
			k, re, ok := strings.Cut(m, "=")
			if !ok || !validClientMetricsMatchKeys[strings.TrimSpace(k)] {
				return kerr.InvalidConfig
			}
			if _, err := regexp.Compile(strings.TrimSpace(re)); err != nil {
				return kerr.InvalidConfig
			}
		}
	}
	return nil
}

const (
	defLogDir          = "/mem/kfake"
	defMaxMessageBytes = 1048588
	defMaxRequestBytes = 100 << 20 // Kafka's socket.request.max.bytes default
)

// defHeartbeatInterval is the default group.consumer.heartbeat.interval.ms.
// This is 5s, the same as Kafka; you lower it with the config itself.
const defHeartbeatInterval = 5000

// defSessionTimeout is the default group.consumer.session.timeout.ms.
const defSessionTimeout = 45000

// Default topic and broker configs. Topic/broker pairs that share the same
// underlying setting (e.g. max.message.bytes / message.max.bytes) both
// appear here so that DescribeConfigs returns the correct default for
// whichever name is queried.
var configDefaults = map[string]string{
	"cleanup.policy":         "delete",
	"compression.type":       "producer",
	"delete.retention.ms":    "86400000",
	"max.message.bytes":      strconv.Itoa(defMaxMessageBytes),
	"message.timestamp.type": "CreateTime",
	"min.insync.replicas":    "1",
	"retention.bytes":        "-1",
	"retention.ms":           "604800000",

	"segment.bytes": strconv.Itoa(100 << 20),
	"segment.ms":    "604800000",

	"transaction.max.timeout.ms":     "900000",
	"transactional.id.expiration.ms": "604800000",
	"producer.id.expiration.ms":      "86400000",

	"state.log.compact.bytes": "10485760",

	"connections.max.reauth.ms":                 "0",
	"controller.max.records.per.batch":          "10000",
	"default.replication.factor":                "3",
	"fetch.max.bytes":                           "57671680",
	"log.cleaner.backoff.ms":                    "3600000",
	"max.incremental.fetch.session.cache.slots": strconv.Itoa(defMaxFetchSessionCacheSlots),
	"group.consumer.heartbeat.interval.ms":      strconv.Itoa(defHeartbeatInterval),
	"group.consumer.session.timeout.ms":         strconv.Itoa(defSessionTimeout),
	"group.consumer.max.size":                   "2147483647",
	"group.max.size":                            "2147483647",
	"group.min.session.timeout.ms":              "6000",
	"group.max.session.timeout.ms":              "1800000",
	"log.dir":                                   defLogDir,
	"log.segment.bytes":                         strconv.Itoa(100 << 20),
	"log.message.timestamp.type":                "CreateTime",
	"log.retention.bytes":                       "-1",
	"message.max.bytes":                         strconv.Itoa(defMaxMessageBytes),
	"offsets.retention.minutes":                 "10080",
	"offsets.retention.check.interval.ms":       "600000",
	"socket.request.max.bytes":                  strconv.Itoa(defMaxRequestBytes),
	"group.share.heartbeat.interval.ms":         strconv.Itoa(defHeartbeatInterval),
	"group.share.session.timeout.ms":            "45000",
	"group.share.delivery.count.limit":          "5",
	"group.share.record.lock.duration.ms":       "30000",
	"share.record.lock.sweep.interval.ms":       "5000",
	"group.share.partition.max.record.locks":    "2000",
	"group.share.max.share.sessions":            "2000",
	"group.share.max.size":                      "200",
}

// configTypes maps config names to their data types for DescribeConfigs v3+.
var configTypes = map[string]kmsg.ConfigType{
	"broker.id":                                 kmsg.ConfigTypeInt,
	"broker.rack":                               kmsg.ConfigTypeString,
	"cleanup.policy":                            kmsg.ConfigTypeList,
	"compression.type":                          kmsg.ConfigTypeString,
	"connections.max.reauth.ms":                 kmsg.ConfigTypeLong,
	"controller.max.records.per.batch":          kmsg.ConfigTypeInt,
	"default.replication.factor":                kmsg.ConfigTypeInt,
	"delete.retention.ms":                       kmsg.ConfigTypeLong,
	"fetch.max.bytes":                           kmsg.ConfigTypeInt,
	"max.incremental.fetch.session.cache.slots": kmsg.ConfigTypeInt,
	"group.consumer.heartbeat.interval.ms":      kmsg.ConfigTypeInt,
	"interval.ms":                               kmsg.ConfigTypeInt,
	"consumer.session.timeout.ms":               kmsg.ConfigTypeInt,
	"consumer.heartbeat.interval.ms":            kmsg.ConfigTypeInt,
	"share.auto.offset.reset":                   kmsg.ConfigTypeString,
	"share.isolation.level":                     kmsg.ConfigTypeString,
	"share.record.lock.duration.ms":             kmsg.ConfigTypeInt,
	"share.delivery.count.limit":                kmsg.ConfigTypeInt,
	"share.session.timeout.ms":                  kmsg.ConfigTypeInt,
	"share.heartbeat.interval.ms":               kmsg.ConfigTypeInt,
	"share.partition.max.record.locks":          kmsg.ConfigTypeInt,
	"share.renew.acknowledge.enable":            kmsg.ConfigTypeBoolean,
	"match":                                     kmsg.ConfigTypeList,
	"metrics":                                   kmsg.ConfigTypeList,
	"group.consumer.session.timeout.ms":         kmsg.ConfigTypeInt,
	"group.consumer.max.size":                   kmsg.ConfigTypeInt,
	"group.max.size":                            kmsg.ConfigTypeInt,
	"group.min.session.timeout.ms":              kmsg.ConfigTypeInt,
	"group.max.session.timeout.ms":              kmsg.ConfigTypeInt,
	"log.cleaner.backoff.ms":                    kmsg.ConfigTypeLong,
	"log.dir":                                   kmsg.ConfigTypeString,
	"log.segment.bytes":                         kmsg.ConfigTypeInt,
	"log.roll.ms":                               kmsg.ConfigTypeLong,
	"log.message.timestamp.type":                kmsg.ConfigTypeString,
	"log.retention.bytes":                       kmsg.ConfigTypeLong,
	"log.retention.ms":                          kmsg.ConfigTypeLong,
	"max.message.bytes":                         kmsg.ConfigTypeInt,
	"message.max.bytes":                         kmsg.ConfigTypeInt,
	"message.timestamp.type":                    kmsg.ConfigTypeString,
	"min.insync.replicas":                       kmsg.ConfigTypeInt,
	"offset.retention.ms":                       kmsg.ConfigTypeLong,
	"offsets.retention.minutes":                 kmsg.ConfigTypeInt,
	"offsets.retention.check.interval.ms":       kmsg.ConfigTypeLong,
	"retention.bytes":                           kmsg.ConfigTypeLong,
	"retention.ms":                              kmsg.ConfigTypeLong,
	"segment.bytes":                             kmsg.ConfigTypeInt,
	"segment.ms":                                kmsg.ConfigTypeLong,
	"sasl.enabled.mechanisms":                   kmsg.ConfigTypeList,
	"socket.request.max.bytes":                  kmsg.ConfigTypeInt,
	"group.share.heartbeat.interval.ms":         kmsg.ConfigTypeInt,
	"group.share.session.timeout.ms":            kmsg.ConfigTypeInt,
	"group.share.delivery.count.limit":          kmsg.ConfigTypeInt,
	"group.share.record.lock.duration.ms":       kmsg.ConfigTypeInt,
	"share.record.lock.sweep.interval.ms":       kmsg.ConfigTypeLong,
	"group.share.partition.max.record.locks":    kmsg.ConfigTypeInt,
	"group.share.max.share.sessions":            kmsg.ConfigTypeInt,
	"group.share.max.size":                      kmsg.ConfigTypeInt,
	"state.log.compact.bytes":                   kmsg.ConfigTypeLong,
	"transaction.max.timeout.ms":                kmsg.ConfigTypeInt,
	"transactional.id.expiration.ms":            kmsg.ConfigTypeInt,
	"producer.id.expiration.ms":                 kmsg.ConfigTypeInt,
}

// configDocs is the documentation DescribeConfigs v3+ answers for each config
// we know, when the request sets IncludeDocumentation. As in Kafka,
// super.users, which only Kafka's authorizer reads, has none.
var configDocs = map[string]string{
	"broker.id":                                 "This broker's ID.",
	"broker.rack":                               "This broker's rack.",
	"cleanup.policy":                            "Delete or compact old log segments.",
	"compression.type":                          "Compression codec for stored batches.",
	"connections.max.reauth.ms":                 "Longest a SASL session lasts before reauthentication.",
	"consumer.heartbeat.interval.ms":            "Heartbeat interval for this consumer group.",
	"consumer.session.timeout.ms":               "Session timeout for this consumer group.",
	"controller.max.records.per.batch":          "Most records the controller writes in a batch.",
	"default.replication.factor":                "Replication factor for auto-created topics.",
	"delete.retention.ms":                       "How long compaction keeps tombstones.",
	"fetch.max.bytes":                           "Most bytes a fetch response returns.",
	"group.consumer.heartbeat.interval.ms":      "Heartbeat interval for consumer groups.",
	"group.consumer.max.size":                   "Most members in a consumer group.",
	"group.consumer.session.timeout.ms":         "Session timeout for consumer groups.",
	"group.max.session.timeout.ms":              "Longest session timeout a classic group member may use.",
	"group.max.size":                            "Most members in a classic group.",
	"group.min.session.timeout.ms":              "Shortest session timeout a classic group member may use.",
	"group.share.delivery.count.limit":          "Most deliveries of a record to a share group.",
	"group.share.heartbeat.interval.ms":         "Heartbeat interval for share groups.",
	"group.share.max.share.sessions":            "Most share sessions per broker.",
	"group.share.max.size":                      "Most members in a share group.",
	"group.share.partition.max.record.locks":    "Most acquired records per share partition.",
	"group.share.record.lock.duration.ms":       "How long a record stays acquired by a share consumer.",
	"group.share.session.timeout.ms":            "Session timeout for share groups.",
	"interval.ms":                               "How often clients push metrics.",
	"kfake.is_internal":                         "Whether kfake reports this topic as internal.",
	"log.cleaner.backoff.ms":                    "How long the cleaner sleeps when no log needs compacting.",
	"log.dir":                                   "Directory for log data.",
	"log.message.timestamp.type":                "Default timestamp type for topics.",
	"log.retention.bytes":                       "Default retention size for topics.",
	"log.retention.ms":                          "Default retention time for topics.",
	"log.roll.ms":                               "Default segment roll time for topics.",
	"log.segment.bytes":                         "Default segment size for topics.",
	"match":                                     "Client properties a subscription selects on.",
	"max.incremental.fetch.session.cache.slots": "Most incremental fetch sessions kept.",
	"max.message.bytes":                         "Largest record batch allowed.",
	"message.max.bytes":                         "Largest record batch allowed.",
	"message.timestamp.type":                    "Whether record timestamps come from the producer or the broker.",
	"metrics":                                   "Metric name prefixes clients push.",
	"min.insync.replicas":                       "Fewest in-sync replicas for acks=all.",
	"offset.retention.ms":                       "Offset retention in milliseconds; overrides offsets.retention.minutes.",
	"offsets.retention.check.interval.ms":       "How often expired offsets are removed.",
	"offsets.retention.minutes":                 "How long an empty group's offsets are kept.",
	"producer.id.expiration.ms":                 "How long an idle producer ID is kept.",
	"retention.bytes":                           "Size a partition reaches before old segments are deleted.",
	"retention.ms":                              "How long records are kept.",
	"sasl.enabled.mechanisms":                   "SASL mechanisms the broker accepts.",
	"segment.bytes":                             "Size of a log segment.",
	"segment.ms":                                "Time after which a log segment rolls.",
	"share.auto.offset.reset":                   "Where a new share group starts reading.",
	"share.delivery.count.limit":                "Most deliveries of a record.",
	"share.heartbeat.interval.ms":               "Heartbeat interval for this share group.",
	"share.isolation.level":                     "Whether share consumers see only committed transactional records.",
	"share.partition.max.record.locks":          "Most acquired records per partition.",
	"share.record.lock.duration.ms":             "How long a record stays acquired.",
	"share.record.lock.sweep.interval.ms":       "How often kfake releases expired share record locks.",
	"share.renew.acknowledge.enable":            "Whether members may renew acquired records.",
	"share.session.timeout.ms":                  "Session timeout for this share group.",
	"socket.request.max.bytes":                  "Largest request the broker reads.",
	"state.log.compact.bytes":                   "Size at which kfake compacts a persisted state log.",
	"transaction.max.timeout.ms":                "Longest transaction timeout allowed.",
	"transactional.id.expiration.ms":            "How long an idle transactional ID is kept.",
}

var brokerRack = "krack"

func (c *Cluster) brokerConfigInt(key string, def int) int32 {
	if v, ok := c.bcfgs[key]; ok && v != nil {
		n, _ := strconv.Atoi(*v)
		return int32(n)
	}
	return int32(def)
}

// brokerConfigMillis returns a long config of milliseconds as a duration: zero
// if it is negative, and at most the longest duration, about 292 years.
func (c *Cluster) brokerConfigMillis(key string, def int64) time.Duration {
	if v, ok := c.bcfgs[key]; ok && v != nil {
		if n, err := strconv.ParseInt(*v, 10, 64); err == nil {
			def = n
		}
	}
	return time.Duration(min(max(def, 0), math.MaxInt64/int64(time.Millisecond))) * time.Millisecond
}

// connectionsMaxReauthMs returns connections.max.reauth.ms; a positive value
// enables SASL re-authentication (KIP-368): SaslAuthenticate responses carry
// the value as SessionLifetimeMillis, and an authenticated connection may
// re-handshake. Zero (the default, matching real Kafka) disables it.
func (c *Cluster) connectionsMaxReauthMs() int64 {
	if v, ok := c.bcfgs["connections.max.reauth.ms"]; ok && v != nil {
		n, _ := strconv.ParseInt(*v, 10, 64)
		return n
	}
	return 0
}

// maxRequestBytesKey is a static config: Kafka reads it only at startup and
// refuses a runtime change, and so do we. A client could otherwise set a
// limit below the size of any request and close every connection, including
// the connection that would undo the change. We accept runtime changes to
// every other broker config.
const maxRequestBytesKey = "socket.request.max.bytes"

// segmentBytes returns the max segment size for a topic.
func (c *Cluster) segmentBytes(topic string) int64 {
	if tcfg, ok := c.data.tcfgs[topic]; ok {
		if v, ok := tcfg["segment.bytes"]; ok && v != nil {
			if n, err := strconv.ParseInt(*v, 10, 64); err == nil {
				return n
			}
		}
	}
	if v, ok := c.bcfgs["log.segment.bytes"]; ok && v != nil {
		if n, err := strconv.ParseInt(*v, 10, 64); err == nil {
			return n
		}
	}
	return 100 << 20 // 100MiB default
}

func (c *Cluster) consumerSessionTimeoutMsForGroup(group string) int32 {
	return c.groupConfigInt(group, "consumer.session.timeout.ms", defSessionTimeout)
}

func (c *Cluster) consumerHeartbeatIntervalMsForGroup(group string) int32 {
	return c.groupConfigInt(group, "consumer.heartbeat.interval.ms", defHeartbeatInterval)
}

func (c *Cluster) groupMaxSize() int32 {
	return c.brokerConfigInt("group.max.size", 2147483647)
}

// maxPartitionsPerRequest is the most partitions a CreateTopics or
// CreatePartitions may add, 10000 by default. Kafka's limit is
// controller.max.records.per.batch, so we use that config.
func (c *Cluster) maxPartitionsPerRequest() int32 {
	return c.brokerConfigInt("controller.max.records.per.batch", 10000)
}

func (c *Cluster) consumerGroupMaxSize() int32 {
	return c.brokerConfigInt("group.consumer.max.size", 2147483647)
}

func (c *Cluster) groupMinSessionTimeoutMs() int32 {
	return c.brokerConfigInt("group.min.session.timeout.ms", int(c.cfg.minSessionTimeout.Milliseconds()))
}

func (c *Cluster) groupMaxSessionTimeoutMs() int32 {
	return c.brokerConfigInt("group.max.session.timeout.ms", int(c.cfg.maxSessionTimeout.Milliseconds()))
}

const defTransactionMaxTimeoutMs = 900000

func (c *Cluster) transactionMaxTimeoutMs() int32 {
	return c.brokerConfigInt("transaction.max.timeout.ms", defTransactionMaxTimeoutMs)
}

const defTxnIDExpirationMs = 604800000 // 7 days

func (c *Cluster) txnIDExpirationMs() int32 {
	return c.brokerConfigInt("transactional.id.expiration.ms", defTxnIDExpirationMs)
}

func (c *Cluster) producerIDExpirationMs() int32 {
	return c.brokerConfigInt("producer.id.expiration.ms", 86400000)
}

func (c *Cluster) fetchSessionCacheSlots() int32 {
	return c.brokerConfigInt("max.incremental.fetch.session.cache.slots", defMaxFetchSessionCacheSlots)
}

const defOffsetsRetentionMinutes = 10080 // 7 days

func (c *Cluster) offsetsRetentionMs() int64 {
	// offset.retention.ms takes precedence when present (kfake extension for testing).
	if v, ok := c.bcfgs["offset.retention.ms"]; ok && v != nil {
		if n, err := strconv.ParseInt(*v, 10, 64); err == nil {
			return n
		}
	}
	return int64(c.brokerConfigInt("offsets.retention.minutes", defOffsetsRetentionMinutes)) * 60 * 1000
}

// groupConfigInt returns the group's config key, falling back to the
// broker's "group."+key and then def, as Kafka does.
func (c *Cluster) groupConfigInt(group, key string, def int) int32 {
	if v := c.groupConfig(group, key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return int32(n)
		}
	}
	return c.brokerConfigInt("group."+key, def)
}

func (c *Cluster) shareHeartbeatIntervalMs(group string) int32 {
	return c.groupConfigInt(group, "share.heartbeat.interval.ms", defHeartbeatInterval)
}

func (c *Cluster) shareSessionTimeoutMs(group string) int32 {
	return c.groupConfigInt(group, "share.session.timeout.ms", 45000)
}

func (c *Cluster) shareRecordLockDurationMs(group string) int32 {
	return c.groupConfigInt(group, "share.record.lock.duration.ms", 30000)
}

func (c *Cluster) shareMaxDeliveryAttempts(group string) int32 {
	return c.groupConfigInt(group, "share.delivery.count.limit", 5)
}

func (c *Cluster) shareMaxRecordLocks(group string) int32 {
	return c.groupConfigInt(group, "share.partition.max.record.locks", 2000)
}

// shareRenewEnabled returns whether the group accepts renew acks
// (share.renew.acknowledge.enable, default true).
func (c *Cluster) shareRenewEnabled(group string) bool {
	return !strings.EqualFold(c.groupConfig(group, "share.renew.acknowledge.enable"), "false")
}

// groupConfigBounds are the integer group configs Kafka range checks
// against the broker's min and max settings, with Kafka's defaults.
var groupConfigBounds = map[string]struct {
	min, max       string
	defMin, defMax int
}{
	"consumer.session.timeout.ms":      {"group.consumer.min.session.timeout.ms", "group.consumer.max.session.timeout.ms", 45000, 60000},
	"consumer.heartbeat.interval.ms":   {"group.consumer.min.heartbeat.interval.ms", "group.consumer.max.heartbeat.interval.ms", 5000, 15000},
	"share.session.timeout.ms":         {"group.share.min.session.timeout.ms", "group.share.max.session.timeout.ms", 45000, 60000},
	"share.heartbeat.interval.ms":      {"group.share.min.heartbeat.interval.ms", "group.share.max.heartbeat.interval.ms", 5000, 15000},
	"share.record.lock.duration.ms":    {"group.share.min.record.lock.duration.ms", "group.share.max.record.lock.duration.ms", 15000, 60000},
	"share.delivery.count.limit":       {"group.share.min.delivery.count.limit", "group.share.max.delivery.count.limit", 2, 10},
	"share.partition.max.record.locks": {"group.share.min.partition.max.record.locks", "group.share.max.partition.max.record.locks", 100, 4000},
}

// validGroupConfigValue returns whether Kafka accepts v for the group
// config name, one of validGroupConfigs.
func (c *Cluster) validGroupConfigValue(name string, v *string) bool {
	if v == nil {
		return true
	}
	if b, ok := groupConfigBounds[name]; ok {
		n, err := strconv.ParseInt(*v, 10, 32)
		return err == nil && n >= int64(c.brokerConfigInt(b.min, b.defMin)) && n <= int64(c.brokerConfigInt(b.max, b.defMax))
	}
	switch name {
	case "share.renew.acknowledge.enable":
		return strings.EqualFold(*v, "true") || strings.EqualFold(*v, "false")
	case "share.isolation.level":
		return *v == "read_committed" || *v == "read_uncommitted"
	case "share.auto.offset.reset":
		return *v == "earliest" || *v == "latest" || strings.HasPrefix(*v, "by_duration:")
	}
	return true
}

func (c *Cluster) shareMaxSessions() int32 {
	return c.brokerConfigInt("group.share.max.share.sessions", 2000)
}

func (c *Cluster) shareMaxGroupSize() int32 {
	return c.brokerConfigInt("group.share.max.size", 200)
}

// groupConfig returns a per-group config value, or "" if the group or key
// is not configured. Must only be called from run() where c.groupConfigs
// is safe to read.
func (c *Cluster) groupConfig(group, key string) string {
	gc := c.groupConfigs[group]
	if gc == nil {
		return ""
	}
	v := gc[key]
	if v == nil {
		return ""
	}
	return *v
}

// maxMessageBytes returns the max.message.bytes for a topic, falling back to
// broker config then defaults.
func (d *data) maxMessageBytes(t string) int {
	if tcfg, ok := d.tcfgs[t]; ok {
		if v, ok := tcfg["max.message.bytes"]; ok && v != nil {
			n, _ := strconv.Atoi(*v)
			return n
		}
	}
	if v, ok := d.c.bcfgs["message.max.bytes"]; ok && v != nil {
		n, _ := strconv.Atoi(*v)
		return n
	}
	return defMaxMessageBytes
}

// logAppendTime returns whether the topic's message.timestamp.type is
// LogAppendTime, falling back to the broker's log.message.timestamp.type.
func (d *data) logAppendTime(t string) bool {
	if v, ok := d.tcfgs[t]["message.timestamp.type"]; ok && v != nil {
		return *v == "LogAppendTime"
	}
	if v, ok := d.c.bcfgs["log.message.timestamp.type"]; ok && v != nil {
		return *v == "LogAppendTime"
	}
	return false
}

// retentionMs returns the retention.ms for a topic, falling back to
// broker config then defaults.
func (d *data) retentionMs(t string) int64 {
	if tcfg, ok := d.tcfgs[t]; ok {
		if v, ok := tcfg["retention.ms"]; ok && v != nil {
			n, _ := strconv.ParseInt(*v, 10, 64)
			return n
		}
	}
	if v, ok := d.c.bcfgs["log.retention.ms"]; ok && v != nil {
		n, _ := strconv.ParseInt(*v, 10, 64)
		return n
	}
	return 604800000
}

// retentionBytes returns the retention.bytes for a topic, falling back to
// broker config then defaults. -1 means no limit.
func (d *data) retentionBytes(t string) int64 {
	if tcfg, ok := d.tcfgs[t]; ok {
		if v, ok := tcfg["retention.bytes"]; ok && v != nil {
			n, _ := strconv.ParseInt(*v, 10, 64)
			return n
		}
	}
	if v, ok := d.c.bcfgs["log.retention.bytes"]; ok && v != nil {
		n, _ := strconv.ParseInt(*v, 10, 64)
		return n
	}
	return -1
}

// batchDecompressor bounds a batch to 1GiB decompressed.
var batchDecompressor = decompress.New(1 << 30)

// forEachBatchRecord decodes the batch's records one at a time and calls
// fn for each until fn returns false.
func forEachBatchRecord(batch kmsg.RecordBatch, fn func(kmsg.Record) bool) error {
	records, err := batchDecompressor.Decompress(nil, batch.Records, int8(batch.Attributes&0x0007))
	if err != nil {
		return err
	}
	for range batch.NumRecords {
		length, amt := binary.Varint(records)
		if amt <= 0 || length < 0 || length > int64(len(records)-amt) {
			return fmt.Errorf("%w: record length %d with %d bytes left", errCorruptRecord, length, len(records)-amt)
		}
		end := amt + int(length)
		if _, ok := recordBodyExact(records[amt:end]); !ok {
			return fmt.Errorf("%w: record fields do not take its length of %d bytes", errCorruptRecord, length)
		}
		rec := kmsg.NewRecord()
		if err := rec.ReadFrom(records[:end]); err != nil {
			return fmt.Errorf("%w: %v", errCorruptRecord, err)
		}
		if !fn(rec) {
			return nil
		}
		records = records[end:]
	}
	if len(records) > 0 {
		return fmt.Errorf("%w: extra left over bytes after parsing batch: %v", errCorruptRecord, len(records))
	}
	return nil
}

// batchRecordCount returns how many records a produced batch has, or an error
// if a record's fields do not take exactly its length or its offset delta is
// not its index. A compacted batch can have gaps in its offset deltas.
func batchRecordCount(batch kmsg.RecordBatch) (int, error) {
	records, err := batchDecompressor.Decompress(nil, batch.Records, int8(batch.Attributes&0x0007))
	if err != nil {
		return 0, err
	}
	var n int
	for len(records) > 0 {
		length, amt := binary.Varint(records)
		if amt <= 0 || length < 0 || length > int64(len(records)-amt) {
			return 0, fmt.Errorf("%w: record length %d with %d bytes left", errCorruptRecord, length, len(records)-amt)
		}
		end := amt + int(length)
		delta, ok := recordBodyExact(records[amt:end])
		if !ok {
			return 0, fmt.Errorf("%w: record fields do not take its length of %d bytes", errCorruptRecord, length)
		}
		if int(delta) != n {
			return 0, fmt.Errorf("%w: record %d has offset delta %d", errCorruptRecord, n, delta)
		}
		records = records[end:]
		n++
	}
	return n, nil
}

// errCorruptRecord is a record that does not parse as its batch and its
// length say, which Kafka answers INVALID_RECORD.
var errCorruptRecord = errors.New("corrupt record")

// recordBodyExact returns a record body's offset delta, and whether the body's
// fields take exactly its bytes. Like Kafka, we refuse a record with a negative
// header count or a null header key.
func recordBodyExact(body []byte) (offsetDelta int32, ok bool) {
	b := kbin.Reader{Src: body}
	b.Int8()    // attributes
	b.Varlong() // timestamp delta
	offsetDelta = b.Varint()
	b.VarintBytes() // key
	b.VarintBytes() // value
	n := b.Varint()
	if n < 0 {
		return 0, false
	}
	for ; n > 0 && b.Ok(); n-- {
		if b.VarintBytes() == nil && b.Ok() {
			return 0, false // a null header key
		}
		b.VarintBytes()
	}
	return offsetDelta, b.Ok() && len(b.Src) == 0
}

// BatchRecords returns the raw kmsg.Record's within a record batch, or an error
// if they could not be processed or if the batch would decompress past 1GiB.
func BatchRecords(b kmsg.RecordBatch) ([]kmsg.Record, error) {
	var rs []kmsg.Record
	err := forEachBatchRecord(b, func(r kmsg.Record) bool {
		rs = append(rs, r)
		return true
	})
	return rs, err
}

/////////////////
// COMPACTION  //
/////////////////

// isDeleteTopic returns whether retention applies to the topic: like Kafka,
// only when cleanup.policy includes delete, the default.
func (d *data) isDeleteTopic(t string) bool {
	if tcfg, ok := d.tcfgs[t]; ok {
		if v, ok := tcfg["cleanup.policy"]; ok && v != nil {
			return strings.Contains(*v, "delete")
		}
	}
	return true
}

func (d *data) isCompactTopic(t string) bool {
	if tcfg, ok := d.tcfgs[t]; ok {
		if v, ok := tcfg["cleanup.policy"]; ok && v != nil {
			return strings.Contains(*v, "compact")
		}
	}
	return false
}

// isOffsetAborted returns true if the given offset (identified by its batch's
// firstOffset and producerID) belongs to an aborted transaction.
// abortedTxns is sorted by lastOffset, so we binary search to skip entries
// that end before this batch.
func (pd *partData) isOffsetAborted(firstOffset, producerID int64) bool {
	j := sort.Search(len(pd.abortedTxns), func(i int) bool {
		return pd.abortedTxns[i].lastOffset >= firstOffset
	})
	for ; j < len(pd.abortedTxns); j++ {
		a := pd.abortedTxns[j]
		if a.producerID == producerID && firstOffset >= a.firstOffset {
			return true
		}
	}
	return false
}

// isBatchAborted returns true if the batch belongs to an aborted transaction.
func (pd *partData) isBatchAborted(batch *partBatch) bool {
	return pd.isOffsetAborted(batch.FirstOffset, batch.ProducerID)
}

// compact removes superseded records from a compactable partition.
// The last batch is treated as the active segment and is never compacted.
// Like Kafka, we never move the log start offset here: a fetch below the
// first surviving batch reads from that batch.
func (c *Cluster) compact(pd *partData, topic string) {
	if pd.swapRetry {
		c.finishSwap(pd)
		return
	}
	if pd.failed || !pd.hasNBatches(2) { // need at least 2 batches: compaction keeps the last batch unconditionally
		return
	}
	total := pd.totalBatches()

	// Kafka cleans neither the active segment nor at or past the LSO. A
	// record in an open transaction must not supersede a committed one:
	// the transaction can still abort.
	var cleanableEnd int
	pd.eachBatchMeta(func(_, _ int, m *batchMeta) bool {
		if cleanableEnd == total-1 || m.firstOffset+int64(m.lastOffsetDelta) >= pd.lastStableOffset {
			return false
		}
		cleanableEnd++
		return true
	})
	if cleanableEnd == 0 {
		return
	}

	// Read delete.retention.ms from topic config, falling back to default.
	deleteRetentionMs := int64(86400000)
	if tcfg, ok := c.data.tcfgs[topic]; ok {
		if v, ok := tcfg["delete.retention.ms"]; ok && v != nil {
			if n, err := strconv.ParseInt(*v, 10, 64); err == nil {
				deleteRetentionMs = n
			}
		}
	}
	now := time.Now().UnixMilli()

	// We stream batches from disk in each pass to avoid holding all
	// decoded batches in memory at once.

	// Pass 1: stream batches to build key => highest offset map.
	keyOffsets := make(map[string]int64)
	n := 0
	ok := true
	pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
		if n >= cleanableEnd {
			return false
		}
		n++
		batch, err := c.readBatchFull(pd, si, m)
		if err != nil {
			c.cfg.logger.Logf(LogLevelWarn, "compact %s-%d: read batch pass 1: %v", pd.t, pd.p, err)
			ok = false
			return false
		}
		if batch.Attributes&0x0020 != 0 || pd.isBatchAborted(batch) {
			return true
		}
		_ = forEachBatchRecord(batch.RecordBatch, func(rec kmsg.Record) bool {
			if rec.Key == nil {
				return true
			}
			absOffset := batch.FirstOffset + int64(rec.OffsetDelta)
			k := string(rec.Key)
			if prev, exists := keyOffsets[k]; !exists || absOffset > prev {
				keyOffsets[k] = absOffset
			}
			return true
		})
		return true
	})
	if !ok {
		return
	}

	// Like Kafka, we keep the last data batch of each producer we still
	// have, empty if no record survives: a restart rebuilds the
	// producer's sequences from the log.
	lastData := make(map[int64]int64) // producer ID => first offset
	pd.eachBatchMeta(func(_, _ int, m *batchMeta) bool {
		if m.producerID >= 0 && !m.control {
			lastData[m.producerID] = m.firstOffset
		}
		return true
	})
	isLastData := func(b *partBatch) bool {
		off, ok := lastData[b.ProducerID]
		return ok && off == b.FirstOffset && c.pids.ids[b.ProducerID] != nil
	}

	// Pass 2: stream batches again, filtering and keeping survivors.
	// Also track which PIDs still have surviving data batches, and
	// whether we remove anything at all.
	survivingPIDs := make(map[int64]bool)
	var kept []*partBatch
	var removed bool
	n = 0
	pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
		if n >= cleanableEnd {
			return false
		}
		n++
		batch, err := c.readBatchFull(pd, si, m)
		if err != nil {
			c.cfg.logger.Logf(LogLevelWarn, "compact %s-%d: read batch pass 2: %v", pd.t, pd.p, err)
			ok = false
			return false
		}
		if batch.Attributes&0x0020 != 0 {
			// Stash control batches for pass 3 filtering.
			kept = append(kept, batch)
			return true
		}
		if pd.isBatchAborted(batch) {
			removed = true
			if isLastData(batch) {
				kept = append(kept, rebuildBatch(batch, nil))
			}
			return true
		}

		var surviving []kmsg.Record
		_ = forEachBatchRecord(batch.RecordBatch, func(rec kmsg.Record) bool {
			absOffset := batch.FirstOffset + int64(rec.OffsetDelta)

			if rec.Key == nil {
				return true
			}

			// Drop superseded records (a later record has the same key).
			if keyOffsets[string(rec.Key)] > absOffset {
				return true
			}

			// Drop expired tombstones (nil value).
			if rec.Value == nil {
				recTs := batch.FirstTimestamp + rec.TimestampDelta64
				if now-recTs >= deleteRetentionMs {
					return true
				}
			}

			surviving = append(surviving, rec)
			return true
		})

		removed = removed || len(surviving) < int(batch.NumRecords)
		if len(surviving) == 0 {
			if isLastData(batch) {
				kept = append(kept, rebuildBatch(batch, nil))
			}
			return true
		}

		survivingPIDs[batch.ProducerID] = true
		if len(surviving) == int(batch.NumRecords) {
			kept = append(kept, batch)
		} else {
			kept = append(kept, rebuildBatch(batch, surviving))
		}
		return true
	})
	if !ok {
		return
	}

	// Pass 3: filter control batches - keep only if PID has surviving data.
	// Control batches are functionally inert in kfake (read_committed is
	// driven by pd.abortedTxns and LSO, not control batches), but we
	// match real Kafka's compaction behavior for fidelity.
	filtered := kept[:0]
	for _, batch := range kept {
		isControl := batch.Attributes&0x0020 != 0
		if isControl && !survivingPIDs[batch.ProducerID] {
			removed = true
			continue
		}
		filtered = append(filtered, batch)
	}
	kept = filtered
	if !removed {
		return
	}

	// The batches past the cleanable range are kept as they are.
	n = 0
	pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
		n++
		if n <= cleanableEnd {
			return true
		}
		batch, err := c.readBatchFull(pd, si, m)
		if err != nil {
			c.cfg.logger.Logf(LogLevelWarn, "compact %s-%d: read uncleanable batch: %v", pd.t, pd.p, err)
			ok = false
			return false
		}
		kept = append(kept, batch)
		return true
	})
	if !ok {
		return
	}

	// Rebuild segments, batchMeta, and partition metadata from compacted
	// batches.
	if !c.rebuildSegments(pd, kept) {
		return
	}
	pd.nbytes = 0
	for _, b := range kept {
		pd.nbytes += int64(b.nbytes)
	}

	// Prune aborted txn entries that are now before logStartOffset.
	pd.trimAbortedTxns()
}

// trimAbortedTxns prunes aborted txn entries fully before logStartOffset.
func (pd *partData) trimAbortedTxns() {
	i := sort.Search(len(pd.abortedTxns), func(i int) bool {
		return pd.abortedTxns[i].lastOffset >= pd.logStartOffset
	})
	pd.abortedTxns = pd.abortedTxns[i:]
}

/////////////////
// RETENTION   //
/////////////////

// applyRetention advances logStartOffset past batches that are expired by
// retention.ms or that exceed retention.bytes, then trims them.
func (c *Cluster) applyRetention(pd *partData, topic string) {
	if !pd.hasBatches() || !c.data.isDeleteTopic(topic) {
		return
	}

	retMs := c.data.retentionMs(topic)
	retBytes := c.data.retentionBytes(topic)
	if retMs < 0 && retBytes < 0 {
		return
	}

	now := time.Now().UnixMilli()
	newLogStart := pd.logStartOffset

	// Time-based retention: drop batches whose max timestamp is older
	// than retention.ms.
	if retMs >= 0 {
		pd.eachBatchMeta(func(_, _ int, m *batchMeta) bool {
			if now-m.maxTimestamp >= retMs {
				end := m.firstOffset + int64(m.lastOffsetDelta) + 1
				if end > newLogStart {
					newLogStart = end
				}
			}
			return true
		})
	}

	// Size-based retention: drop oldest batches until total size is
	// within retention.bytes.
	if retBytes >= 0 && pd.nbytes > retBytes {
		excess := pd.nbytes - retBytes
		pd.eachBatchMeta(func(_, _ int, m *batchMeta) bool {
			if excess <= 0 {
				return false
			}
			end := m.firstOffset + int64(m.lastOffsetDelta) + 1
			if end > newLogStart {
				newLogStart = end
			}
			excess -= int64(m.nbytes)
			return true
		})
	}

	if newLogStart > pd.logStartOffset {
		c.trimLeft(pd, newLogStart) // a failed save retries at the next pass
	}
}

// rebuildBatch creates a new partBatch with only the kept records,
// re-encoding them uncompressed with updated batch metadata.
func rebuildBatch(orig *partBatch, kept []kmsg.Record) *partBatch {
	// Re-encode records uncompressed.
	var rawRecords, buf []byte
	for _, rec := range kept {
		// A client can write a varint in more bytes than we do, so the
		// length it sent can be wrong for what we write.
		rec.Length = 0
		buf = rec.AppendTo(buf[:0])
		rec.Length = int32(len(buf) - 1) // a length of 0 takes one byte
		rawRecords = rec.AppendTo(rawRecords)
	}

	b := kmsg.RecordBatch{
		FirstOffset:          orig.FirstOffset,
		PartitionLeaderEpoch: orig.PartitionLeaderEpoch,
		Magic:                2,
		Attributes:           orig.Attributes &^ 0x0007, // clear compression bits (uncompressed)
		LastOffsetDelta:      orig.LastOffsetDelta,      // as Kafka, so the batch keeps its producer's last sequence
		FirstTimestamp:       orig.FirstTimestamp,
		MaxTimestamp:         orig.FirstTimestamp,
		ProducerID:           orig.ProducerID,
		ProducerEpoch:        orig.ProducerEpoch,
		FirstSequence:        orig.FirstSequence,
		NumRecords:           int32(len(kept)),
		Records:              rawRecords,
	}

	// Recompute timestamps.
	for _, rec := range kept {
		ts := orig.FirstTimestamp + rec.TimestampDelta64
		if ts > b.MaxTimestamp {
			b.MaxTimestamp = ts
		}
	}
	// A LogAppendTime batch keeps its time, which clients stamp every
	// record with, and so does a batch with no records left, as in Kafka.
	if orig.Attributes&0x0008 != 0 || len(kept) == 0 {
		b.MaxTimestamp = orig.MaxTimestamp
	}

	benc := b.AppendTo(nil)
	b.Length = int32(len(benc) - 12)
	b.CRC = int32(crc32.Checksum(benc[21:], crc32c))

	return &partBatch{
		RecordBatch:         b,
		nbytes:              len(benc),
		epoch:               orig.epoch,
		maxEarlierTimestamp: orig.maxEarlierTimestamp,
	}
}
