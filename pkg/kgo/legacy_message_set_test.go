package kgo

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// encodeLegacyMsg encodes one v0/v1 message: offset, size, then crc over
// magic..end. For magic 1, ts sits between attributes and the key.
func encodeLegacyMsg(magic int8, offset int64, attrs int8, ts int64, value []byte) []byte {
	var body []byte
	body = append(body, byte(magic), byte(attrs))
	if magic == 1 {
		body = kbin.AppendInt64(body, ts)
	}
	body = kbin.AppendInt32(body, -1) // nil key
	body = kbin.AppendNullableBytes(body, value)

	msg := kbin.AppendInt64(nil, offset)
	msg = kbin.AppendInt32(msg, int32(4+len(body))) // crc + body
	msg = kbin.AppendUint32(msg, crc32.ChecksumIEEE(body))
	return append(msg, body...)
}

// wrapLegacySet gzips the concatenated inner messages into a compressed
// wrapper message of the given magic at the given wrapper offset.
func wrapLegacySet(magic int8, wrapperOffset int64, inner ...[]byte) []byte {
	var raw []byte
	for _, in := range inner {
		raw = append(raw, in...)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	gz.Write(raw)
	gz.Close()
	return encodeLegacyMsg(magic, wrapperOffset, 0x01 /* gzip */, 0, buf.Bytes())
}

func processLegacySet(t *testing.T, askOffset int64, set []byte) (FetchPartition, int64) {
	t.Helper()
	rp := &kmsg.FetchResponseTopicPartition{
		Partition:     0,
		HighWatermark: 1000,
		RecordBatches: set,
	}
	opts := ProcessFetchPartitionOpts{
		Offset:    askOffset,
		Topic:     "t",
		Partition: 0,
		shareAckSlab: func(n int, r *Record) *shareAckSlab {
			return &shareAckSlab{states: make([]shareAckState, n), records0: r}
		},
	}
	return ProcessFetchPartition(opts, rp, DefaultDecompressor(), nil)
}

// The log cleaner preserves retained inner messages' original offsets, so
// compacted compressed v0/v1 message sets legally contain offset gaps. The
// stored offsets are the truth: v1 wrappers store inner offsets relative to
// the set's first offset with the wrapper carrying the last inner message's
// absolute offset; v0 wrappers store absolute inner offsets. Kafka and
// librdkafka both honor the stored offsets; we used to relabel contiguously
// counting back from the wrapper offset, mislabeling everything before a
// gap, so a mid-set commit skipped real records for any other client that
// resumed from it.
func TestLegacyMessageSetInnerOffsets(t *testing.T) {
	t.Parallel()

	badCRC := encodeLegacyMsg(1, 2, 0, 0, []byte("c"))
	badCRC[len(badCRC)-1]++
	badLength := encodeLegacyMsg(0, 12, 0, 0, []byte("c"))
	badLength[11] = 200 // past the end of the set

	for _, tc := range []struct {
		name    string
		ask     int64
		set     []byte
		want    []int64
		milli   int64 // if non-zero, every record's timestamp
		wantErr bool
	}{
		{
			// Compacted v1: originals 10..20 with 13..19 removed;
			// retained relatives [0 1 2 10], wrapper carries the
			// last absolute (20). Old code yielded 17 18 19 20.
			name: "v1 compacted gap",
			ask:  10,
			set: wrapLegacySet(1, 20,
				encodeLegacyMsg(1, 0, 0, 0, []byte("a")),
				encodeLegacyMsg(1, 1, 0, 0, []byte("b")),
				encodeLegacyMsg(1, 2, 0, 0, []byte("c")),
				encodeLegacyMsg(1, 10, 0, 0, []byte("d")),
			),
			want: []int64{10, 11, 12, 20},
		},
		{
			// The common non-compacted case: relatives 0..2,
			// wrapper 12 -> absolutes 10..12. The timestamps
			// are past 2262, where UnixNano overflows.
			name: "v1 contiguous",
			ask:  10,
			set: wrapLegacySet(1, 12,
				encodeLegacyMsg(1, 0, 0, 1<<50, []byte("a")),
				encodeLegacyMsg(1, 1, 0, 1<<50, []byte("b")),
				encodeLegacyMsg(1, 2, 0, 1<<50, []byte("c")),
			),
			want:  []int64{10, 11, 12},
			milli: 1 << 50,
		},
		{
			// Resuming mid-set past a gap: only offsets >= 12 kept.
			name: "v1 mid-set resume",
			ask:  12,
			set: wrapLegacySet(1, 20,
				encodeLegacyMsg(1, 0, 0, 0, []byte("a")),
				encodeLegacyMsg(1, 1, 0, 0, []byte("b")),
				encodeLegacyMsg(1, 2, 0, 0, []byte("c")),
				encodeLegacyMsg(1, 10, 0, 0, []byte("d")),
			),
			want: []int64{12, 20},
		},
		{
			// Wrapper offset 0: inner offsets are used as-is
			// (certain versions of librdkafka produced this).
			name: "v1 wrapper offset zero",
			ask:  0,
			set: wrapLegacySet(1, 0,
				encodeLegacyMsg(1, 0, 0, 0, []byte("a")),
				encodeLegacyMsg(1, 1, 0, 0, []byte("b")),
			),
			want: []int64{0, 1},
		},
		{
			// A wrapper offset below the last inner offset is an
			// invalid set: error, no guessing.
			name: "v1 wrapper below last inner",
			ask:  0,
			set: wrapLegacySet(1, 5,
				encodeLegacyMsg(1, 0, 0, 0, []byte("a")),
				encodeLegacyMsg(1, 10, 0, 0, []byte("b")),
			),
			wantErr: true,
		},
		{
			name: "v1 bad inner crc",
			ask:  10,
			set: wrapLegacySet(1, 13,
				encodeLegacyMsg(1, 0, 0, 0, []byte("a")),
				encodeLegacyMsg(1, 1, 0, 0, []byte("b")),
				badCRC,
				encodeLegacyMsg(1, 3, 0, 0, []byte("d")),
			),
			wantErr: true,
		},
		{
			name: "v1 trailing bytes",
			ask:  10,
			set: wrapLegacySet(1, 12,
				encodeLegacyMsg(1, 0, 0, 0, []byte("a")),
				encodeLegacyMsg(1, 1, 0, 0, []byte("b")),
				badCRC[:17],
			),
			wantErr: true,
		},
		{name: "v1 no messages", ask: 10, set: wrapLegacySet(1, 13), wantErr: true},
		{name: "v0 no messages", ask: 10, set: wrapLegacySet(0, 13), wantErr: true},
		{
			// v0 wrappers carry ABSOLUTE inner offsets (magic-0-era
			// brokers rewrote sets server-side); gaps preserved.
			name: "v0 compacted gap",
			ask:  10,
			set: wrapLegacySet(0, 20,
				encodeLegacyMsg(0, 10, 0, 0, []byte("a")),
				encodeLegacyMsg(0, 11, 0, 0, []byte("b")),
				encodeLegacyMsg(0, 12, 0, 0, []byte("c")),
				encodeLegacyMsg(0, 20, 0, 0, []byte("d")),
			),
			want: []int64{10, 11, 12, 20},
		},
		{
			name: "v0 bad inner length",
			ask:  12,
			set: wrapLegacySet(0, 13,
				encodeLegacyMsg(0, 10, 0, 0, []byte("a")),
				encodeLegacyMsg(0, 11, 0, 0, []byte("b")),
				badLength,
				encodeLegacyMsg(0, 13, 0, 0, []byte("d")),
			),
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fp, next := processLegacySet(t, tc.ask, tc.set)
			if tc.wantErr {
				if fp.Err == nil {
					t.Fatal("expected an error, got none")
				}
				if len(fp.Records) != 0 || next != tc.ask { // we stall on corruption
					t.Errorf("got %d records and next offset %d, want 0 and %d", len(fp.Records), next, tc.ask)
				}
				return
			}
			if fp.Err != nil {
				t.Fatalf("unexpected error: %v", fp.Err)
			}
			var got []int64
			for _, r := range fp.Records {
				got = append(got, r.Offset)
				if shareAckFromCtx(r) == nil { // a share consumer acks every record it returns
					t.Errorf("record at offset %d has no share ack state", r.Offset)
				}
				if tc.milli != 0 && r.Timestamp.UnixMilli() != tc.milli {
					t.Errorf("record at offset %d has timestamp %v, want millisecond %d", r.Offset, r.Timestamp, tc.milli)
				}
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got offsets %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("got offsets %v, want %v", got, tc.want)
				}
			}
			if wantNext := tc.want[len(tc.want)-1] + 1; next != wantNext {
				t.Errorf("got next offset %d, want %d", next, wantNext)
			}
		})
	}
}

// encodeV2Batch builds a v2 RecordBatch frame with a correct CRC. records is
// the raw records section; numRecords is what the batch header CLAIMS.
func encodeV2Batch(firstOffset int64, lastOffsetDelta, numRecords int32, records []byte) []byte {
	b := kmsg.RecordBatch{
		FirstOffset:          firstOffset,
		PartitionLeaderEpoch: 0,
		Magic:                2,
		LastOffsetDelta:      lastOffsetDelta,
		FirstTimestamp:       0,
		MaxTimestamp:         0,
		ProducerID:           -1,
		ProducerEpoch:        -1,
		FirstSequence:        -1,
		NumRecords:           numRecords,
		Records:              records,
	}
	raw := b.AppendTo(nil)
	// Fix up Length (bytes after offset+length fields) and CRC (crc32c
	// over the bytes after the CRC field, i.e. from attributes onward,
	// which is byte 21).
	binary.BigEndian.PutUint32(raw[8:], uint32(len(raw)-12))
	crc := crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli))
	binary.BigEndian.PutUint32(raw[17:], crc)
	return raw
}

// A CRC-valid v2 batch that has more or fewer records than it claims is
// corrupt. We return an error and do not advance past what we decoded, or we
// would silently skip offsets the broker asserts hold records. The legitimate
// compacted-empty batch (KAFKA-5443) claims zero records and must still
// advance.
//
// The error says to skip to the end of the batch, or only to the next offset if
// the header is of no use.
func TestCorruptBatches(t *testing.T) {
	t.Parallel()

	one := (&kmsg.Record{Length: 6}).AppendTo(nil)
	whole := encodeV2Batch(10, 0, 1, one)
	compressed := encodeV2Batch(11, 0, 1, one)
	compressed[22] = 1 // gzip, which the records are not
	binary.BigEndian.PutUint32(compressed[17:], crc32.Checksum(compressed[21:], crc32.MakeTable(crc32.Castagnoli)))
	magic, length := encodeV2Batch(10, 4, 5, one), slices.Concat(encodeV2Batch(10, 4, 5, one), encodeV2Batch(15, 4, 1, one))
	magic[16], length[11] = 9, 40
	corrupt := func(crcAt int, batch []byte) []byte {
		batch[crcAt]++
		return batch
	}

	for _, tc := range []struct {
		name    string
		set     []byte
		records int
		next    int64
		skipTo  int64 // 0 if we want no error
	}{
		{name: "one record of none", set: encodeV2Batch(10, 4, 0, one), next: 15},
		{name: "no record bytes", set: encodeV2Batch(10, 4, 5, nil), next: 10, skipTo: 15},
		{name: "one record of two", set: encodeV2Batch(10, 1, 2, one), records: 1, next: 11, skipTo: 12},
		{name: "two records of one", set: encodeV2Batch(10, 1, 1, slices.Concat(one, one)), records: 1, next: 11, skipTo: 12},
		{name: "unknown magic", set: magic, next: 10, skipTo: 15},
		{name: "length", set: length, next: 10, skipTo: 15},
		{name: "compacted, with no next batch", set: corrupt(17, encodeV2Batch(10, 4, 3, one)), next: 10, skipTo: 13},
		{name: "compacted, with a next batch", set: slices.Concat(corrupt(17, encodeV2Batch(10, 4, 3, one)), encodeV2Batch(15, 0, 1, one)), next: 10, skipTo: 15},
		{name: "first offset too high", set: slices.Concat(encodeV2Batch(99, 1, 1, one), encodeV2Batch(20, 0, 1, one)), next: 10, skipTo: 12},
		{name: "first offset too high, and we start in the middle of the batch", set: slices.Concat(encodeV2Batch(99, 4, 5, one), encodeV2Batch(12, 0, 1, one)), next: 10, skipTo: 12},
		{name: "first offset too high, before the batch that we want", set: slices.Concat(encodeV2Batch(99, 1, 1, one), whole), records: 1, next: 11},
		{name: "first offset too high, before the gap that we are in", set: slices.Concat(encodeV2Batch(99, 1, 1, one), encodeV2Batch(9, 0, 1, one), encodeV2Batch(12, 0, 1, one)), records: 1, next: 13},
		{name: "first offset too low", set: slices.Concat(encodeV2Batch(10, 1, 1, one), encodeV2Batch(11, 2, 1, one), encodeV2Batch(20, 0, 1, one)), records: 1, next: 12, skipTo: 15},
		{name: "first offset too low, after a gap", set: slices.Concat(whole, encodeV2Batch(13, 0, 1, one), encodeV2Batch(10, 2, 1, one), encodeV2Batch(20, 0, 1, one)), records: 2, next: 14, skipTo: 17},
		{name: "first offset below 0", set: encodeV2Batch(-5, 2, 1, one), next: 10, skipTo: 11},
		{name: "v1 offset too low", set: slices.Concat(whole, wrapLegacySet(1, 3, encodeLegacyMsg(1, 0, 0, 0, nil))), records: 1, next: 11, skipTo: 12},
		{name: "v1 offset 0", set: slices.Concat(whole, wrapLegacySet(1, 0, encodeLegacyMsg(1, 0, 0, 0, nil))), records: 1, next: 11},
		{name: "starts before the offset, after a batch that ends before it", set: slices.Concat(encodeV2Batch(5, 1, 1, one), encodeV2Batch(9, 1, 1, one)), next: 11},
		{name: "starts after the offset", set: slices.Concat(encodeV2Batch(12, 0, 1, one), encodeV2Batch(13, 0, 1, one)), records: 2, next: 14},
		{name: "cut off, with an offset that is too low", set: slices.Concat(encodeV2Batch(12, 0, 1, one), encodeV2Batch(5, 0, 1, one)[:40]), records: 1, next: 13},
		{name: "ends past the log", set: corrupt(17, encodeV2Batch(10, 990, 1, one)), next: 10, skipTo: 11},
		{name: "ends before the offset", set: corrupt(17, encodeV2Batch(5, 4, 1, one)), next: 10, skipTo: 11},
		{name: "ends before the offset, but the header says after", set: slices.Concat(corrupt(17, encodeV2Batch(5, 99, 1, one)), whole), records: 1, next: 11},
		{name: "v1", set: corrupt(12, wrapLegacySet(1, 13, encodeLegacyMsg(1, 0, 0, 0, nil))), next: 10, skipTo: 14},
		{name: "cut off", set: encodeV2Batch(10, 4, 5, nil)[:26], next: 10, skipTo: 11},
		{name: "compacted empty", set: encodeV2Batch(10, 4, 0, nil), next: 15},
		{name: "second does not decompress", set: slices.Concat(whole, compressed), records: 1, next: 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rp := &kmsg.FetchResponseTopicPartition{HighWatermark: 1000, RecordBatches: tc.set}
			opts := ProcessFetchPartitionOpts{Offset: 10, Topic: "t"}
			fp, next := ProcessFetchPartition(opts, rp, DefaultDecompressor(), nil)
			var skipTo int64
			if e, ok := errors.AsType[*errUndecoded](fp.Err); ok {
				skipTo = e.skipTo
			}
			if len(fp.Records) != tc.records || next != tc.next || skipTo != tc.skipTo || (fp.Err != nil) != (tc.skipTo > 0) {
				t.Errorf("got %d records, next offset %d, and err %v, want %d, %d, and an error to skip to %d",
					len(fp.Records), next, fp.Err, tc.records, tc.next, tc.skipTo)
			}
		})
	}
}

// TestShareUndecodedOffsets gives random batches, some of them corrupt, to a
// share group that acquired random offsets of them. We must deliver or ack each
// acquired offset exactly once, and stop only if we acquired something that we
// can neither decode nor skip.
func TestShareUndecodedOffsets(t *testing.T) {
	t.Parallel()

	cl, err := NewClient(SeedBrokers("127.0.0.1:1"), ShareGroup("g"), MaxDecompressBatchBytes(1<<10))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	s := cl.newSource(0)

	var big bytes.Buffer
	gz := gzip.NewWriter(&big)
	gz.Write(make([]byte, 2<<10))
	gz.Close()

	var sawEnd bool // if any error said to skip more than one offset of a corrupt batch
	const delivered, gap, undecoded = 100, 0, 101
	for seed := range uint64(5000) {
		rng := rand.New(rand.NewPCG(seed, 0))
		var (
			set     []byte
			begin   = rng.IntN(8)
			want    = make([]int, begin) // by offset
			limit   []int                // by offset, the most that an error can say to skip to
			at      = int64(begin)       // the offset that the client wants next
			before  = at                 // `at` before the last batch
			lastBad bool
			last    int  // the kind of the last batch
			tooHigh bool // a batch has a first offset that is too high
			lost    bool // a length is too short, so we cannot find the batches after it
		)
		for n := rng.IntN(6); n > 0 || last == 3; n-- {
			kind, start := rng.IntN(12), len(want)
			if (last == 3 || last == 11) && (kind == 3 || kind == 11) || last == 6 && kind == 3 {
				kind = 2 // the batches around a damaged one show that it is
			}
			bad := kind > 2
			if len(set) > 0 || begin == 0 {
				for range rng.IntN(3) { // offsets that no batch has: next to a corrupt batch, we cannot know that
					if want = append(want, gap); lastBad || bad && kind != 4 {
						want[len(want)-1] = undecoded
					}
				}
			}
			base := int64(len(want))
			for len(limit) < start { // the last batch: an error cannot skip any of this one
				limit = append(limit, int(base))
			}
			var batch []byte
			switch kind {
			case 0: // compressed v1 set, which has the offset of its last message
				batch = wrapLegacySet(1, base+2, encodeLegacyMsg(1, 0, 0, 0, []byte("a")), encodeLegacyMsg(1, 2, 0, 0, []byte("b")))
				want = append(want, delivered, gap, delivered)
			case 1: // compacted to nothing
				batch = encodeV2Batch(base, 1, 0, nil)
				want = append(want, gap, gap)
			default: // two records, and the last offset is compacted
				recs := slices.Concat((&kmsg.Record{Length: 6}).AppendTo(nil), (&kmsg.Record{Length: 6, OffsetDelta: 1}).AppendTo(nil))
				switch kind {
				case 4:
					recs = recs[:7] // the second record is missing
				case 9:
					recs = big.Bytes()
				}
				batch = encodeV2Batch(base, 2, 2, recs)
				want = append(want, delivered, delivered, gap)
			}
			switch kind {
			case 4:
				copy(want[base+1:], []int{undecoded, undecoded})
			case 5, 9: // does not decompress, or is over the limit
				batch[22] = 1
				binary.BigEndian.PutUint32(batch[17:], crc32.Checksum(batch[21:], crc32.MakeTable(crc32.Castagnoli)))
			case 6: // bad crc, and the header says that the batch ends much later
				batch[25]++
			case 7: // unknown magic
				batch[16] = 9
			case 8: // the length does not match
				batch = append(batch, 0)
				binary.BigEndian.PutUint32(batch[8:], uint32(len(batch)-12))
			case 10: // the length is too short
				binary.BigEndian.PutUint32(batch[8:], uint32(rng.IntN(len(batch)-12)))
			case 3: // the first offset is too high
				binary.BigEndian.PutUint64(batch, uint64(base+10))
			case 11: // the first offset is too low
				first := int64(-1)
				if at > int64(begin) { // else we have no earlier batch to compare with
					first += rng.Int64N(max(before-2, 1) + 1) // the batch ends before the last one starts
				}
				binary.BigEndian.PutUint64(batch, uint64(first))
			}
			if bad && kind != 4 {
				copy(want[base:], []int{undecoded, undecoded, undecoded})
			}
			for i := start; lost && i < len(want); i++ {
				want[i] = undecoded
			}
			lost = lost || kind == 10
			set, lastBad = append(set, batch...), lost || bad && kind != 9 // we know where a batch over the limit ends
			last, before, tooHigh = kind, at, tooHigh || kind == 3
			switch {
			case kind == 4:
				at = base + 1
			case !bad || kind == 9:
				at = int64(len(want))
			}
		}
		if len(set) > 0 && rng.IntN(4) == 0 { // the broker cut off one more batch, and we acquire nothing from there on
			set = append(set, encodeV2Batch(int64(len(want)), 0, 1, nil)[:10+rng.IntN(40)]...)
		} else {
			for range rng.IntN(3) { // a hole after the last batch; with no batch at all, we have no records to go by
				if want = append(want, gap); lastBad || len(set) == 0 {
					want[len(want)-1] = undecoded
				}
			}
		}
		if len(want) == begin {
			continue
		}
		for len(limit) < len(want) {
			limit = append(limit, len(want))
		}

		rp := kmsg.NewShareFetchResponseTopicPartition()
		rp.Records = set
		acquired := make([]bool, len(want))
		for at := begin; at < len(want); {
			n := min(1+rng.IntN(6), len(want)-at)
			if rng.IntN(3) > 0 || at == begin && tooHigh { // the batch that we acquired first is the first that Kafka returns
				rp.AcquiredRecords = append(rp.AcquiredRecords, kmsg.ShareFetchResponseTopicPartitionAcquiredRecord{
					FirstOffset: int64(at), LastOffset: int64(at + n - 1), DeliveryCount: 1,
				})
				for i := range n {
					acquired[at+i] = true
				}
			}
			at += n
		}

		cursor := &shareCursor{topic: "t"}
		skipFrom, skipTo := rng.IntN(len(want)+1), rng.IntN(len(want)+1)
		cursor.skipFrom.Store(int64(skipFrom))
		cursor.skipTo.Store(int64(skipTo))
		fp, acks := s.processSharePartition("t", cursor, 1, &rp, 0)

		got := make([][]int, len(want))
		for _, r := range fp.Records {
			got[r.Offset] = append(got[r.Offset], delivered)
		}
		for _, a := range acks {
			for o := a.firstOffset; o <= a.lastOffset; o++ {
				got[o] = append(got[o], int(a.ackType))
			}
		}
		stopAt := -1
		for o, w := range want {
			if w == undecoded && o >= skipFrom && o < skipTo {
				w = int(AckReject)
			} else if w == undecoded {
				w = int(AckRelease)
				if acquired[o] && stopAt < 0 {
					stopAt = o
				}
			}
			if acquired[o] && !slices.Equal(got[o], []int{w}) || !acquired[o] && len(got[o]) > 0 {
				t.Fatalf("seed %d: offset %d, acquired %v: got %v, want %d", seed, o, acquired[o], got[o], w)
			}
		}
		errs := Fetches(cl.consumer.fakeReadyForDraining).Errors()
		cl.consumer.fakeReadyForDraining = nil
		if stop := cursor.stopped.Load(); stop != (stopAt >= 0) || stop != (len(errs) == 1) || fp.Err != nil {
			t.Fatalf("seed %d: stopped %v with errors %v, want a stop at %d", seed, stop, errs, stopAt)
		}
		if stopAt < 0 {
			continue
		}
		var skip int
		msg := errs[0].Err.Error()
		_, after, _ := strings.Cut(msg, "use SetOffsets to skip to offset ")
		if _, err := fmt.Sscanf(after, "%d", &skip); err != nil || strings.Contains(after, "SetOffsets") ||
			cursor.skipFrom.Load() != int64(stopAt) || skip <= stopAt || skip > limit[stopAt] || want[skip-1] != undecoded ||
			len(set) == 0 && slices.Contains(acquired[skip:], true) || // with no data, we skip all that we acquired
			len(set) > 0 && strings.Contains(msg, "no complete batch") { // a cut-off batch is not why we stopped
			t.Fatalf("seed %d: stopped from %d with error %q, want a stop at %d", seed, cursor.skipFrom.Load(), msg, stopAt)
		}
		sawEnd = sawEnd || len(set) > 0 && skip > stopAt+1 && strings.Contains(msg, "unable to decode the batch")
		rp.Records = set // a new assignment, with no SetOffsets, tries everything again
		_, acks = s.processSharePartition("t", cursor, 1, &rp, 0)
		cl.consumer.fakeReadyForDraining = nil
		if slices.ContainsFunc(acks, func(a shareAckRange) bool { return a.ackType == int8(AckReject) }) {
			t.Fatalf("seed %d: rejected what SetOffsets did not skip after a stop at %d", seed, stopAt)
		}
	}
	if !sawEnd {
		t.Error("every error for a corrupt batch said to skip only one offset")
	}
}

// A batch's claimed record count and a record's claimed header count are
// limited to what the bytes can hold, since we allocate for every claimed
// element before decoding any. TestCorruptBatches runs in
// parallel; this test measures allocation, so it does not.
func TestBatchCountsBoundAllocation(t *testing.T) {
	process := func(numRecords int32, records []byte) uint64 {
		rp := &kmsg.FetchResponseTopicPartition{
			Partition:     0,
			HighWatermark: 1 << 30,
			RecordBatches: encodeV2Batch(10, numRecords-1, numRecords, records),
		}
		opts := ProcessFetchPartitionOpts{Offset: 10, Topic: "t", Partition: 0}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		ProcessFetchPartition(opts, rp, DefaultDecompressor(), nil)
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	const n = 1 << 20

	// 2^20 claimed records in 2^20 bytes: at most 2^20/7 fit.
	if got := process(n, make([]byte, n)); got > 64<<20 {
		t.Errorf("a false record count allocated %d bytes", got)
	}

	// One record with attributes, a timestamp delta, an offset delta, a
	// null key, and a null value, claiming 2^20 headers in 2^20 bytes: at
	// most 2^19 fit.
	rec := kbin.AppendVarint([]byte{0, 0, 0, 1, 1}, n)
	rec = append(rec, make([]byte, n)...)
	rec = append(kbin.AppendVarint(nil, int32(len(rec))), rec...)
	if got := process(1, rec); got > 8<<20 {
		t.Errorf("a false header count allocated %d bytes", got)
	}
}
