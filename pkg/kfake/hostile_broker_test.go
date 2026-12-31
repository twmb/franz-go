package kfake

// Round 19 of the FRANZ_AUDIT.md program: hostile-broker defense-in-depth.
// These exercise the public kgo.ProcessFetchPartition with wire bytes a buggy
// or malicious broker can serialize. Tests whose fatal message starts with BUG
// REPRODUCED panic (crashing the fetch goroutine, and the process) against the
// pre-fix client and flip to a graceful parse against the fix.

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// TestAuditFetchNegativeBatchLengthNoPanic: a batch whose 4-byte length field
// has the high bit set decodes to a negative int32 length. Pre-fix, the
// `len(in) < int(length)` truncation guard is false for a negative length, so
// check() runs in[:length] and panics with a negative slice bound. The sibling
// length-parse sites (broker.go parseReadSize, compression.go xerial) already
// guard `size < 0`.
//
// A first batch that is cut off is an error, because we can never read past it.
// A later batch that is cut off is not an error.
func TestAuditFetchNegativeBatchLengthNoPanic(t *testing.T) {
	t.Parallel()

	in := make([]byte, 30)
	binary.BigEndian.PutUint32(in[8:12], 0x80000000) // batch length field; <0 as int32
	in[16] = 2                                       // record-batch magic, so we reach check()

	whole := buildRecordBatchBytes(1, (&kmsg.Record{Length: 6}).AppendTo(nil))

	for _, test := range []struct {
		name    string
		in      []byte
		records int
		wantErr bool
	}{
		{"negative length", in, 0, true},
		{"too short for a header", in[:17], 0, true},
		{"after a whole batch", append(whole, in...), 1, false},
	} {
		rp := kmsg.NewFetchResponseTopicPartition()
		rp.RecordBatches = test.in

		fp, _ := kgo.ProcessFetchPartition(kgo.ProcessFetchPartitionOpts{Offset: 0}, &rp, nil, nil)
		if len(fp.Records) != test.records || (fp.Err != nil) != test.wantErr {
			t.Errorf("%s: got %d records and err %v, want %d records and an error: %v", test.name, len(fp.Records), fp.Err, test.records, test.wantErr)
		}
	}
}

// TestSkipCorruptBatches verifies that a consumer reads every good record of a
// log that has corrupt batches, if the user does only what each error says. The
// tests of ProcessFetchPartition cannot show what a poll returns together. The
// batch with a damaged first offset is last in the log, because nothing notices
// that damage if another batch follows.
func TestSkipCorruptBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const topic = "skip-corrupt"
		var stack VirtualNetwork
		dial := kgo.Dialer(stack.DialContext)
		c := newCluster(t, NumBrokers(1), Ports(19637), ListenFn(stack.Listen), SeedTopics(1, topic))

		// Each batch has three records.
		var log [][]byte
		var want []string
		for _, b := range []struct {
			corrupt func([]byte)
			want    []string
		}{
			{nil, []string{"0", "1", "2"}},
			{func(b []byte) { b[17]++ }, []string{"skip to 6"}},   // crc
			{func(b []byte) { b[16] = 9 }, []string{"skip to 9"}}, // magic
			{nil, []string{"9", "10", "11"}},
			{func(b []byte) { b[22] = 1; sealBatch(b) }, []string{"skip to 15"}}, // does not decompress
			{nil, []string{"15", "16", "17"}},
			{func(b []byte) { b[len(b)-8] = 0x7e; sealBatch(b) }, []string{"18", "19", "skip to 21"}}, // length of the last record
			{nil, []string{"21", "22", "23"}},
			{func(b []byte) { b[5] = 1 }, []string{"skip to 27"}}, // first offset, too high
			{nil, []string{"27", "28", "29"}},
			{func(b []byte) { b[7] = 0 }, []string{"skip to 31", "skip to 32", "skip to 33"}}, // first offset, too low
		} {
			batch := timestampBatch([]int64{1, 1, 1})
			binary.BigEndian.PutUint64(batch, uint64(3*len(log)))
			if b.corrupt != nil {
				b.corrupt(batch)
			}
			log, want = append(log, batch), append(want, b.want...)
		}
		produceNStrings(t, newPlainClient(t, c, dial), topic, 3*len(log)) // so that kfake has the same offsets

		c.ControlKey(int16(kmsg.Fetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			req := kreq.(*kmsg.FetchRequest)
			if len(req.Topics) == 0 {
				return nil, nil, false
			}
			at := req.Topics[0].Partitions[0].FetchOffset / 3
			if at >= int64(len(log)) {
				return nil, nil, false
			}
			resp := req.ResponseKind().(*kmsg.FetchResponse)
			rt := kmsg.NewFetchResponseTopic()
			rt.Topic, rt.TopicID = topic, req.Topics[0].TopicID
			rp := kmsg.NewFetchResponseTopicPartition()
			rp.HighWatermark = int64(3 * len(log))
			rp.LastStableOffset = rp.HighWatermark
			rp.RecordBatches = slices.Concat(log[at:]...)
			rt.Partitions = append(rt.Partitions, rp)
			resp.Topics = append(resp.Topics, rt)
			return resp, nil, true
		})

		cl := newPlainClient(t, c, dial,
			kgo.ConsumeTopics(topic),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.DisableFetchSessions(),
		)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		var got []string
		for ctx.Err() == nil {
			fs := cl.PollRecords(ctx, 2)
			fs.EachRecord(func(r *kgo.Record) { got = append(got, strconv.FormatInt(r.Offset, 10)) })
			for _, e := range fs.Errors() {
				if errors.Is(e.Err, context.DeadlineExceeded) {
					continue
				}
				if n := fs.NumRecords(); n > 0 {
					t.Errorf("a poll returned %d records with the error %v; SetOffsets can commit them before the user processes them", n, e.Err)
				}
				_, after, _ := strings.Cut(e.Err.Error(), "use SetOffsets to skip to offset ")
				var skipTo int64
				if _, err := fmt.Sscanf(after, "%d", &skipTo); err != nil {
					t.Fatalf("the error has no offset to skip to: %v", e.Err)
				}
				got = append(got, fmt.Sprintf("skip to %d", skipTo))
				cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: skipTo}}})
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("got  %q\nwant %q", got, want)
		}
	})
}

// buildControlBatchBytes hand-builds a v2 control record batch: transactional
// (attr bit 4) + control (attr bit 5), with the given producer ID and the given
// pre-serialized control records, patching Length and a valid Castagnoli CRC.
func buildControlBatchBytes(producerID int64, numRecords int32, records []byte) []byte {
	rb := kmsg.RecordBatch{
		FirstOffset:          0,
		PartitionLeaderEpoch: -1,
		Magic:                2,
		Attributes:           0b0011_0000, // transactional | control
		LastOffsetDelta:      numRecords - 1,
		ProducerID:           producerID,
		ProducerEpoch:        0,
		FirstSequence:        -1,
		NumRecords:           numRecords,
		Records:              records,
	}
	raw := rb.AppendTo(nil)
	binary.BigEndian.PutUint32(raw[8:12], uint32(len(raw)-12))
	crc := crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli))
	binary.BigEndian.PutUint32(raw[17:21], crc)
	return raw
}

// buildAbortMarkerRecord builds one control record whose key marks it as an
// ABORT marker (key is int16 version then int16 type; type 0 == abort).
func buildAbortMarkerRecord(offsetDelta int32) []byte {
	r := kmsg.Record{
		OffsetDelta: offsetDelta,
		Key:         []byte{0, 0, 0, 0}, // version=0, type=0 (abort)
	}
	// Record.Length is the byte count after the length varint; AppendTo writes
	// it verbatim. Serialize once with Length=0 (a 1-byte varint) to measure,
	// then set Length (still a 1-byte varint for this small record).
	raw := r.AppendTo(nil)
	r.Length = int32(len(raw) - 1)
	return r.AppendTo(nil)
}

// TestAuditFetchDoubleAbortMarkerNoPanic: a read_committed fetch whose control
// batch carries TWO abort markers for a producer that has ONE pending
// aborted-transaction entry. Pre-fix, the per-record loop calls
// aborter.trackAbortedPID once per marker record; the second call reslices
// a[pid][1:] on an already-deleted (nil) slice and panics the fetch goroutine.
// Java removes the producer id from a Set (idempotent) and inspects only a
// control batch's FIRST record.
func TestAuditFetchDoubleAbortMarkerNoPanic(t *testing.T) {
	t.Parallel()

	records := append(buildAbortMarkerRecord(0), buildAbortMarkerRecord(1)...)
	batch := buildControlBatchBytes(1, 2, records)

	rp := kmsg.NewFetchResponseTopicPartition()
	rp.Partition = 0
	at := kmsg.NewFetchResponseTopicPartitionAbortedTransaction()
	at.ProducerID = 1
	at.FirstOffset = 0
	rp.AbortedTransactions = []kmsg.FetchResponseTopicPartitionAbortedTransaction{at}
	rp.RecordBatches = batch

	opts := kgo.ProcessFetchPartitionOpts{Offset: 0, IsolationLevel: kgo.ReadCommitted()}
	fp, _ := kgo.ProcessFetchPartition(opts, &rp, nil, nil)
	if len(fp.Records) != 0 {
		t.Fatalf("expected control records to be dropped, got %d", len(fp.Records))
	}
}
