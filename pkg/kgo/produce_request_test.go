package kgo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kbin"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

func TestClient_Produce(t *testing.T) {
	var (
		topic, cleanup = tmpTopicPartitions(t, 1)
		numWorkers     = 50
		recsToWrite    = int64(20_000)

		workers      sync.WaitGroup
		writeSuccess atomic.Int64
		writeFailure atomic.Int64

		randRec = func() *Record {
			return &Record{
				Key:   []byte("test"),
				Value: []byte(strings.Repeat("x", rand.Intn(1000))),
				Topic: topic,
			}
		}
	)
	defer cleanup()

	cl, _ := newTestClient(UnknownTopicRetries(-1), MaxBufferedBytes(5000))
	defer cl.Close()

	// Start N workers that will concurrently write to the same partition.
	var recsWritten atomic.Int64
	var fatal atomic.Bool
	for range numWorkers {
		workers.Add(1)

		go func() {
			defer workers.Done()

			for recsWritten.Add(1) <= recsToWrite {
				res := cl.ProduceSync(context.Background(), randRec())
				if err := res.FirstErr(); err == nil {
					writeSuccess.Add(1)
				} else {
					if !errors.Is(err, ErrMaxBuffered) {
						t.Errorf("unexpected error: %v", err)
						fatal.Store(true)
					}

					writeFailure.Add(1)
				}
			}
		}()
	}
	workers.Wait()

	t.Logf("writes succeeded: %d", writeSuccess.Load())
	t.Logf("writes failed:    %d", writeFailure.Load())
	if fatal.Load() {
		t.Fatal("failed")
	}
}

// The produce below actually SUCCEEDS if the code for 769 is not working
// correctly. 769 is about a hanging produce not obeying a record cancelation,
// but we can simulate the same thing.
func TestIssue769(t *testing.T) {
	t.Parallel()

	topic, cleanup := tmpTopic(t)
	defer cleanup()

	cl, _ := newTestClient(
		DefaultProduceTopic(topic),
		UnknownTopicRetries(-1),
		Dialer(new(slowDialer).DialContext),
	)
	defer cl.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	canceled := &Record{Value: []byte("foo"), Context: ctx}
	okay := &Record{Value: []byte("foo")}

	// First check: ensure that an already-canceled record bails right
	// away. This actually bails in the unknown-topic bit of logic,
	// although there is no way to surface that to the end user.
	{
		done := make(chan struct{})
		var rerr error
		cl.Produce(context.Background(), canceled, func(_ *Record, err2 error) {
			defer close(done)
			rerr = err2
		})
		timer := time.NewTimer(3 * time.Second)
		select {
		case <-done:
		case <-timer.C:
			t.Fatal("expected record to fail within 3s")
		}
		if !errors.Is(rerr, context.Canceled) {
			t.Errorf("got %v != exp context.Canceled", rerr)
		}
	}

	// We have to produce one record successfully to ensure the topic is
	// known, then we modify the guts of the client to forget the loaded
	// producer ID.
	{
		done := make(chan struct{})
		var rerr error
		cl.Produce(context.Background(), okay, func(_ *Record, err2 error) {
			defer close(done)
			rerr = err2
		})
		<-done
		if rerr != nil {
			t.Fatal("unexpected error on the first produce")
		}
		cl.producer.id.Store(&producerID{
			id:    -1,
			epoch: -1,
			err:   errReloadProducerID,
		})
	}

	// With a loaded topic but forgotten producer ID, we now ensure that a
	// canceled record fails in the producer ID portion.
	{
		done := make(chan struct{})
		var rerr error
		cl.Produce(context.Background(), canceled, func(_ *Record, err2 error) {
			defer close(done)
			rerr = err2
		})
		timer := time.NewTimer(3 * time.Second)
		select {
		case <-done:
		case <-timer.C:
			t.Fatal("expected record to fail within 3s")
		}
		if pe, ok := errors.AsType[*errProducerIDLoadFail](rerr); !ok || !(errors.Is(pe.err, context.Canceled) || strings.Contains(pe.err.Error(), "canceled")) {
			t.Errorf("got %v != exp errProducerIDLoadFail{context.Canceled}", rerr)
		}
	}

	// We now produce successfully again to ensure the next attempt fails
	// after the producer ID stage.
	{
		done := make(chan struct{})
		var rerr error
		cl.Produce(context.Background(), okay, func(_ *Record, err2 error) {
			defer close(done)
			rerr = err2
		})
		cl.Flush(context.Background())
		<-done
		if rerr != nil {
			t.Fatal("unexpected error on the first produce")
		}
	}

	// This fails before the produce request is issued, which is the furthest we
	// can take the test. We do not use record context's in issued produce requests.
	{
		done := make(chan struct{})
		var rerr error
		cl.Produce(context.Background(), canceled, func(_ *Record, err2 error) {
			defer close(done)
			rerr = err2
		})
		timer := time.NewTimer(3 * time.Second)
		select {
		case <-done:
		case <-timer.C:
			t.Fatal("expected record to fail within 3s")
		}
		if _, ok := errors.AsType[*errProducerIDLoadFail](rerr); ok {
			t.Error("unexpectedly got errProducerIDLoadFail")
		}
		if !errors.Is(rerr, context.Canceled) {
			t.Errorf("got %v != context.Canceled", rerr)
		}
	}
}

func TestIssueProduceBrokerTooOldFailsRecords(t *testing.T) {
	t.Parallel()

	topic, cleanup := tmpTopicPartitions(t, 1)
	defer cleanup()

	// A client pinned to 0.10 issues at most produce v2. Kafka 4.0 (and
	// kfake) no longer take v2; against a broker that still does, there is
	// nothing to test.
	vcl, _ := newTestClient()
	defer vcl.Close()
	versions, err := kmsg.NewPtrApiVersionsRequest().RequestWith(context.Background(), vcl)
	if err != nil {
		t.Fatalf("unable to request api versions: %v", err)
	}
	for _, k := range versions.ApiKeys {
		if k.ApiKey == 0 && k.MinVersion <= 2 {
			t.Skip("broker still takes produce v2")
		}
	}

	cl, _ := newTestClient(
		DefaultProduceTopic(topic),
		MaxVersions(kversion.V0_10_2()),
	)
	defer cl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = cl.ProduceSync(ctx, StringRecord("v")).FirstErr()
	if !errors.Is(err, errBrokerTooOld) {
		t.Fatalf("got %v, want errBrokerTooOld", err)
	}
}

func TestIssueProduceSyncManualPartitionNegativeDoesNotPanic(t *testing.T) {
	t.Parallel()

	topic, cleanup := tmpTopicPartitions(t, 1)
	defer cleanup()

	cl, _ := newTestClient(
		UnknownTopicRetries(-1),
		RecordPartitioner(ManualPartitioner()),
		ProducerLinger(50*time.Millisecond),
	)
	defer cl.Close()

	warmup := cl.ProduceSync(context.Background(), &Record{
		Topic:     topic,
		Partition: 0,
		Value:     []byte("warmup"),
	})
	if err := warmup.FirstErr(); err != nil {
		t.Fatalf("warmup produce failed: %v", err)
	}

	var recovered any
	var err error
	func() {
		defer func() {
			recovered = recover()
		}()
		res := cl.ProduceSync(context.Background(), &Record{
			Topic:     topic,
			Partition: -1,
			Value:     []byte("bad"),
		})
		err = res.FirstErr()
	}()

	if recovered != nil {
		t.Fatalf("ProduceSync panicked for an invalid partition: %v", recovered)
	}
	if err == nil {
		t.Fatal("expected produce error for invalid manual partition, got nil")
	}
	if !strings.Contains(err.Error(), "invalid record partitioning choice") {
		t.Fatalf("unexpected error for invalid manual partition: %v", err)
	}
}

func TestIssue831(t *testing.T) {
	t.Parallel()

	topic, cleanup := tmpTopic(t)
	defer cleanup()

	cl, _ := newTestClient(
		DefaultProduceTopic(topic),
		UnknownTopicRetries(-1),
		MaxBufferedRecords(1),
	)
	defer cl.Close()

	// The first record to finish cancels the rest, which are waiting for
	// the space that record frees.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for range 500 {
		wg.Add(1)
		go cl.Produce(ctx, &Record{Value: []byte("foo")}, func(*Record, error) {
			cancel()
			wg.Done()
		})
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		wg.Wait()
	}()

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("still trying to produce after delay")
	}
}

// This file contains golden tests against kmsg AppendTo's to ensure our custom
// encoding is correct.

func TestPromisedRecAppendTo(t *testing.T) {
	t.Parallel()
	// golden
	kmsgRec := kmsg.Record{
		Length:         1,
		TimestampDelta: 2,
		OffsetDelta:    3,
		Key:            []byte("key"),
		Value:          []byte("value"),
		Headers: []kmsg.Header{
			{Key: "header key 1", Value: []byte("header value 1")},
			{Key: "header key 2", Value: []byte("header value 2")},
		},
	}

	// input
	const prOffsetDelta = 3
	pr := promisedRec{
		Record: &Record{
			Key:   []byte("key"),
			Value: []byte("value"),
			Headers: []RecordHeader{
				{Key: "header key 1", Value: []byte("header value 1")},
				{Key: "header key 2", Value: []byte("header value 2")},
			},
			LeaderEpoch: 1,
			Offset:      2,
		},
	}

	// compare
	exp := kmsgRec.AppendTo(nil)
	got := pr.appendTo(nil, prOffsetDelta)

	if !bytes.Equal(got, exp) {
		t.Error("got != exp")
	}
}

func TestRecBatchAppendTo(t *testing.T) {
	t.Parallel()
	for _, version := range []int16{9, 10, 11, 12, 13, 99} {
		// golden, uncompressed
		kbatch := kmsg.RecordBatch{
			FirstOffset:          0,
			Length:               0, // set below,
			PartitionLeaderEpoch: -1,
			Magic:                2,
			CRC:                  0,      // fill below
			Attributes:           0x0010, // transactional bit set
			LastOffsetDelta:      1,
			FirstTimestamp:       20,
			MaxTimestamp:         24, // recBatch timestamp delta will be 4
			ProducerID:           12,
			ProducerEpoch:        11,
			FirstSequence:        10,
			NumRecords:           2,
			Records: append(
				(&kmsg.Record{
					Length:         1,
					TimestampDelta: 2,
					OffsetDelta:    0, // must be zero
					Key:            []byte("key 1"),
					Value:          []byte("value 1"),
					Headers: []kmsg.Header{
						{Key: "header key 1", Value: []byte("header value 1")},
						{Key: "header key 2", Value: []byte("header value 2")},
					},
				}).AppendTo(nil),
				(&kmsg.Record{
					Length:         3,
					TimestampDelta: 4,
					OffsetDelta:    1, // must be one
					Key:            []byte("key 2"),
					Value:          []byte("value 2"),
				}).AppendTo(nil)...),
		}

		// input
		ourBatch := seqRecBatch{
			seq: 10,
			recBatch: &recBatch{
				firstTimestamp:    20,
				maxTimestampDelta: 4,
				records: []promisedRec{
					{
						Record: &Record{
							Key:   []byte("key 1"),
							Value: []byte("value 1"),
							Headers: []RecordHeader{
								{"header key 1", []byte("header value 1")},
								{"header key 2", []byte("header value 2")},
							},
							LeaderEpoch: 1,
							Offset:      2,
						},
					},
					{
						Record: &Record{
							Key:         []byte("key 2"),
							Value:       []byte("value 2"),
							LeaderEpoch: 3,
							Offset:      4,
						},
					},
				},
			},
		}

		ourBatch.wireLength = 4 + int32(len(kbatch.AppendTo(nil))) // length prefix; required for flexible versioning

		// After compression, we fix the length & crc on kbatch.
		fixFields := func() {
			rawBatch := kbatch.AppendTo(nil)
			kbatch.Length = int32(len(rawBatch[8+4:]))                       // skip first offset (int64) and length
			kbatch.CRC = int32(crc32.Checksum(rawBatch[8+4+4+1+4:], crc32c)) // skip thru crc
		}

		var compressor Compressor
		var checkNum int
		check := func() {
			exp := kbatch.AppendTo(nil)
			gotFull, _ := ourBatch.appendTo(nil, version, 12, 11, true, compressor)
			lengthPrefix := 4
			ourBatchSize := (&kbin.Reader{Src: gotFull}).Int32()
			if version >= 9 {
				r := &kbin.Reader{Src: gotFull}
				ourBatchSize = int32(r.Uvarint()) - 1
				lengthPrefix = len(gotFull) - len(r.Src)
			}
			got := gotFull[lengthPrefix:]
			if ourBatchSize != int32(len(got)) {
				t.Errorf("check %d: incorrect record prefixing written length %d != actual %d", checkNum, ourBatchSize, len(got))
			}

			if !bytes.Equal(got, exp) {
				t.Errorf("check %d: got != exp\n%v\n%v\n", checkNum, got, exp)
			}
			checkNum++
		}

		// ***Uncompressed record batch check***

		fixFields()
		check()

		// ***Compressed record batch check***

		compressor, _ = DefaultCompressor(CompressionCodec{codec: 2}) // snappy
		{
			kbatch.Attributes |= 0x0002 // snappy
			w := byteBuffers.Get().(*bytes.Buffer)
			w.Reset()
			kbatch.Records, _ = compressor.Compress(w, kbatch.Records)
		}

		fixFields()
		check()

		// ***As a produce request***
		txid := "tx"
		kmsgReq := kmsg.ProduceRequest{
			Version:       version,
			TransactionID: &txid,
			Acks:          -1,
			TimeoutMillis: 1000,
			Topics: []kmsg.ProduceRequestTopic{{
				Topic:   "topic",
				TopicID: [16]byte{1: 1, 4: 4, 15: 15},
				Partitions: []kmsg.ProduceRequestTopicPartition{{
					Partition: 1,
					Records:   kbatch.AppendTo(nil),
				}},
			}},
		}
		ourReq := produceRequest{
			version:       version,
			txnID:         &txid,
			acks:          -1,
			timeout:       1000,
			producerID:    12,
			producerEpoch: 11,
			compressor:    compressor,
		}
		ourReq.batches.addSeqBatch("topic", [16]byte{1: 1, 4: 4, 15: 15}, 1, ourBatch)

		exp := kmsgReq.AppendTo(nil)
		got := ourReq.AppendTo(nil)

		if !bytes.Equal(got, exp) {
			t.Errorf("produce request: got != exp\n%v\n%v\n", got, exp)
		}
	}
}

func TestMessageSetAppendTo(t *testing.T) {
	t.Parallel()
	// golden v0, uncompressed
	kset01 := kmsg.MessageV0{
		Offset: 0,
		Key:    []byte("loooooong key 1"), // all keys/values have looooong prefix to allow compression to be shorter
		Value:  []byte("loooooong value 1"),
	}
	kset01.MessageSize = int32(len(kset01.AppendTo(nil)[12:]))
	kset01.CRC = int32(crc32.ChecksumIEEE(kset01.AppendTo(nil)[16:]))

	kset02 := kmsg.MessageV0{
		Offset: 1,
		Key:    []byte("loooooong key 2"),
		Value:  []byte("loooooong value 2"),
	}
	kset02.CRC = int32(crc32.ChecksumIEEE(kset02.AppendTo(nil)[16:]))
	kset02.MessageSize = int32(len(kset02.AppendTo(nil)[12:]))

	// golden v1, uncompressed
	kset11 := kmsg.MessageV1{
		Offset:    0,
		Magic:     1,
		Timestamp: 12,
		Key:       []byte("loooooong key 1"),
		Value:     []byte("loooooong value 1"),
	}
	kset11.CRC = int32(crc32.ChecksumIEEE(kset11.AppendTo(nil)[16:]))
	kset11.MessageSize = int32(len(kset11.AppendTo(nil)[12:]))

	kset12 := kmsg.MessageV1{
		Offset:    1,
		Magic:     1,
		Timestamp: 13,
		Key:       []byte("loooooong key 2"),
		Value:     []byte("loooooong value 2"),
	}
	kset12.CRC = int32(crc32.ChecksumIEEE(kset12.AppendTo(nil)[16:]))
	kset12.MessageSize = int32(len(kset12.AppendTo(nil)[12:]))

	var (
		kset0raw      = append(kset01.AppendTo(nil), kset02.AppendTo(nil)...) // for comparing & compressing
		kset1raw      = append(kset11.AppendTo(nil), kset12.AppendTo(nil)...) // for comparing & compressing
		compressor, _ = DefaultCompressor(CompressionCodec{codec: 2})         // snappy
	)

	// golden v0, compressed
	kset0c := kmsg.MessageV0{
		Offset:     1,
		Attributes: 0x02,
	}
	w := byteBuffers.Get().(*bytes.Buffer)
	w.Reset()
	kset0c.Value, _ = compressor.Compress(w, kset0raw, 1) // version 0, 1 use message set 0
	kset0c.CRC = int32(crc32.ChecksumIEEE(kset0c.AppendTo(nil)[16:]))
	kset0c.MessageSize = int32(len(kset0c.AppendTo(nil)[12:]))

	// golden v1 compressed
	kset1c := kmsg.MessageV1{
		Offset:     1,
		Magic:      1,
		Attributes: 0x02,
		Timestamp:  kset11.Timestamp,
	}
	wbuf := byteBuffers.Get().(*bytes.Buffer)
	wbuf.Reset()
	kset1c.Value, _ = compressor.Compress(wbuf, kset1raw, 2) // version 2 use message set 1
	kset1c.CRC = int32(crc32.ChecksumIEEE(kset1c.AppendTo(nil)[16:]))
	kset1c.MessageSize = int32(len(kset1c.AppendTo(nil)[12:]))

	// input
	ourBatch := seqRecBatch{
		recBatch: &recBatch{
			firstTimestamp:    12,
			maxTimestampDelta: 1,
			records: []promisedRec{
				{
					Record: &Record{
						Key:         []byte("loooooong key 1"),
						Value:       []byte("loooooong value 1"),
						LeaderEpoch: 1,
						Offset:      0,
					},
				},
				{
					Record: &Record{
						Key:         []byte("loooooong key 2"),
						Value:       []byte("loooooong value 2"),
						LeaderEpoch: 3,
						Offset:      1,
					},
				},
			},
		},
	}

	var (
		kset0rawc = kset0c.AppendTo(nil)
		kset1rawc = kset1c.AppendTo(nil)

		got0raw, _ = ourBatch.appendToAsMessageSet(nil, 1, nil)
		got1raw, _ = ourBatch.appendToAsMessageSet(nil, 2, nil)

		got0rawc, _ = ourBatch.appendToAsMessageSet(nil, 1, compressor)
		got1rawc, _ = ourBatch.appendToAsMessageSet(nil, 2, compressor)
	)

	for i, pair := range []struct {
		got []byte
		exp []byte
	}{
		{got0raw, kset0raw},
		{got1raw, kset1raw},
		{got0rawc, kset0rawc},
		{got1rawc, kset1rawc},
	} {
		gotFull := pair.got
		ourBatchSize := (&kbin.Reader{Src: gotFull}).Int32()
		got := gotFull[4:]
		if ourBatchSize != int32(len(got)) {
			t.Errorf("check %d: incorrect record prefixing written length %d != actual %d", i, ourBatchSize, len(got))
		}

		if !bytes.Equal(got, pair.exp) {
			t.Errorf("check %d: got != exp\n%v\n%v", i, got, pair.exp)
		}
	}

	// ***As a produce request***
	kmsgReq := kmsg.ProduceRequest{
		Version:       0,
		Acks:          -1,
		TimeoutMillis: 1000,
		Topics: []kmsg.ProduceRequestTopic{{
			Topic: "topic",
			Partitions: []kmsg.ProduceRequestTopicPartition{{
				Partition: 1,
				Records:   kset0rawc,
			}},
		}},
	}
	ourReq := produceRequest{
		version:    0,
		acks:       -1,
		timeout:    1000,
		compressor: compressor,
	}
	ourReq.batches.addSeqBatch("topic", noID, 1, ourBatch)

	exp := kmsgReq.AppendTo(nil)
	got := ourReq.AppendTo(nil)

	if !bytes.Equal(got, exp) {
		t.Errorf("produce request: got != exp\n%v\n%v\n", got, exp)
	}
}

func BenchmarkAppendBatch(b *testing.B) {
	// ** ourReq and ourBatch copied from above, with longer values **
	ourReq := produceRequest{
		version:       99,
		txnID:         new("tx"),
		acks:          -1,
		timeout:       1000,
		producerID:    12,
		producerEpoch: 11,
	}
	ourBatch := seqRecBatch{
		seq: 10,
		recBatch: &recBatch{
			firstTimestamp:    20,
			maxTimestampDelta: 4,
			records: []promisedRec{
				{
					Record: &Record{
						Key:   []byte("key 1"),
						Value: bytes.Repeat([]byte("value 1"), 1000),
						Headers: []RecordHeader{
							{"header key 1", []byte("header value 1")},
							{"header key 2", []byte("header value 2")},
						},
						LeaderEpoch: 1,
						Offset:      2,
					},
				},
				{
					Record: &Record{
						Key:         []byte("key 2"),
						Value:       bytes.Repeat([]byte("value 2"), 1000),
						LeaderEpoch: 3,
						Offset:      4,
					},
				},
			},
		},
	}
	ourReq.batches.addSeqBatch("topic 1", noID, 1, ourBatch)
	ourReq.batches.addSeqBatch("topic 1", noID, 2, ourBatch)
	ourReq.batches.addSeqBatch("topic 1", noID, 3, ourBatch)
	ourReq.batches.addSeqBatch("topic 1", noID, 4, ourBatch)
	ourReq.batches.addSeqBatch("topic 2", noID, 1, ourBatch)
	ourReq.batches.addSeqBatch("topic 2", noID, 2, ourBatch)

	buf := make([]byte, 10<<10) // broker's reuse input buffers, so we do so here as well
	for _, pair := range []struct {
		name  string
		codec CompressionCodecType
	}{
		{"no compression", CodecNone},
		{"gzip", CodecGzip},
		{"snappy", CodecSnappy},
		{"lz4", CodecLz4},
		{"zstd", CodecZstd},
	} {
		b.Run(pair.name, func(b *testing.B) {
			compressor, _ := DefaultCompressor(CompressionCodec{codec: pair.codec})
			ourReq.compressor = compressor
			for i := 0; i < b.N; i++ {
				buf = ourReq.AppendTo(buf[:0])
			}
			b.Log(len(buf))
		})
	}
}

func TestClient_ProduceLargeMessages(t *testing.T) {
	topicMaxMessageBytesValue := fmt.Sprint(50 * 1024) // 50 KB
	topicCfg := kmsg.CreateTopicsRequestTopicConfig{
		Name:  "max.message.bytes",
		Value: &topicMaxMessageBytesValue,
	}

	topic, cleanup := tmpTopicPartitions(t, 1, topicCfg)
	sampleRecord := func(recordSize int) *Record {
		return &Record{
			Value: []byte(strings.Repeat("x", recordSize)),
			Topic: topic,
		}
	}
	defer cleanup()

	t.Run("LargeMessage_FailureClient", func(t *testing.T) {
		recordSize := 50 * 1024
		cl, _ := newTestClient(
			UnknownTopicRetries(-1),
			// set ProducerBatchMaxBytes to less than record size to trigger client-side error
			ProducerBatchMaxBytes(int32(recordSize-100)),
		)
		defer cl.Close()

		res := cl.ProduceSync(context.Background(), sampleRecord(recordSize))
		err := res.FirstErr()
		if err == nil {
			t.Errorf("expected MessageTooLarge error to be returned but got nil")
			return
		}
		if !errors.Is(err, kerr.MessageTooLarge) {
			t.Errorf("expected MessageTooLarge error but got: %v", err)
		}
		// received error message must contain the record's uncompressed_bytes size
		if !strings.Contains(err.Error(), fmt.Sprintf("uncompressed_bytes=%d", recordSize)) {
			t.Errorf("expected error message to contain uncompressed_bytes=%d but got: %v", recordSize, err)
		}
	})

	t.Run("LargeMessage_FailureBroker", func(t *testing.T) {
		recordSize := 10 * 1024 * 1024
		cl, err := newTestClient(
			UnknownTopicRetries(-1),
			// set ProducerBatchMaxBytes to more than topic max.message.bytes to trigger broker-side error
			ProducerBatchMaxBytes(int32(recordSize+100)),
		)
		if err != nil {
			t.Fatalf("failed to create test client: %v", err)
		}
		defer cl.Close()

		res := cl.ProduceSync(context.Background(), sampleRecord(recordSize))
		err = res.FirstErr()
		// expecting MessageTooLarge error from broker - assumption here is that the 10 MB record when compressed
		// would still be larger than the 50 KB topic max.message.bytes setting at broker-side
		if err == nil {
			t.Errorf("expected MessageTooLarge error to be returned but got nil")
			return
		}
		if !errors.Is(err, kerr.MessageTooLarge) {
			t.Errorf("expected MessageTooLarge error but got: %v", err)
		}
		// error message should contain the record's uncompressed_bytes size
		if !strings.Contains(err.Error(), "uncompressed_bytes=") {
			t.Errorf("expected error message to contain uncompressed_bytes=%d but got: %v", recordSize, err)
		}

		// error message should contain the record's compressed_bytes size
		if !strings.Contains(err.Error(), " compressed_bytes=") {
			t.Errorf("expected error message to contain compressed_bytes=%d but got: %v", recordSize, err)
		}
	})
}
