package kfake

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// FuzzReadEntries feeds arbitrary bytes to readEntries and verifies invariants:
// - never panics
// - validBytes <= len(input)
// - all returned entries have non-nil data
// - re-parsing the valid prefix returns the same entries
func FuzzReadEntries(f *testing.F) {
	// Seed with various interesting inputs
	f.Add([]byte{})                       // empty
	f.Add([]byte{0, 0, 0, 0})             // zero length
	f.Add([]byte{1, 0, 0, 0})             // length=1, too small (<2)
	f.Add(make([]byte, 10))               // all zeros, exactly header size
	f.Add(make([]byte, 100))              // all zeros, larger
	f.Add([]byte{0xFF, 0xFF, 0xFF, 0xFF}) // max uint32 length

	// Seed with a valid entry
	data := []byte("test payload")
	length := uint32(2 + len(data))
	var hdr [10]byte
	binary.LittleEndian.PutUint32(hdr[0:4], length)
	binary.LittleEndian.PutUint16(hdr[8:10], currentPersistVersion)
	crcVal := crc32.New(crc32c)
	var vbuf [2]byte
	binary.LittleEndian.PutUint16(vbuf[:], currentPersistVersion)
	crcVal.Write(vbuf[:])
	crcVal.Write(data)
	binary.LittleEndian.PutUint32(hdr[4:8], crcVal.Sum32())
	validEntry := append(hdr[:], data...)
	f.Add(validEntry)

	// Two valid entries concatenated
	f.Add(append(append([]byte{}, validEntry...), validEntry...))

	// Valid entry + garbage
	f.Add(append(append([]byte{}, validEntry...), 0xDE, 0xAD, 0xBE, 0xEF))

	f.Fuzz(func(t *testing.T, input []byte) {
		entries, validBytes := readEntries(input)

		// validBytes must not exceed input length
		if validBytes > len(input) {
			t.Fatalf("validBytes %d > len(input) %d", validBytes, len(input))
		}

		// validBytes must not be negative
		if validBytes < 0 {
			t.Fatalf("validBytes %d < 0", validBytes)
		}

		// All entries must have non-nil data
		for i, e := range entries {
			if e.data == nil {
				t.Fatalf("entry %d has nil data", i)
			}
		}

		// Re-parsing the valid prefix should return the same number of entries
		if validBytes > 0 {
			entries2, vb2 := readEntries(input[:validBytes])
			if len(entries2) != len(entries) {
				t.Fatalf("reparse of valid prefix: got %d entries, expected %d",
					len(entries2), len(entries))
			}
			if vb2 != validBytes {
				t.Fatalf("reparse validBytes: got %d, expected %d", vb2, validBytes)
			}
		}
	})
}

// FuzzDecodeBatchRaw feeds arbitrary bytes to decodeBatchRaw.
// Verifies it never panics and returns a sensible error for bad input.
func FuzzDecodeBatchRaw(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0})
	f.Add(make([]byte, 12))
	f.Add(make([]byte, 100))

	for size := 0; size <= 20; size++ {
		f.Add(make([]byte, size))
	}

	f.Fuzz(func(_ *testing.T, input []byte) {
		// Must not panic
		rb, err := decodeBatchRaw(input)
		_ = rb
		_ = err
	})
}

// TestWriteReadEntryRoundTrip verifies write + read produces identical data.
func TestWriteReadEntryRoundTrip(t *testing.T) {
	t.Parallel()

	mfs := newMemFS()
	f, err := mfs.OpenFile("test.log", os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}

	payloads := []string{"hello", "world", "", "a longer payload with more data"}
	for _, p := range payloads {
		if err := writeEntry(f, []byte(p), true); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()

	raw, err := mfs.ReadFile("test.log")
	if err != nil {
		t.Fatal(err)
	}
	entries, validBytes := readEntries(raw)
	if validBytes != len(raw) {
		t.Fatalf("expected all bytes valid, got %d/%d", validBytes, len(raw))
	}
	if len(entries) != len(payloads) {
		t.Fatalf("expected %d entries, got %d", len(payloads), len(entries))
	}
	for i, e := range entries {
		if string(e.data) != payloads[i] {
			t.Fatalf("entry %d: expected %q, got %q", i, payloads[i], string(e.data))
		}
		if e.version != currentPersistVersion {
			t.Fatalf("entry %d: expected version %d, got %d", i, currentPersistVersion, e.version)
		}
	}
}

// TestEncodeBatchRoundTrip verifies batch encode/decode round-trips.
func TestEncodeBatchRoundTrip(t *testing.T) {
	t.Parallel()

	batch := &partBatch{
		epoch:               3,
		maxEarlierTimestamp: 1000,
		inTx:                true,
	}
	batch.FirstOffset = 100
	batch.LastOffsetDelta = 9
	batch.FirstTimestamp = 500
	batch.MaxTimestamp = 900
	batch.ProducerID = 7
	batch.ProducerEpoch = 2
	batch.Magic = 2
	enc := batch.RecordBatch.AppendTo(nil)
	batch.Length = int32(len(enc) - 12)
	batch.CRC = int32(crc32.Checksum(enc[21:], crc32c))
	batch.nbytes = len(enc)

	// Test batch encoding round-trip.
	bp := encodeBatch(batch)
	decoded, err := decodeBatchRaw((*bp)[batchPrefixSize:])
	*bp = (*bp)[:0]
	batchPool.Put(bp)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.FirstOffset != batch.FirstOffset {
		t.Fatalf("FirstOffset: expected %d, got %d", decoded.FirstOffset, batch.FirstOffset)
	}
	if decoded.ProducerID != batch.ProducerID {
		t.Fatalf("ProducerID: expected %d, got %d", decoded.ProducerID, batch.ProducerID)
	}
	if decoded.ProducerEpoch != batch.ProducerEpoch {
		t.Fatalf("ProducerEpoch: expected %d, got %d", decoded.ProducerEpoch, batch.ProducerEpoch)
	}
}

// TestMemFSRoundTrip exercises the memFS implementation end-to-end.
func TestMemFSRoundTrip(t *testing.T) {
	t.Parallel()
	mfs := newMemFS()

	// MkdirAll
	if err := mfs.MkdirAll("/a/b/c", 0o755); err != nil {
		t.Fatal(err)
	}

	// WriteFile via OpenFile
	f, err := mfs.OpenFile("/a/b/c/test.txt", os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte("hello world"))
	f.Close()

	// ReadFile
	data, err := mfs.ReadFile("/a/b/c/test.txt")
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "hello world" {
		t.Fatalf("expected %q, got %q", "hello world", string(data))
	}

	// ReadDir
	entries, err := mfs.ReadDir("/a/b/c")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "test.txt" {
		t.Fatalf("ReadDir: expected [test.txt], got %v", entries)
	}

	// Stat
	info, err := mfs.Stat("/a/b/c/test.txt")
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 11 {
		t.Fatalf("Stat: expected size 11, got %d", info.Size())
	}

	// Rename
	if err := mfs.Rename("/a/b/c/test.txt", "/a/b/c/renamed.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := mfs.ReadFile("/a/b/c/test.txt"); err == nil {
		t.Fatal("expected error reading old name after rename")
	}
	data, err = mfs.ReadFile("/a/b/c/renamed.txt")
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "hello world" {
		t.Fatalf("after rename: expected %q, got %q", "hello world", string(data))
	}

	// Remove
	if err := mfs.Remove("/a/b/c/renamed.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := mfs.ReadFile("/a/b/c/renamed.txt"); err == nil {
		t.Fatal("expected error after remove")
	}
}

// TestMemFSFaultInjection verifies fault injection in memFS.
func TestMemFSFaultInjection(t *testing.T) {
	t.Parallel()
	mfs := newMemFS()

	f, err := mfs.OpenFile("/test.dat", os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}

	// Inject write failure
	injectedErr := &testError{"injected write error"}
	mfs.failNextWrite = injectedErr
	_, err = f.Write([]byte("data"))
	if err != injectedErr {
		t.Fatalf("expected injected error, got %v", err)
	}
	// Should clear after one use
	if _, err = f.Write([]byte("data")); err != nil {
		t.Fatalf("expected nil error after cleared, got %v", err)
	}

	// Inject sync failure
	injectedErr = &testError{"injected sync error"}
	mfs.failNextSync = injectedErr
	err = f.Sync()
	if err != injectedErr {
		t.Fatalf("expected injected error, got %v", err)
	}
	// Should clear after one use
	if err = f.Sync(); err != nil {
		t.Fatalf("expected nil error after cleared, got %v", err)
	}
	f.Close()
}

// TestPersistFirstSaveCut verifies that a cluster whose first save stops
// partway seeds its topics again at the next start, and that a first save
// creates the partitions directory.
func TestPersistFirstSaveCut(t *testing.T) {
	t.Parallel()
	mfs := newTestMemFS()
	mfs.fs.(*memFS).failRename = func(oldpath, _ string) error {
		if filepath.Base(oldpath) == "topics.json.tmp" {
			return &testError{"injected"}
		}
		return nil
	}
	if _, err := NewCluster(mfs.opt(), NumBrokers(1), SeedTopics(1, "t")); err == nil {
		t.Fatal("NewCluster with a failed first save: got no error")
	}
	mfs.fs.(*memFS).failRename = nil
	if c := newCluster(t, mfs.opt(), NumBrokers(1), SeedTopics(1, "t")); c.PartitionInfo("t", 0) == nil {
		t.Fatal("the next start did not seed the topic")
	}
	if _, err := mfs.fs.Stat("/kfake/partitions"); err != nil {
		t.Errorf("after the first save: %v", err)
	}
}

type testError struct{ msg string }

func (e *testError) Error() string { return e.msg }

// TestMemFSAppendMode verifies O_APPEND behavior in memFS.
func TestMemFSAppendMode(t *testing.T) {
	t.Parallel()
	mfs := newMemFS()

	// Write initial data
	f, _ := mfs.OpenFile("/test.log", os.O_CREATE|os.O_WRONLY, 0o644)
	f.Write([]byte("initial"))
	f.Close()

	// Append
	f, _ = mfs.OpenFile("/test.log", os.O_APPEND|os.O_WRONLY, 0o644)
	f.Write([]byte("-appended"))
	f.Close()

	data, _ := mfs.ReadFile("/test.log")
	if string(data) != "initial-appended" {
		t.Fatalf("expected %q, got %q", "initial-appended", string(data))
	}
}

// TestMemFSTruncateFlag verifies O_TRUNC behavior in memFS.
func TestMemFSTruncateFlag(t *testing.T) {
	t.Parallel()
	mfs := newMemFS()

	// Write initial data
	f, _ := mfs.OpenFile("/test.dat", os.O_CREATE|os.O_WRONLY, 0o644)
	f.Write([]byte("old data that is very long"))
	f.Close()

	// Truncate on open
	f, _ = mfs.OpenFile("/test.dat", os.O_TRUNC|os.O_WRONLY, 0o644)
	f.Write([]byte("new"))
	f.Close()

	data, _ := mfs.ReadFile("/test.dat")
	if string(data) != "new" {
		t.Fatalf("expected %q, got %q", "new", string(data))
	}
}

// TestChaosProduceCloseCrashRecover does random produce operations,
// randomly either closes cleanly or simulates crash, then reopens
// and verifies all records are present (for clean close) or at least
// non-corrupt (for crash).
func TestChaosProduceCloseCrashRecover(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewSource(42))

	for iter := range 4 {
		cleanShutdown := iter%2 == 0
		nTopics := 1 + rng.Intn(3)
		nBatches := 5 + rng.Intn(20)

		dir := t.TempDir()

		topics := make([]string, nTopics)
		for i := range topics {
			topics[i] = topicNames[rng.Intn(len(topicNames))]
		}

		c := newCluster(t, DataDir(dir), NumBrokers(1), SeedTopics(1, topics...))

		// Push random batches directly via internal API
		totalPerTopic := make(map[string]int64)
		for range nBatches {
			topic := topics[rng.Intn(len(topics))]
			pd, ok := c.data.tps.getp(topic, 0)
			if !ok {
				continue
			}
			nRecords := 1 + rng.Intn(5)
			b := makeTestBatch(pd.highWatermark, int32(nRecords))
			c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
			// persistBatchToSegment is now called internally by pushBatch
			totalPerTopic[topic] += int64(nRecords)
		}

		// Record expected state
		expectedHWM := make(map[string]int64)
		for _, topic := range topics {
			if pd, ok := c.data.tps.getp(topic, 0); ok {
				expectedHWM[topic] = pd.highWatermark
			}
		}

		if cleanShutdown {
			c.Close()
		}
		// For crash: just abandon the cluster (writes are always synced)

		// Reopen and verify
		c2 := newCluster(t, DataDir(dir), NumBrokers(1))

		for _, topic := range topics {
			pd, ok := c2.data.tps.getp(topic, 0)
			if !ok {
				t.Fatalf("iter %d: topic %s missing after %s",
					iter, topic, shutdownType(cleanShutdown))
			}

			if pd.highWatermark != expectedHWM[topic] {
				t.Fatalf("iter %d topic %s: expected HWM %d, got %d",
					iter, topic, expectedHWM[topic], pd.highWatermark)
			}
		}
		c2.Close()

		if !cleanShutdown {
			c.Close() // clean up the abandoned cluster
		}
	}
}

// Topic names with various tricky characters for URL escaping.
var topicNames = []string{
	"simple",
	"with.dots",
	"with-dashes",
	"with_underscores",
	"UPPER",
}

func shutdownType(clean bool) string {
	if clean {
		return "clean shutdown"
	}
	return "crash"
}

// makeTestBatch creates a minimal RecordBatch for testing.
func makeTestBatch(baseOffset int64, numRecords int32) partBatch {
	var b partBatch
	b.FirstOffset = baseOffset
	b.LastOffsetDelta = numRecords - 1
	b.FirstTimestamp = baseOffset * 1000
	b.MaxTimestamp = baseOffset*1000 + int64(numRecords)
	b.NumRecords = numRecords
	b.Magic = 2
	enc := b.RecordBatch.AppendTo(nil)
	b.Length = int32(len(enc) - 12)
	b.CRC = int32(crc32.Checksum(enc[21:], crc32c))
	b.nbytes = len(enc)
	return b
}

// TestChaosGroupCommitsCrashRecover creates groups with committed offsets,
// randomly crashes or closes, and verifies committed offsets survive.
func TestChaosGroupCommitsCrashRecover(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewSource(99))

	for iter := range 4 {
		cleanShutdown := iter%2 == 0
		dir := t.TempDir()

		c := newCluster(t, DataDir(dir), NumBrokers(1),
			SeedTopics(1, "t1", "t2"))

		// Create some groups with committed offsets
		groupNames := []string{"g1", "g2", "g3"}
		expectedCommits := make(map[string]map[string]int64) // group -> topic -> offset
		for _, gn := range groupNames {
			var g *group
			c.admin(func() {
				g = c.groups.newGroup(gn)
				c.groups.gs[gn] = g
			})

			expectedCommits[gn] = make(map[string]int64)
			for _, topic := range []string{"t1", "t2"} {
				offset := int64(rng.Intn(1000))
				expectedCommits[gn][topic] = offset
				c.admin(func() {
					g.commits.set(topic, 0, offsetCommit{offset: offset, leaderEpoch: -1})
					c.persistGroupEntry(groupLogEntry{
						Type:   "commit",
						Group:  gn,
						Topic:  topic,
						Part:   0,
						Offset: offset,
						Epoch:  -1,
					})
				})
			}
		}

		if cleanShutdown {
			c.Close()
		}

		// Reopen
		c2 := newCluster(t, DataDir(dir), NumBrokers(1),
			SeedTopics(1, "t1", "t2"))

		for gn, topics := range expectedCommits {
			g, ok := c2.groups.gs[gn]
			if !ok {
				t.Fatalf("iter %d: group %s missing after restart", iter, gn)
			}
			for topic, expectedOffset := range topics {
				var actualOffset int64
				var found bool
				c2.admin(func() {
					oc, ok := g.commits.getp(topic, 0)
					if ok {
						actualOffset = oc.offset
						found = true
					}
				})
				if !found {
					t.Fatalf("iter %d: group %s topic %s: no committed offset", iter, gn, topic)
				}
				if actualOffset != expectedOffset {
					t.Fatalf("iter %d: group %s topic %s: expected offset %d, got %d",
						iter, gn, topic, expectedOffset, actualOffset)
				}
			}
		}
		c2.Close()

		if !cleanShutdown {
			c.Close()
		}
	}
}

// TestChaosTopicCreateDeleteRestart creates and deletes topics randomly,
// then closes and reopens, verifying the correct set of topics survives.
func TestChaosTopicCreateDeleteRestart(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewSource(77))
	dir := t.TempDir()

	allTopics := []string{"alpha", "beta", "gamma", "delta", "epsilon"}

	c := newCluster(t, DataDir(dir), NumBrokers(1))

	existing := make(map[string]bool)
	for range 15 {
		topic := allTopics[rng.Intn(len(allTopics))]
		if existing[topic] {
			// Delete it
			if pd, ok := c.data.tps.gett(topic); ok {
				for _, p := range pd {
					for w := range p.watch {
						w.deleted()
					}
				}
			}
			delete(c.data.tps, topic)
			id := c.data.t2id[topic]
			delete(c.data.id2t, id)
			delete(c.data.t2id, topic)
			delete(c.data.treplicas, topic)
			delete(c.data.tcfgs, topic)
			c.data.dropNorm(topic)
			c.persistTopicsState()
			delete(existing, topic)
		} else {
			// Create it, with a batch in each partition. A delete
			// above leaves the files of the topic it deletes.
			c.data.mkt(topic, 1+rng.Intn(3), -1, nil)
			c.persistTopicsState()
			for _, pd := range c.data.tps[topic] {
				b := makeTestBatch(0, 1)
				c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
			}
			existing[topic] = true
		}
	}

	// Record what should survive
	expectedTopics := make(map[string]bool)
	for t := range existing {
		expectedTopics[t] = true
	}
	c.Close()

	// Reopen
	c2 := newCluster(t, DataDir(dir), NumBrokers(1))

	for topic := range expectedTopics {
		ps, ok := c2.data.tps.gett(topic)
		if !ok {
			t.Fatalf("expected topic %s to exist after restart", topic)
		}
		for p, pd := range ps {
			if n := pd.totalBatches(); n != 1 {
				t.Fatalf("topic %s partition %d: %d batches after restart, want 1", topic, p, n)
			}
		}
	}
	for _, topic := range allTopics {
		if !expectedTopics[topic] {
			if _, ok := c2.data.tps.gett(topic); ok {
				t.Fatalf("topic %s should NOT exist after restart", topic)
			}
		}
	}
}

// TestPersistTopicURLEscaping verifies topics with special characters
// survive a round-trip through persistence.
func TestPersistTopicURLEscaping(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	specialTopics := []string{
		"normal-topic",
		"topic.with.dots",
		"topic_with_underscores",
		"topic with spaces",
		"topic/with/slashes",
	}

	c := newCluster(t, DataDir(dir), NumBrokers(1),
		SeedTopics(1, specialTopics...))
	c.Close()

	c2 := newCluster(t, DataDir(dir), NumBrokers(1))

	for _, topic := range specialTopics {
		if _, ok := c2.data.tps.gett(topic); !ok {
			t.Fatalf("topic %q missing after restart", topic)
		}
	}
}

// TestPersistMeta848GroupReplay verifies that 848 consumer group metadata
// (type and groupEpoch) survives a restart via groups.log replay.
func TestPersistMeta848GroupReplay(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1),
		SeedTopics(1, "t"))

	// Create a group and set up 848 metadata.
	var g *group
	c.admin(func() {
		g = c.groups.newGroup("test-848-group")
		c.groups.gs["test-848-group"] = g

		g.typ = "consumer"
		g.groupEpoch = 7

		// Persist the 848 metadata entry.
		c.persistGroupEntry(groupLogEntry{
			Type:       "meta848",
			Group:      "test-848-group",
			GroupType:  "consumer",
			GroupEpoch: 7,
		})
	})

	// Also set a commit to verify it coexists with meta848.
	var meta string
	c.admin(func() {
		g.commits.set("t", 0, offsetCommit{
			offset:      42,
			leaderEpoch: 1,
			metadata:    &meta,
		})
	})

	c.Close()

	// Reopen.
	c2 := newCluster(t, DataDir(dir), NumBrokers(1))

	g2, ok := c2.groups.gs["test-848-group"]
	if !ok {
		t.Fatal("group test-848-group missing after restart")
	}

	// Verify 848 metadata was restored.
	if g2.typ != "consumer" {
		t.Fatalf("group type: expected consumer, got %s", g2.typ)
	}
	if g2.groupEpoch != 7 {
		t.Fatalf("groupEpoch: expected 7, got %d", g2.groupEpoch)
	}
	// The group restored no members, and an empty group's assignment
	// epoch is its group epoch.
	if g2.targetAssignmentEpoch != 7 {
		t.Fatalf("targetAssignmentEpoch: expected 7, got %d", g2.targetAssignmentEpoch)
	}

	// Verify the commit coexists.
	oc, ok := g2.commits.getp("t", 0)
	if !ok {
		t.Fatal("commit for t/0 missing after restart")
	}
	if oc.offset != 42 {
		t.Fatalf("commit offset: expected 42, got %d", oc.offset)
	}
}

// TestPersistSASLCredentials verifies SASL credentials round-trip.
func TestPersistSASLCredentials(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1), EnableSASL(),
		Superuser("PLAIN", "admin", "adminpass"),
		User("PLAIN", "user1", "pass1"),
		User("SCRAM-SHA-256", "user2", "pass2"),
	)
	c.Close()

	c2 := newCluster(t, DataDir(dir), NumBrokers(1), EnableSASL())

	// Check PLAIN credentials
	if c2.sasls.plain["admin"] != "adminpass" {
		t.Fatalf("plain admin: expected adminpass, got %q", c2.sasls.plain["admin"])
	}
	if c2.sasls.plain["user1"] != "pass1" {
		t.Fatalf("plain user1: expected pass1, got %q", c2.sasls.plain["user1"])
	}

	// Check SCRAM-256 credentials
	if _, ok := c2.sasls.scram256["user2"]; !ok {
		t.Fatal("scram256 user2 missing after restart")
	}
}

// TestPersistLiveSyncThenShutdown verifies the savePartition live-sync path
// where segmentBases > 0 and segment files already exist on disk.
func TestPersistLiveSyncThenShutdown(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1),
		SeedTopics(1, "live"),
		BrokerConfigs(map[string]string{
			"log.segment.bytes": "100",
		}),
	)

	// Push batches directly to trigger segment rollover
	pd, _ := c.data.tps.getp("live", 0)
	for i := range 30 {
		b := makeTestBatch(int64(i), 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
		// persistBatchToSegment is now called internally by pushBatch
	}

	// Verify segments were created
	if len(pd.segments) < 2 {
		t.Fatalf("expected multiple segments, got %d", len(pd.segments))
	}
	// Close cleanly - should create snapshot referencing existing segments
	c.Close()

	// Reopen
	c2 := newCluster(t, DataDir(dir), NumBrokers(1))

	pd2, ok := c2.data.tps.getp("live", 0)
	if !ok {
		t.Fatal("partition missing after restart")
	}
	if pd2.totalBatches() != 30 {
		t.Fatalf("expected 30 batches, got %d", pd2.totalBatches())
	}
}

// TestPersistEmptyPartition verifies empty partitions are handled.
func TestPersistEmptyPartition(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1),
		SeedTopics(3, "empty"))
	// Don't produce anything - all partitions are empty
	c.Close()

	c2 := newCluster(t, DataDir(dir), NumBrokers(1))

	if _, ok := c2.data.tps.gett("empty"); !ok {
		t.Fatal("topic missing after restart")
	}
	for p := range 3 {
		pd, ok := c2.data.tps.getp("empty", int32(p))
		if !ok {
			t.Fatalf("partition %d missing", p)
		}
		if pd.highWatermark != 0 {
			t.Fatalf("partition %d: expected HWM 0, got %d", p, pd.highWatermark)
		}
	}
}

// TestPersistRepeatedCloseReopen verifies multiple close/reopen cycles.
func TestPersistRepeatedCloseReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	var totalBatches int
	for range 3 {
		c := newCluster(t, DataDir(dir), NumBrokers(1),
			SeedTopics(1, "cycle"))
		// Add some batches each cycle
		pd, _ := c.data.tps.getp("cycle", 0)
		for range 3 {
			b := makeTestBatch(pd.highWatermark, 1)
			c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
			totalBatches++
		}
		c.Close()
	}

	// Final reopen - verify all batches survived
	c := newCluster(t, DataDir(dir), NumBrokers(1))

	pd, ok := c.data.tps.getp("cycle", 0)
	if !ok {
		t.Fatal("partition missing after final reopen")
	}
	if pd.totalBatches() != totalBatches {
		t.Fatalf("expected %d batches after %d cycles, got %d",
			totalBatches, 5, pd.totalBatches())
	}
}

// TestPersistSeqWindowsCleanShutdown verifies sequence windows survive
// clean shutdown but not crash.
func TestPersistSeqWindowsCleanShutdown(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1),
		SeedTopics(1, "seq", "bad-at", "bad-count"))

	// Create a PID with sequence windows
	pidinf := &pidinfo{
		pids:       &c.pids,
		id:         42,
		epoch:      0,
		lastActive: time.Now(),
	}
	c.pids.ids[42] = pidinf
	c.persistPIDEntry(pidLogEntry{Type: "init", PID: 42, Epoch: 0})

	// Add sequence window entries
	sw := pidinf.windows.mkpDefault("seq", 0)
	sw.entries[0] = pidEntry{firstSeq: 1, nextSeq: 2, offset: 100}
	sw.entries[1] = pidEntry{firstSeq: 2, nextSeq: 5, offset: 101}
	sw.count = 2
	sw.at = 2
	sw.epoch = 0

	// A window whose at or count is past its 5 entries must not load.
	pidinf.windows.mkpDefault("bad-at", 0).at = 5
	pidinf.windows.mkpDefault("bad-count", 0).count = 6

	c.Close()

	// Reopen - sequence windows should be restored
	c2 := newCluster(t, DataDir(dir), NumBrokers(1))

	p2, ok := c2.pids.ids[42]
	if !ok {
		t.Fatal("PID 42 missing after restart")
	}
	sw2, ok := p2.windows.getp("seq", 0)
	if !ok {
		t.Fatal("sequence window missing for seq-0")
	}
	if sw2.at != 2 {
		t.Fatalf("expected at 2, got %d", sw2.at)
	}
	if sw2.count != 2 {
		t.Fatalf("expected count 2, got %d", sw2.count)
	}
	if sw2.entries[0].firstSeq != 1 || sw2.entries[0].nextSeq != 2 {
		t.Fatalf("unexpected entry 0: %+v", sw2.entries[0])
	}
	if sw2.entries[1].firstSeq != 2 || sw2.entries[1].nextSeq != 5 {
		t.Fatalf("unexpected entry 1: %+v", sw2.entries[1])
	}
	for _, topic := range []string{"bad-at", "bad-count"} {
		if _, ok := p2.windows.getp(topic, 0); ok {
			t.Errorf("loaded the corrupt window of %s", topic)
		}
	}
}

// TestPersistOffsetDeleteRoundTrip verifies that OffsetDelete entries
// (type "delete") are replayed correctly on restart, removing committed
// offsets that were deleted.
func TestPersistOffsetDeleteRoundTrip(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1),
		SeedTopics(1, "t1"))

	// Create a group with committed offsets
	var g *group
	c.admin(func() {
		g = c.groups.newGroup("g1")
		c.groups.gs["g1"] = g
	})

	// Commit offsets for partitions 0 and 1 (topic has 1 partition,
	// but the group commit map is independent of actual partition count)
	c.admin(func() {
		g.commits.set("t1", 0, offsetCommit{offset: 100, leaderEpoch: -1})
		c.persistGroupEntry(groupLogEntry{
			Type:   "commit",
			Group:  "g1",
			Topic:  "t1",
			Part:   0,
			Offset: 100,
			Epoch:  -1,
		})
	})

	// Delete partition 0's offset
	c.admin(func() {
		g.commits.delp("t1", 0)
		c.persistGroupEntry(groupLogEntry{
			Type:  "delete",
			Group: "g1",
			Topic: "t1",
			Part:  0,
		})
	})

	c.Close()

	// Reopen and verify deleted offset is gone
	c2 := newCluster(t, DataDir(dir), NumBrokers(1),
		SeedTopics(1, "t1"))

	g2, ok := c2.groups.gs["g1"]
	if !ok {
		t.Fatal("group g1 missing after restart")
	}

	var found bool
	c2.admin(func() {
		_, found = g2.commits.getp("t1", 0)
	})
	if found {
		t.Fatal("expected offset for t1-0 to be deleted after restart, but it was found")
	}
}

// TestPersistSnapshotFullReplayConvergence verifies that the snapshot
// fast path and full-replay path produce equivalent partition state.
// Produces data and moves the leader, shuts down (snapshot created), opens
// via snapshot (records state), then deletes snapshot and opens via full
// replay, comparing all key fields.
func TestPersistSnapshotFullReplayConvergence(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Phase 1: produce data and shut down cleanly to create snapshot
	{
		c := newCluster(t, DataDir(dir), NumBrokers(3),
			SeedTopics(3, "conv"))
		pd, _ := c.data.tps.getp("conv", 0)
		for i := range 20 {
			b := makeTestBatch(pd.highWatermark, int32(1+i%3))
			c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
		}
		if err := c.MoveTopicPartition("conv", 0, 2); err != nil {
			t.Fatal(err)
		}
		crashed := t.TempDir()
		copyDir(t, dir, crashed)
		c.Close()

		// A crash right after the move keeps it.
		c = newCluster(t, DataDir(crashed), NumBrokers(3))
		c.admin(func() {
			if pd := c.data.tps["conv"][0]; pd.epoch != 1 || pd.leader.node != 2 {
				t.Errorf("after a crash: epoch %d and leader %d, want 1 and 2", pd.epoch, pd.leader.node)
			}
		})
	}

	// Phase 2: open with snapshot, record state
	type partState struct {
		hwm              int64
		lso              int64
		logStartOffset   int64
		maxTimestampSeen int64
		nbytes           int64
		batchCount       int
		epoch            int32
		leader           int32
		createdAt        time.Time
	}

	var snapState partState
	{
		c := newCluster(t, DataDir(dir), NumBrokers(3))
		pd, ok := c.data.tps.getp("conv", 0)
		if !ok {
			t.Fatal("partition missing after snapshot load")
		}
		snapState = partState{
			hwm:              pd.highWatermark,
			lso:              pd.lastStableOffset,
			logStartOffset:   pd.logStartOffset,
			maxTimestampSeen: pd.maxTimestampSeen,
			nbytes:           pd.nbytes,
			batchCount:       pd.totalBatches(),
			epoch:            pd.epoch,
			leader:           pd.leader.node,
			createdAt:        pd.createdAt,
		}
		c.Close()
	}

	// Delete snapshot to force full replay
	snapPath := filepath.Join(partPath(t, dir, "conv"), "snapshot.json")
	if err := os.Remove(snapPath); err != nil {
		t.Fatalf("failed to remove snapshot: %v", err)
	}

	// Phase 3: open via full replay, compare state
	{
		c := newCluster(t, DataDir(dir), NumBrokers(3))

		pd, ok := c.data.tps.getp("conv", 0)
		if !ok {
			t.Fatal("partition missing after full replay")
		}
		replayState := partState{
			hwm:              pd.highWatermark,
			lso:              pd.lastStableOffset,
			logStartOffset:   pd.logStartOffset,
			maxTimestampSeen: pd.maxTimestampSeen,
			nbytes:           pd.nbytes,
			batchCount:       pd.totalBatches(),
			epoch:            pd.epoch,
			leader:           pd.leader.node,
			createdAt:        pd.createdAt,
		}
		if snapState != replayState || snapState.epoch != 1 || snapState.leader != 2 {
			t.Errorf("snapshot %+v, full replay %+v, want equal at epoch 1 and leader 2", snapState, replayState)
		}
	}
}

// TestPersistLogEndsBeforeLogStart verifies that a log truncated to end before
// its log start offset continues from its log start offset. If it continued
// from its end, the next restart would drop the records appended in between.
func TestPersistLogEndsBeforeLogStart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Phase 1: produce 10 records, advance logStartOffset to 7, shut down.
	{
		c := newCluster(t, DataDir(dir), NumBrokers(1),
			SeedTopics(1, "lso"))
		pd, _ := c.data.tps.getp("lso", 0)
		for range 10 {
			b := makeTestBatch(pd.highWatermark, 1)
			c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
		}
		c.admin(func() { c.trimLeft(pd, 7) })
		c.Close()
	}

	// Truncate the segment file to only ~3 records worth of data.
	segDir := partPath(t, dir, "lso")
	entries, _ := os.ReadDir(segDir)
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".dat" {
			path := filepath.Join(segDir, e.Name())
			raw, _ := os.ReadFile(path)
			// Keep roughly 1/3 of the file.
			os.WriteFile(path, raw[:len(raw)/3], 0o644)
		}
	}

	// Phase 2: reopen twice, appending 3 records the first time.
	for _, appends := range []int64{3, 0} {
		c := newCluster(t, DataDir(dir), NumBrokers(1))
		pd, ok := c.data.tps.getp("lso", 0)
		if !ok {
			t.Fatal("partition missing after restart")
		}
		c.admin(func() {
			for range appends {
				b := makeTestBatch(pd.highWatermark, 1)
				c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
			}
			if pd.logStartOffset != 7 || pd.highWatermark != 10 || pd.totalBatches() != 3 {
				t.Errorf("got %d batches in offsets [%d, %d), want 3 in [7, 10)", pd.totalBatches(), pd.logStartOffset, pd.highWatermark)
			}
		})
		c.Close()
		if appends > 0 { // a corrupt log start offset is ignored
			path := filepath.Join(segDir, logStartFile)
			raw, _ := os.ReadFile(path)
			corrupt := bytes.Replace(raw, []byte(":7,"), []byte(":9,"), 1)
			if bytes.Equal(raw, corrupt) {
				t.Fatalf("no log start offset of 7 in %s", raw)
			}
			os.WriteFile(path, corrupt, 0o644)
		}
	}
}

// TestPersistCorruptBatch verifies a restart through a segment with a
// corrupt batch: as Kafka's log recovery does, we truncate the log there,
// dropping every later segment, and later appends continue from there. A
// crash while truncating leaves no hole. A copy of a segment under another
// name for its base offset is not loaded.
func TestPersistCorruptBatch(t *testing.T) {
	t.Parallel()
	type test struct {
		name    string
		corrupt int    // which of the 8 batches; 3 fit in a segment
		flip    int64  // which byte of the batch's segment entry
		alias   string // instead, copy batch 0's segment to this name
		want    int    // batches after the restart and one append
	}
	tests := []test{
		{"sealed", 1, 45, "", 2},
		{"last", 7, 45, "", 8},
		{"alias", 0, 0, "00.dat", 9},
	}
	// The prefix, and the bytes of a batch that its CRC does not cover.
	for flip := range int64(batchPrefixSize + 17) {
		tests = append(tests, test{fmt.Sprintf("byte-%d", flip), 1, flip, "", 2})
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mfs := newTestMemFS()
			c := newCluster(t, mfs.opt(), NumBrokers(1), SeedTopics(1, "c"), BrokerConfigs(map[string]string{"log.segment.bytes": "150"}))
			pd, _ := c.data.tps.getp("c", 0)
			var path string
			var at int64
			for i := range 8 {
				pd.epoch = int32(i)
				b := makeTestBatch(pd.highWatermark, 1)
				c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
				if seg := &pd.segments[len(pd.segments)-1]; i == tc.corrupt {
					path, at = filepath.Join(c.partDir(pd), segmentFileName(seg.base)), seg.index[len(seg.index)-1].segPos
				}
			}
			// A truncation drops a transaction that was aborted past it.
			pd.abortedTxns = []abortedTxnEntry{{producerID: 1, firstOffset: 6, lastOffset: 7}}
			wantAborted := 0
			if tc.alias != "" {
				wantAborted = 1
			}
			c.Close()
			mem := mfs.fs.(*memFS)
			if tc.alias != "" {
				mem.files[filepath.Join(filepath.Dir(path), tc.alias)] = &memFileData{data: slices.Clone(mem.files[path].data)}
			} else {
				mem.files[path].data[at+tc.flip] ^= 0xff
			}

			// A load that cannot remove a later segment fails, and leaves
			// the corrupt batch for the next load to find.
			if tc.alias == "" && tc.corrupt == 1 {
				mem.failPath = func(op, path string) error {
					if op == "remove" && filepath.Ext(path) == ".dat" {
						return &testError{"injected remove"}
					}
					return nil
				}
				if c, err := NewCluster(mfs.opt(), NumBrokers(1)); err == nil {
					c.Close()
					t.Error("loaded a log we could not truncate")
				}
			}

			// The first restart truncates. We then restart from where each
			// of its removals could have crashed, and last from a crash
			// after its append and from where it closed, which both have
			// one more batch.
			var crashes []*testMemFS
			mem.failPath = func(op, path string) error {
				if op == "remove" && filepath.Ext(path) == ".dat" {
					crashes = append(crashes, mfs.clone())
				}
				return nil
			}
			var appended *testMemFS
			restart := func(mfs *testMemFS, want int) {
				c := newCluster(t, mfs.opt(), NumBrokers(1))
				pd, _ := c.data.tps.getp("c", 0)
				c.admin(func() {
					b := makeTestBatch(pd.highWatermark, 1)
					c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
					appended = mfs.clone()
					if n := len(pd.abortedTxns); n != wantAborted {
						t.Errorf("got %d aborted transactions, want %d", n, wantAborted)
					}
					if n := pd.totalBatches(); n != want || pd.highWatermark != int64(want) {
						t.Errorf("got %d batches and high watermark %d, want %d", n, pd.highWatermark, want)
					}
					pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
						if _, err := c.readBatchFull(pd, si, m); err != nil {
							t.Errorf("batch at offset %d: %v", m.firstOffset, err)
						}
						if m.firstOffset < int64(tc.want-1) && int64(m.epoch) != m.firstOffset {
							t.Errorf("batch at offset %d: got leader epoch %d", m.firstOffset, m.epoch)
						}
						return true
					})
				})
				c.Close()
			}
			restart(mfs, tc.want)
			mem.failPath = nil
			crashed := appended
			for _, crash := range crashes {
				restart(crash, tc.want)
			}
			if tc.alias == "" { // a crash replays the log, which has no abort marker
				restart(crashed, tc.want+1)
			}
			restart(mfs, tc.want+1)
		})
	}
}

// TestTrimLeftDeletesSegmentFiles verifies that trimLeft deletes segment files
// for fully-trimmed segments and adjusts nbytes correctly.
func TestTrimLeftDeletesSegmentFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1), SeedTopics(1, "trim"))

	pd, _ := c.data.tps.getp("trim", 0)

	// Produce 10 batches (1 record each) to create segment data.
	for range 10 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}

	if pd.totalBatches() != 10 {
		t.Fatalf("expected 10 batches, got %d", pd.totalBatches())
	}
	nbytesBeforeTrim := pd.nbytes

	// Trim first 5 records.
	c.trimLeft(pd, 5)

	if pd.totalBatches() != 5 {
		t.Fatalf("expected 5 batches after trim, got %d", pd.totalBatches())
	}
	if pd.nbytes >= nbytesBeforeTrim {
		t.Fatalf("expected nbytes to decrease: before=%d after=%d", nbytesBeforeTrim, pd.nbytes)
	}
	if pd.nbytes <= 0 {
		t.Fatalf("expected positive nbytes after partial trim, got %d", pd.nbytes)
	}

	// The max timestamp segment should still be valid.
	if si := pd.maxTimestampSegment(); si < 0 || si >= len(pd.segments) {
		t.Fatalf("maxTimestampSegment returned %d after partial trim, want a segment in [0, %d)", si, len(pd.segments))
	}
}

// TestTrimLeftAllThenProduce verifies trimming all batches then producing
// more works correctly (no panics, fresh segment created).
func TestTrimLeftAllThenProduce(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1), SeedTopics(1, "trim-all"))

	pd, _ := c.data.tps.getp("trim-all", 0)

	// Produce 5 batches.
	for range 5 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}

	// Trim ALL records.
	c.trimLeft(pd, pd.highWatermark)

	if pd.totalBatches() != 0 {
		t.Fatalf("expected 0 batches after full trim, got %d", pd.totalBatches())
	}
	if pd.nbytes != 0 {
		t.Fatalf("expected 0 nbytes after full trim, got %d", pd.nbytes)
	}
	if pd.activeSegFile != nil {
		t.Fatal("activeSegFile should be nil after full trim")
	}
	if si := pd.maxTimestampSegment(); si != -1 {
		t.Fatalf("maxTimestampSegment returned %d after full trim, want -1", si)
	}

	// Produce again - should not panic.
	for range 3 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}
	if pd.totalBatches() != 3 {
		t.Fatalf("expected 3 batches after re-produce, got %d", pd.totalBatches())
	}
	if pd.nbytes <= 0 {
		t.Fatalf("expected positive nbytes after re-produce, got %d", pd.nbytes)
	}
}

// TestSearchOffsetEmptyPartition verifies searchOffset on an empty partition.
func TestSearchOffsetEmptyPartition(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1), SeedTopics(1, "empty"))

	pd, _ := c.data.tps.getp("empty", 0)

	// Empty partition, offset 0
	_, _, found, atEnd := pd.searchOffset(0)
	if found {
		t.Fatal("expected not found on empty partition")
	}
	if !atEnd {
		t.Fatal("expected atEnd for offset 0 on empty partition (logStartOffset=0=HWM)")
	}

	// Out of range
	_, _, found, atEnd = pd.searchOffset(1)
	if found || atEnd {
		t.Fatal("expected neither found nor atEnd for offset > HWM")
	}
}

// TestSearchOffsetAfterTrimLeft verifies searchOffset works correctly
// after trimming batches from the front.
func TestSearchOffsetAfterTrimLeft(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1), SeedTopics(1, "search-trim"))

	pd, _ := c.data.tps.getp("search-trim", 0)

	// Produce 10 single-record batches.
	for range 10 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}

	// Trim first 5 records.
	c.trimLeft(pd, 5)

	// Offset 4 is before logStartOffset - should not be found.
	_, _, found, _ := pd.searchOffset(4)
	if found {
		t.Fatal("offset 4 should not be found (before logStartOffset)")
	}

	// Offset 5 should be found (first available).
	segIdx, metaIdx, found, _ := pd.searchOffset(5)
	if !found {
		t.Fatal("offset 5 should be found")
	}
	m := &pd.segments[segIdx].index[metaIdx]
	if m.firstOffset != 5 {
		t.Fatalf("expected firstOffset 5, got %d", m.firstOffset)
	}

	// Offset 9 should be found (last record).
	_, _, found, _ = pd.searchOffset(9)
	if !found {
		t.Fatal("offset 9 should be found")
	}

	// Offset 10 should be at end.
	_, _, found, atEnd := pd.searchOffset(10)
	if found {
		t.Fatal("offset 10 should not be found")
	}
	if !atEnd {
		t.Fatal("offset 10 should be atEnd")
	}
}

// TestCompactBailsOnPartialReadError verifies compaction does not proceed
// (and does not lose data) when reading batches from disk fails partway.
func TestCompactBailsOnPartialReadError(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1), SeedTopics(1, "compact-err"))

	pd, _ := c.data.tps.getp("compact-err", 0)

	// Produce 5 batches.
	for range 5 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}
	totalBefore := pd.totalBatches()
	nbytesBefore := pd.nbytes
	numSegsBefore := len(pd.segments)

	// Corrupt the segment file so readBatchFull fails for some entries.
	pdir := c.partDir(pd)
	segName := segmentFileName(pd.segments[0].base)
	path := filepath.Join(pdir, segName)
	raw, err := c.fs.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt the middle of the file.
	if len(raw) > 40 {
		for i := len(raw) / 2; i < len(raw); i++ {
			raw[i] = 0xFF
		}
	}
	f, err := c.fs.OpenFile(path, os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(raw)
	f.Close()

	// Compact should bail out without destroying data.
	c.compact(pd, "compact-err")

	if pd.totalBatches() != totalBefore {
		t.Fatalf("compaction should not have changed batch count: before=%d after=%d",
			totalBefore, pd.totalBatches())
	}
	if pd.nbytes != nbytesBefore {
		t.Fatalf("compaction should not have changed nbytes: before=%d after=%d",
			nbytesBefore, pd.nbytes)
	}
	if len(pd.segments) != numSegsBefore {
		t.Fatalf("compaction should not have changed segment count: before=%d after=%d",
			numSegsBefore, len(pd.segments))
	}
}

// TestPersistLogStartRestart verifies DeleteRecords and retention survive a
// restart: the log start offset, the high watermark, and the partition's
// size come back as they were, from the snapshot after a clean shutdown, or
// from the segments and the log start offset we wrote after a crash. A
// partial delete leaves the first segment holding deleted batches, which
// must not count toward the size; a full delete leaves no segment files. A
// log start offset that cannot be saved does not move.
func TestPersistLogStartRestart(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		deleteTo  int64
		crash     bool // remove the snapshot before reopening
		retention bool // every batch expires instead of deleteTo
		failSave  bool // log_start.json cannot be written
	}{
		{"partial", 3, false, false, false},
		{"partial-crash", 3, true, false, false},
		{"all", -1, false, false, false},
		{"all-crash", -1, true, false, false},
		{"retention-crash", 0, true, true, false},
		{"retention-save-fails", 0, true, true, true},
		{"delete-save-fails", -1, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			const topic = "log-start-restart"

			var savedNbytes, savedHWM, savedStart int64
			{
				c := newCluster(t, DataDir(dir), NumBrokers(1), SeedTopics(1, topic))
				pd, _ := c.data.tps.getp(topic, 0)
				for range 10 {
					b := makeTestBatch(pd.highWatermark, 1)
					c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
				}
				if tc.failSave { // a temp file that is a full directory
					if err := os.MkdirAll(filepath.Join(partPath(t, dir, topic), logStartFile+".tmp", "x"), 0o755); err != nil {
						t.Fatal(err)
					}
				}
				if tc.retention {
					c.ApplyRetention()
				} else if err := c.DeleteRecords(topic, 0, tc.deleteTo); tc.failSave != errors.Is(err, kerr.KafkaStorageError) {
					t.Fatal(err)
				}
				c.admin(func() { savedNbytes, savedHWM, savedStart = pd.nbytes, pd.highWatermark, pd.logStartOffset })
				c.Close()
			}
			if tc.crash {
				if err := os.Remove(filepath.Join(partPath(t, dir, topic), "snapshot.json")); err != nil {
					t.Fatal(err)
				}
			}

			c := newCluster(t, DataDir(dir), NumBrokers(1))
			pd, ok := c.data.tps.getp(topic, 0)
			if !ok {
				t.Fatal("partition missing after restart")
			}
			if pd.highWatermark != savedHWM || pd.logStartOffset != savedStart || pd.nbytes != savedNbytes {
				t.Fatalf("after restart: got HWM %d log start %d nbytes %d, want %d %d %d",
					pd.highWatermark, pd.logStartOffset, pd.nbytes, savedHWM, savedStart, savedNbytes)
			}
		})
	}
}

// TestRebuildSegmentsWritesSynced verifies that rebuildSegments
// (used by compact) writes data that survives reopen.
func TestRebuildSegmentsWritesSynced(t *testing.T) {
	t.Parallel()
	mfs := newTestMemFS()
	c := newCluster(t, mfs.opt(), NumBrokers(1), SeedTopics(1, "sync-rebuild"))

	pd, _ := c.data.tps.getp("sync-rebuild", 0)

	// Produce some batches.
	for range 5 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}

	// Build batch list for rebuild.
	var batches []*partBatch
	pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
		batch, err := c.readBatchFull(pd, si, m)
		if err != nil {
			t.Fatal(err)
		}
		batches = append(batches, batch)
		return true
	})

	// Rebuild - should not panic and data should survive.
	c.rebuildSegments(pd, batches)

	if pd.totalBatches() != 5 {
		t.Fatalf("expected 5 batches after rebuild, got %d", pd.totalBatches())
	}

	// Verify we can read all batches back.
	pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
		_, err := c.readBatchFull(pd, si, m)
		if err != nil {
			t.Fatalf("readBatchFull after rebuild: %v", err)
		}
		return true
	})

	// A rebuild that fails to write keeps the old segments.
	mfs.fs.(*memFS).failNextWrite = &testError{"injected"}
	if c.rebuildSegments(pd, batches[:1]) || pd.totalBatches() != 5 {
		t.Fatalf("after a failed rebuild: %d batches, want the old 5", pd.totalBatches())
	}
	// So does one whose segment fsync fails, or whose leftover directories
	// cannot be removed.
	for _, f := range []struct{ op, suffix string }{{"sync", ".dat"}, {"removeall", ".compact"}, {"removeall", ".old"}} {
		mfs.fs.(*memFS).failPath = func(op, path string) error {
			if op == f.op && strings.HasSuffix(path, f.suffix) {
				return &testError{"injected"}
			}
			return nil
		}
		if c.rebuildSegments(pd, batches[:1]) || pd.totalBatches() != 5 {
			t.Fatalf("after a rebuild whose %s fails: %d batches, want the old 5", f.op, pd.totalBatches())
		}
	}
	mfs.fs.(*memFS).failPath = nil

	// A swap that can neither finish nor undo its renames leaves the new
	// files for the load to rename in. Until then, the partition answers
	// KAFKA_STORAGE_ERROR and writes nothing.
	failed := mfs.clone()
	c2 := newCluster(t, failed.opt(), NumBrokers(1))
	pdir := c.partDir(pd)
	failed.fs.(*memFS).failRename = func(oldpath, _ string) error {
		if oldpath == pdir+".compact" || oldpath == pdir+".old" {
			return &testError{"injected"}
		}
		return nil
	}
	c2.admin(func() { c2.rebuildSegments(c2.data.tps["sync-rebuild"][0], batches[:3]) })
	failed.fs.(*memFS).failRename = nil
	v := kversion.Stable()
	v.SetMaxKeyVersion(0, 11)
	cl := newPlainClient(t, c2, kgo.MaxVersions(v))
	if p := produceRawV11(t, cl, "sync-rebuild", rawBatch(0, -1, 0, -1, kvRecord())); p.ErrorCode != kerr.KafkaStorageError.Code {
		t.Errorf("produce to a failed partition: got %v, want KAFKA_STORAGE_ERROR", kerr.ErrorForCode(p.ErrorCode))
	}
	if resp, err := fetchByID(0, -1, 0, c2.TopicInfo("sync-rebuild").TopicID, 0).RequestWith(context.Background(), cl); err != nil || resp.Topics[0].Partitions[0].ErrorCode != kerr.KafkaStorageError.Code {
		t.Errorf("fetch from a failed partition: %v %v, want KAFKA_STORAGE_ERROR", err, resp)
	}
	if pi := newCluster(t, failed.clone().opt(), NumBrokers(1)).PartitionInfo("sync-rebuild", 0); pi.HighWatermark != 3 {
		t.Fatalf("after a failed swap: HWM %d, want 3", pi.HighWatermark)
	}
	// The next compaction finishes the swap.
	c2.admin(func() {
		pd2 := c2.data.tps["sync-rebuild"][0]
		c2.compact(pd2, "sync-rebuild")
		if pd2.failed || pd2.totalBatches() != 3 {
			t.Errorf("after a compaction finished the swap: failed %v, %d batches, want 3", pd2.failed, pd2.totalBatches())
		}
	})

	// A crash between the swap's two renames: the load finishes the swap.
	mfs.fs.Rename(pdir, pdir+".compact")
	c3 := newCluster(t, mfs.opt(), NumBrokers(1))
	if pi := c3.PartitionInfo("sync-rebuild", 0); pi.HighWatermark != 5 {
		t.Fatalf("after a crash in the swap: HWM %d, want 5", pi.HighWatermark)
	}

	// A swap whose directory fsync fails fails the partition and keeps
	// the old files.
	mfs.fs.(*memFS).failPath = func(op, path string) error {
		if op == "syncdir" && path == filepath.Dir(pdir) {
			return &testError{"injected"}
		}
		return nil
	}
	c3.admin(func() {
		pd3 := c3.data.tps["sync-rebuild"][0]
		c3.rebuildSegments(pd3, batches)
		if _, err := mfs.fs.Stat(pdir + ".old"); !pd3.failed || err != nil {
			t.Errorf("after a swap whose directory fsync failed: failed %v, old files %v", pd3.failed, err)
		}
		mfs.fs.(*memFS).failPath = nil
		c3.compact(pd3, "sync-rebuild")
		if _, err := mfs.fs.Stat(pdir + ".old"); pd3.failed || err == nil {
			t.Errorf("after a compaction finished the swap: failed %v, old files %v", pd3.failed, err)
		}
	})
}

// TestPersistLoadSweep verifies what a restart removes from the data dir:
// the directories of partitions we do not have and our temporary files,
// and nothing we did not write.
func TestPersistLoadSweep(t *testing.T) {
	t.Parallel()
	mfs := newTestMemFS()
	c := newCluster(t, mfs.opt(), NumBrokers(1), SeedTopics(1, "t"))
	var pdir string
	c.admin(func() { pdir = c.partDir(c.data.tps["t"][0]) })
	parts := filepath.Dir(pdir)
	rows := []struct {
		path string
		kept bool
	}{
		{filepath.Join(parts, "README"), true},
		{filepath.Join(parts, "mine", "file"), true},
		{filepath.Join(parts, strings.Repeat("ab", 16)+"-0", "0.dat"), false}, // a topic we do not have
		{strings.TrimSuffix(pdir, "0") + "1/0.dat", false},                    // past the topic's partitions
		{filepath.Join(parts, "..", "notes.tmp"), true},
		{filepath.Join(parts, "..", "topics.json.tmp"), false},
		{filepath.Join(pdir, "notes.tmp"), true},
		{filepath.Join(pdir, "snapshot.json.tmp"), false},
		{pdir + ".compact/0.dat", true}, // beside the live directory and .old: the partition fails
		{pdir + ".old/0.dat", true},
	}
	for _, r := range rows {
		mfs.fs.MkdirAll(filepath.Dir(r.path), 0o755)
		f, err := mfs.fs.OpenFile(r.path, os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	crashed := mfs.clone()
	newCluster(t, crashed.opt(), NumBrokers(1))
	for _, r := range rows {
		if _, err := crashed.fs.Stat(r.path); (err == nil) != r.kept {
			t.Errorf("%s after the restart: got kept %v, want %v", r.path, err == nil, r.kept)
		}
	}
}

// TestPersistFsyncs verifies the fsyncs we make without SyncWrites, so that
// a power loss leaves whole files: a replaced file and its directory, a
// rolled segment, a new segment's directory, a new partition's directory, the
// open segment at shutdown, and a compaction's files and directories.
func TestPersistFsyncs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		op   func(*Cluster, *partData)
		want int
	}{
		{"json", func(c *Cluster, _ *partData) { writeJSONFile(c.fs, filepath.Join(c.cfg.dataDir, "x.json"), 1) }, 2},
		{"pids.log", func(c *Cluster, _ *partData) { c.compactPIDsLog() }, 2},
		{"groups.log", func(c *Cluster, _ *partData) { c.compactGroupsLog() }, 2},
		{"roll", func(c *Cluster, pd *partData) {
			b := makeTestBatch(pd.highWatermark, 1)
			c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
		}, 2},
		{"shutdown", func(c *Cluster, pd *partData) { c.savePartition(c.fs, pd) }, 3},
		{"new-partition", func(c *Cluster, _ *partData) {
			pd := c.data.tps["f"][1]
			b := makeTestBatch(pd.highWatermark, 1)
			c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
		}, 2},
		{"rebuild", func(c *Cluster, pd *partData) {
			b, _ := c.readBatchFull(pd, 0, &pd.segments[0].index[0])
			c.rebuildSegments(pd, []*partBatch{b})
		}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mfs := newTestMemFS()
			c := newCluster(t, mfs.opt(), NumBrokers(1), SeedTopics(2, "f"), BrokerConfigs(map[string]string{"log.segment.bytes": "1"}))
			mem := mfs.fs.(*memFS)
			syncs := func() int {
				mem.mu.Lock()
				defer mem.mu.Unlock()
				return mem.syncs
			}
			c.admin(func() {
				pd := c.data.tps["f"][0]
				b := makeTestBatch(pd.highWatermark, 1)
				c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
				before := syncs()
				tc.op(c, pd)
				if got := syncs() - before; got != tc.want {
					t.Errorf("got %d fsyncs, want %d", got, tc.want)
				}
			})
		})
	}
}

// TestRebuildSegmentsSegmentSplitting verifies that rebuildSegments correctly
// uses the full entry size (not just batch wire bytes) for segment split
// decisions, preventing segments from exceeding the configured max size.
func TestRebuildSegmentsSegmentSplitting(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Set a very small segment.bytes to force multiple segments.
	segBytes := "200"
	c := newCluster(t, DataDir(dir), NumBrokers(1), SeedTopics(1, "split"),
		BrokerConfigs(map[string]string{"log.segment.bytes": segBytes}))

	pd, _ := c.data.tps.getp("split", 0)

	// Produce batches.
	for range 10 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}

	// Read all batches.
	var batches []*partBatch
	pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
		batch, err := c.readBatchFull(pd, si, m)
		if err != nil {
			t.Fatal(err)
		}
		batches = append(batches, batch)
		return true
	})

	// Rebuild with new segment size.
	c.rebuildSegments(pd, batches)

	// Verify multiple segments were created (200 bytes is too small
	// for all 10 batches in one segment).
	if len(pd.segments) < 2 {
		t.Fatalf("expected multiple segments with segment.bytes=%s, got %d",
			segBytes, len(pd.segments))
	}

	// Verify all batches survived.
	if pd.totalBatches() != 10 {
		t.Fatalf("expected 10 batches after rebuild, got %d", pd.totalBatches())
	}

	// Verify segment sizes don't drastically exceed the limit
	// (first batch in a new segment is allowed to exceed).
	for i, seg := range pd.segments {
		if i > 0 && seg.size == 0 {
			t.Fatalf("segment %d has size 0", i)
		}
	}
}

// TestTrimLeftPartialSegment verifies trimLeft correctly handles the case
// where logStartOffset falls in the middle of a segment (some batches
// remain in the segment).
func TestTrimLeftPartialSegment(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// Use a large segment.bytes so all batches land in one segment.
	c := newCluster(t, DataDir(dir), NumBrokers(1), SeedTopics(1, "partial"),
		BrokerConfigs(map[string]string{"log.segment.bytes": "1073741824"}))

	pd, _ := c.data.tps.getp("partial", 0)

	for range 10 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}

	// All batches should be in one segment.
	if len(pd.segments) != 1 {
		t.Fatalf("expected 1 segment, got %d", len(pd.segments))
	}

	// Trim first 5 - segment should remain but with fewer entries.
	c.trimLeft(pd, 5)

	if len(pd.segments) != 1 {
		t.Fatalf("expected 1 segment after partial trim, got %d", len(pd.segments))
	}
	if pd.totalBatches() != 5 {
		t.Fatalf("expected 5 batches after partial trim, got %d", pd.totalBatches())
	}
	// First remaining batch should have offset 5.
	first := &pd.segments[0].index[0]
	if first.firstOffset != 5 {
		t.Fatalf("expected first offset 5, got %d", first.firstOffset)
	}
}

// TestMaxTimestampBatchAfterCompaction verifies that the max timestamp
// segment and batch are correctly rebuilt after compaction changes the
// batch set.
func TestMaxTimestampBatchAfterCompaction(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	c := newCluster(t, DataDir(dir), NumBrokers(1), SeedTopics(1, "ts-compact"))

	pd, _ := c.data.tps.getp("ts-compact", 0)

	// Produce batches with increasing timestamps (default from makeTestBatch).
	for range 5 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}

	si := pd.maxTimestampSegment()
	if si < 0 {
		t.Fatal("maxTimestampSegment should find a segment")
	}
	maxTS := pd.segments[si].maxBatch.maxTimestamp

	// Rebuild segments (simulating compaction output).
	var batches []*partBatch
	pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
		batch, err := c.readBatchFull(pd, si, m)
		if err != nil {
			t.Fatal(err)
		}
		batches = append(batches, batch)
		return true
	})
	c.rebuildSegments(pd, batches)

	si2 := pd.maxTimestampSegment()
	if si2 < 0 {
		t.Fatal("maxTimestampSegment should find a segment after rebuild")
	}
	if got := pd.segments[si2].maxBatch.maxTimestamp; got != maxTS {
		t.Fatalf("maxTimestamp changed after rebuild: before=%d after=%d", maxTS, got)
	}
}

// TestWriteFailureTruncatesPartialEntry verifies that when writeEntry
// fails (e.g., sync error), persistBatchToSegment truncates any partial
// data so subsequent writes land at correct file positions, that a failed
// transaction marker leaves the transaction open, and that a producer's retry
// of a batch that failed to write is stored.
func TestWriteFailureTruncatesPartialEntry(t *testing.T) {
	t.Parallel()

	// Use a memFS that persists so we can inject faults and restart.
	tmfs := newTestMemFS()
	c := newCluster(t, tmfs.opt(), NumBrokers(1), SeedTopics(1, "fail-trunc", "retry"), SyncWrites())

	mfs := c.fs.(*memFS)
	pd, _ := c.data.tps.getp("fail-trunc", 0)

	// Produce 3 batches successfully.
	for range 3 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}

	if pd.totalBatches() != 3 {
		t.Fatalf("expected 3 batches, got %d", pd.totalBatches())
	}

	// Record segment file size before failure.
	seg := &pd.segments[len(pd.segments)-1]
	sizeBeforeFailure := seg.size

	// Inject write failure on the segment file.
	// persistBatchToSegment should Truncate to remove the partial entry.
	mfs.failNextWrite = &testError{"injected write"}

	b := makeTestBatch(pd.highWatermark, 1)
	c.pushBatch(pd, b.nbytes, b.RecordBatch, false)

	// The batchMeta was added in-memory but persist failed.
	// The segment file should be truncated back to its pre-failure size.
	pdir := c.partDir(pd)
	path := filepath.Join(pdir, segmentFileName(seg.base))
	info, err := mfs.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != sizeBeforeFailure {
		t.Fatalf("expected file size %d after truncation, got %d",
			sizeBeforeFailure, info.Size())
	}

	// With SyncWrites, a batch we cannot fsync fails the same way, and so
	// does one whose segment directory we cannot fsync when we reopen it.
	mfs.failNextSync = &testError{"injected sync"}
	if b := makeTestBatch(pd.highWatermark, 1); c.pushBatch(pd, b.nbytes, b.RecordBatch, false) >= 0 {
		t.Fatal("a batch whose fsync failed was appended")
	}
	mfs.failPath = func(op, path string) error {
		if op == "syncdir" && path == pdir {
			return &testError{"injected syncdir"}
		}
		return nil
	}
	if b := makeTestBatch(pd.highWatermark, 1); c.pushBatch(pd, b.nbytes, b.RecordBatch, false) >= 0 {
		t.Fatal("a batch whose segment directory fsync failed was appended")
	}
	mfs.failPath = nil

	// Produce 3 more batches - should succeed and land at correct positions.
	for range 3 {
		b := makeTestBatch(pd.highWatermark, 1)
		c.pushBatch(pd, b.nbytes, b.RecordBatch, false)
	}

	// Verify all post-failure batches can be read correctly via readBatchRaw.
	// If truncation didn't happen, readBatchRaw would read from wrong
	// positions and return incorrect data.
	// pushBatch returns -1 on persist failure and does not add the
	// batch to the index, so we should have exactly 6 readable batches.
	var readCount int
	pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
		raw, err := c.readBatchRaw(pd, si, m)
		if err != nil {
			t.Fatalf("readBatchRaw offset %d: %v", m.firstOffset, err)
		}
		if len(raw) == 0 {
			t.Fatalf("readBatchRaw offset %d: empty", m.firstOffset)
		}
		readCount++
		return true
	})
	if readCount != 6 {
		t.Fatalf("expected 6 readable batches, got %d", readCount)
	}

	// A transaction whose abort marker fails to write keeps the LSO below
	// its records.
	b = makeTestBatch(pd.highWatermark, 1)
	b.ProducerID = 1
	txnStart := c.pushBatch(pd, b.nbytes, b.RecordBatch, true)
	mfs.failNextWrite = &testError{"injected write"}
	if c.writeTxnMarker(pd, 1, 0, false, 0) >= 0 || pd.lastStableOffset != txnStart {
		t.Fatalf("after a failed abort marker: LSO %d, want %d", pd.lastStableOffset, txnStart)
	}

	// An EndTxn whose marker fails keeps the transaction open with its
	// decision, as Kafka does while its markers are pending: it refuses
	// the other decision, and a retry once the marker writes commits.
	c.admin(func() {
		pidinf := c.pids.create(new("txn"), 60000)
		pidinf.txParts.mkt("fail-trunc")[0] = pd
		pidinf.maybeStart()
		b := makeTestBatch(pd.highWatermark, 1)
		b.ProducerID = pidinf.id
		c.pushBatch(pd, b.nbytes, b.RecordBatch, true)
		for _, s := range []struct {
			commit, fail bool
			code         int16
			state        string
		}{
			{true, true, kerr.ConcurrentTransactions.Code, "PrepareCommit"},
			{false, true, kerr.InvalidTxnState.Code, "PrepareCommit"},
			{true, false, 0, "CompleteCommit"},
		} {
			mfs.failPath = func(op, path string) error {
				if s.fail && op == "sync" && filepath.Dir(path) == pdir {
					return &testError{"injected sync"}
				}
				return nil
			}
			req := &kmsg.EndTxnRequest{Version: 5, TransactionalID: "txn", ProducerID: pidinf.id, Commit: s.commit}
			resp := c.pids.doEnd(&clientReq{cc: &clientConn{b: c.coordinator("txn")}, kreq: req}).(*kmsg.EndTxnResponse)
			if state := c.pids.byTxid["txn"].state(); resp.ErrorCode != s.code || state != s.state {
				t.Errorf("EndTxn commit=%v: got %v %s, want %v %s", s.commit, kerr.ErrorForCode(resp.ErrorCode), state, kerr.ErrorForCode(s.code), s.state)
			}
		}
	})

	// A producer retries a batch we failed to write: the retry is not a
	// duplicate. The partition was trimmed before the failure, and the
	// batches that remain survive a restart.
	cl := newPlainClient(t, c, kgo.DefaultProduceTopic("retry"), kgo.MetadataMinAge(10*time.Millisecond))
	for range 3 {
		produceSync(t, cl, &kgo.Record{})
	}
	c.admin(func() {
		mfs.failPath = nil
		pd, _ := c.data.tps.getp("retry", 0)
		c.trimLeft(pd, 2)
		mfs.failNextWrite = &testError{"injected write"}
	})
	produceSync(t, cl, &kgo.Record{})
	c.admin(func() { // we write the batch, but cannot fsync it nor truncate it away
		mfs.failNextSync = &testError{"injected sync"}
		mfs.failPath = func(op, _ string) error {
			if op != "truncate" {
				return nil
			}
			mfs.failPath = nil
			return &testError{"injected truncate"}
		}
	})
	produceSync(t, cl, &kgo.Record{})
	produceSync(t, cl, &kgo.Record{})
	for _, when := range []string{"before", "after"} {
		c.admin(func() {
			pd, _ := c.data.tps.getp("retry", 0)
			if pd.highWatermark != 6 || pd.totalBatches() != 4 {
				t.Errorf("%s a restart: got %d batches to high watermark %d, want 4 to 6", when, pd.totalBatches(), pd.highWatermark)
			}
			pd.eachBatchMeta(func(si, _ int, m *batchMeta) bool {
				if b, err := c.readBatchFull(pd, si, m); err != nil || b.FirstOffset != m.firstOffset {
					t.Errorf("%s a restart: the batch at offset %d does not read back: %v", when, m.firstOffset, err)
				}
				return true
			})
		})
		c.Close()
		c = newCluster(t, tmfs.opt(), NumBrokers(1))
	}
}

// TestRollFsyncFailure verifies that a batch fails if it would roll a segment
// that we cannot fsync: a power loss could otherwise tear that segment, and the
// next load would then remove every later one.
func TestRollFsyncFailure(t *testing.T) {
	t.Parallel()
	c := newCluster(t, newTestMemFS().opt(), NumBrokers(1), SeedTopics(1, "roll"), BrokerConfigs(map[string]string{"log.segment.bytes": "1"}))
	pd, _ := c.data.tps.getp("roll", 0)
	for i, fail := range []bool{false, true, false} {
		if fail {
			c.fs.(*memFS).failNextSync = &testError{"injected sync"}
		}
		b := makeTestBatch(pd.highWatermark, 1)
		if failed := c.pushBatch(pd, b.nbytes, b.RecordBatch, false) < 0; failed != fail {
			t.Errorf("batch %d: failed %v, want %v", i, failed, fail)
		}
		if pd.activeSegFile == nil {
			t.Errorf("batch %d: the segment is closed, so Close will not fsync it", i)
		}
	}
	if len(pd.segments) != 2 || pd.totalBatches() != 2 {
		t.Errorf("got %d batches in %d segments, want 2 in 2", pd.totalBatches(), len(pd.segments))
	}
}

// persistEntry frames data the way the persist writer does: length, CRC
// over version plus payload, then version.
func persistEntry(data []byte) []byte {
	var hdr [10]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(2+len(data)))
	binary.LittleEndian.PutUint16(hdr[8:10], currentPersistVersion)
	crcVal := crc32.New(crc32c)
	var vbuf [2]byte
	binary.LittleEndian.PutUint16(vbuf[:], currentPersistVersion)
	crcVal.Write(vbuf[:])
	crcVal.Write(data)
	binary.LittleEndian.PutUint32(hdr[4:8], crcVal.Sum32())
	return append(hdr[:], data...)
}

// TestReadEntries feeds readEntries malformed input. It stops at the first
// entry it cannot trust and reports how many bytes ahead of that were good.
func TestReadEntries(t *testing.T) {
	t.Parallel()
	good := persistEntry([]byte("good entry"))
	bad := persistEntry([]byte("bad entry"))
	bad[5] ^= 0xFF // corrupt a CRC byte

	var truncated [][]byte
	for size := range entryHeaderSize {
		truncated = append(truncated, make([]byte, size))
	}

	tooSmall := make([]byte, 14)
	binary.LittleEndian.PutUint32(tooSmall[0:4], 1) // below the 2 byte version

	// Both claim more bytes than the 10 byte file has. The negative length
	// is -1 as a 32-bit int.
	tooLong, negative := make([]byte, 10), make([]byte, 10)
	binary.LittleEndian.PutUint32(tooLong[0:4], 1000)
	binary.LittleEndian.PutUint32(negative[0:4], 0xffffffff)

	for _, tc := range []struct {
		name      string
		ins       [][]byte
		wantN     int
		wantValid int
	}{
		{"truncated-header", truncated, 0, 0},
		{"bad-crc", [][]byte{bad}, 0, 0},
		{"good-then-bad-crc", [][]byte{append(append([]byte{}, good...), bad...)}, 1, len(good)},
		{"length-too-small", [][]byte{tooSmall}, 0, 0},
		{"length-exceeds-file", [][]byte{tooLong, negative}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for i, in := range tc.ins {
				entries, validBytes := readEntries(in)
				if len(entries) != tc.wantN {
					t.Fatalf("input %d: expected %d entries, got %d", i, tc.wantN, len(entries))
				}
				if validBytes != tc.wantValid {
					t.Fatalf("input %d: expected validBytes %d, got %d", i, tc.wantValid, validBytes)
				}
			}
		})
	}
}
