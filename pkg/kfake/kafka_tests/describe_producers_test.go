// Derived via LLM from Apache Kafka's DescribeProducersWithBrokerIdTest.java (Apache 2.0).
// https://github.com/apache/kafka/blob/trunk/clients/clients-integration-tests/src/test/java/org/apache/kafka/clients/admin/DescribeProducersWithBrokerIdTest.java

package kafka_tests

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

// TestDescribeProducersDefaultRoutesToLeader verifies that DescribeProducers
// routes to the partition leader and reports active producers.
func TestDescribeProducersDefaultRoutesToLeader(t *testing.T) {
	t.Parallel()
	topic := "describe-producers-leader"
	c := newCluster(t, kfake.NumBrokers(1), kfake.SeedTopics(1, topic))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Create a transactional producer with an active (uncommitted) transaction.
	txnID := "describe-producers-txn"
	producer := newClient848(t, c,
		kgo.DefaultProduceTopic(topic),
		kgo.TransactionalID(txnID),
	)
	if err := producer.BeginTransaction(); err != nil {
		t.Fatalf("begin txn: %v", err)
	}
	if err := producer.ProduceSync(ctx, kgo.StringRecord("v1")).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}

	// Describe producers on the partition.
	adm := newAdminClient(t, c)
	ts := make(kadm.TopicsSet)
	ts.Add(topic, 0)
	described, err := adm.DescribeProducers(ctx, ts)
	if err != nil {
		t.Fatalf("DescribeProducers failed: %v", err)
	}

	topicProducers, ok := described[topic]
	if !ok {
		t.Fatal("topic not found in DescribeProducers response")
	}
	partProducers, ok := topicProducers.Partitions[0]
	if !ok {
		t.Fatal("partition 0 not found in DescribeProducers response")
	}
	if partProducers.Err != nil {
		t.Fatalf("DescribeProducers partition error: %v", partProducers.Err)
	}
	if len(partProducers.ActiveProducers) == 0 {
		t.Error("expected at least one active producer, got none")
	}

	// Clean up: commit the transaction.
	if err := producer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

// TestDescribeProducersAfterCommit verifies that after committing a
// transaction, the producer is still listed, with no open transaction.
func TestDescribeProducersAfterCommit(t *testing.T) {
	t.Parallel()
	topic := "describe-producers-committed"
	c := newCluster(t, kfake.NumBrokers(1), kfake.SeedTopics(1, topic))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	txnID := "describe-producers-committed-txn"
	producer := newClient848(t, c,
		kgo.DefaultProduceTopic(topic),
		kgo.TransactionalID(txnID),
	)

	// Produce and commit.
	if err := producer.BeginTransaction(); err != nil {
		t.Fatalf("begin txn: %v", err)
	}
	if err := producer.ProduceSync(ctx, kgo.StringRecord("v1")).FirstErr(); err != nil {
		t.Fatalf("produce: %v", err)
	}
	if err := producer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// After commit, the producer is listed until it expires, as Kafka
	// lists every producer that wrote to the partition.
	adm := newAdminClient(t, c)
	ts := make(kadm.TopicsSet)
	ts.Add(topic, 0)
	described, err := adm.DescribeProducers(ctx, ts)
	if err != nil {
		t.Fatalf("DescribeProducers failed: %v", err)
	}

	topicProducers, ok := described[topic]
	if !ok {
		t.Fatal("topic not found in response")
	}
	partProducers, ok := topicProducers.Partitions[0]
	if !ok {
		t.Fatal("partition 0 not found in response")
	}
	if partProducers.Err != nil {
		t.Fatalf("partition error: %v", partProducers.Err)
	}
	if len(partProducers.ActiveProducers) != 1 {
		t.Fatalf("expected one producer after commit, got %d", len(partProducers.ActiveProducers))
	}
	for _, p := range partProducers.ActiveProducers {
		if p.CurrentTxnStartOffset != -1 {
			t.Errorf("expected no open transaction after commit, got start offset %d", p.CurrentTxnStartOffset)
		}
	}
}

// TestDescribeProducersUnknownTopic verifies that a requested topic that does
// not exist is reported with an error rather than silently dropped.
func TestDescribeProducersUnknownTopic(t *testing.T) {
	t.Parallel()
	c := newCluster(t, kfake.NumBrokers(1), kfake.SeedTopics(1, "describe-producers-exists"))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	adm := newAdminClient(t, c)
	missing := "describe-producers-missing"
	described, err := adm.DescribeProducers(ctx, kadm.TopicsSet{missing: nil})
	if err != nil {
		t.Fatalf("DescribeProducers failed: %v", err)
	}
	p, ok := described[missing].Partitions[-1]
	if !ok {
		t.Fatalf("missing topic not in response: %v", described)
	}
	if !errors.Is(p.Err, kerr.UnknownTopicOrPartition) {
		t.Errorf("got err %v, want %v", p.Err, kerr.UnknownTopicOrPartition)
	}
}
