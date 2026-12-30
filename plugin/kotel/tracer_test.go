package kotel

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.18.0"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestNewTracer(t *testing.T) {
	prop := propagation.NewCompositeTextMapPropagator()

	tracer := otel.GetTracerProvider().Tracer(
		instrumentationName,
		trace.WithInstrumentationVersion(semVersion()),
		trace.WithSchemaURL(semconv.SchemaURL),
	)

	testCases := []struct {
		name string
		opts []TracerOpt
		want *Tracer
	}{
		{
			name: "Empty (Use globals)",
			opts: []TracerOpt{},
			want: &Tracer{
				tracerProvider: otel.GetTracerProvider(),
				tracer:         tracer,
				propagators:    otel.GetTextMapPropagator(),
			},
		},
		{
			name: "With TracerPropagator",
			opts: []TracerOpt{TracerPropagator(prop)},
			want: &Tracer{
				tracerProvider: otel.GetTracerProvider(),
				tracer:         tracer,
				propagators:    prop,
			},
		},
		{
			name: "Nil TracerPropagator",
			opts: []TracerOpt{TracerPropagator(nil)},
			want: &Tracer{
				tracerProvider: otel.GetTracerProvider(),
				tracer:         tracer,
				propagators:    otel.GetTextMapPropagator(),
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := NewTracer(tc.opts...)
			assert.Equal(t, tc.want, result)
		})
	}
}

func TestTracerKeyAttr(t *testing.T) {
	errKey := errors.New("format key")
	tests := []struct {
		name      string
		key       []byte
		formatter func(*kgo.Record) (string, error)
		want      attribute.KeyValue
		wantOK    bool
	}{
		{name: "nil"},
		{
			name:   "valid",
			key:    []byte("key"),
			want:   semconv.MessagingKafkaMessageKeyKey.String("key"),
			wantOK: true,
		},
		{name: "invalid UTF-8", key: []byte{0xff}},
		{
			name: "formatted",
			key:  []byte{0xff},
			formatter: func(*kgo.Record) (string, error) {
				return "formatted", nil
			},
			want:   semconv.MessagingKafkaMessageKeyKey.String("formatted"),
			wantOK: true,
		},
		{
			name: "formatter error",
			key:  []byte("key"),
			formatter: func(*kgo.Record) (string, error) {
				return "", errKey
			},
		},
		{
			name: "formatter invalid UTF-8",
			key:  []byte("key"),
			formatter: func(*kgo.Record) (string, error) {
				return "\xff", nil
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tracer := &Tracer{keyFormatter: test.formatter}
			got, ok := tracer.keyAttr(&kgo.Record{Key: test.key})
			assert.Equal(t, test.wantOK, ok)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestTracerAttributeBuilders(t *testing.T) {
	tracer := &Tracer{clientID: "client", consumerGroup: "group"}
	record := &kgo.Record{
		Topic:     "orders",
		Partition: 3,
		Offset:    42,
		Key:       []byte("key"),
	}

	t.Run("publish", func(t *testing.T) {
		got := tracer.publishAttrs(record)
		want := []attribute.KeyValue{
			semconv.MessagingSystemKey.String("kafka"),
			semconv.MessagingDestinationKindTopic,
			semconv.MessagingDestinationName("orders"),
			semconv.MessagingOperationPublish,
			semconv.MessagingKafkaMessageKeyKey.String("key"),
			semconv.MessagingKafkaClientIDKey.String("client"),
			semconv.MessagingKafkaMessageTombstoneKey.Bool(true),
		}
		assert.Equal(t, want, got)
		assert.Equal(t, len(got), cap(got))
	})

	t.Run("consumer", func(t *testing.T) {
		got := tracer.consumerAttrs(record, semconv.MessagingOperationReceive)
		want := []attribute.KeyValue{
			semconv.MessagingSystemKey.String("kafka"),
			semconv.MessagingSourceKindTopic,
			semconv.MessagingSourceName("orders"),
			semconv.MessagingOperationReceive,
			semconv.MessagingKafkaSourcePartition(3),
			semconv.MessagingKafkaMessageOffsetKey.Int64(42),
			semconv.MessagingKafkaMessageKeyKey.String("key"),
			semconv.MessagingKafkaClientIDKey.String("client"),
			semconv.MessagingKafkaConsumerGroupKey.String("group"),
			semconv.MessagingKafkaMessageTombstoneKey.Bool(true),
		}
		assert.Equal(t, want, got)
		assert.Equal(t, len(got), cap(got))
	})

	t.Run("preserves formatter evaluation order", func(t *testing.T) {
		calls := 0
		tracer := &Tracer{keyFormatter: func(r *kgo.Record) (string, error) {
			calls++
			r.Topic = "changed"
			return "", errors.New("format key")
		}}
		got := tracer.publishAttrs(&kgo.Record{Topic: "orders", Key: []byte("key"), Value: []byte("value")})
		want := []attribute.KeyValue{
			semconv.MessagingSystemKey.String("kafka"),
			semconv.MessagingDestinationKindTopic,
			semconv.MessagingDestinationName("orders"),
			semconv.MessagingOperationPublish,
		}
		assert.Equal(t, want, got)
		assert.Equal(t, 1, calls)
		assert.Equal(t, len(got), cap(got))
	})
}

func BenchmarkTracerRecordLifecycle(b *testing.B) {
	tracer := NewTracer(
		TracerProvider(tracenoop.NewTracerProvider()),
		TracerPropagator(propagation.TraceContext{}),
		ClientID("benchmark-client"),
		ConsumerGroup("benchmark-group"),
	)
	key := []byte("customer-1234567890")

	b.Run("produce", func(b *testing.B) {
		record := &kgo.Record{Topic: "orders", Key: key, Value: []byte("value")}
		b.ReportAllocs()
		for b.Loop() {
			record.Context = context.Background()
			tracer.OnProduceRecordBuffered(record)
			tracer.OnProduceRecordUnbuffered(record, nil)
		}
	})

	b.Run("fetch", func(b *testing.B) {
		record := &kgo.Record{
			Topic:     "orders",
			Partition: 3,
			Offset:    42,
			Key:       key,
			Value:     []byte("value"),
			Headers: []kgo.RecordHeader{{
				Key:   "traceparent",
				Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
			}},
		}
		b.ReportAllocs()
		for b.Loop() {
			record.Context = context.Background()
			tracer.OnFetchRecordBuffered(record)
			tracer.OnFetchRecordUnbuffered(record, true)
		}
	})

	b.Run("process", func(b *testing.B) {
		record := &kgo.Record{Topic: "orders", Partition: 3, Offset: 42, Key: key, Value: []byte("value")}
		b.ReportAllocs()
		for b.Loop() {
			record.Context = context.Background()
			_, span := tracer.WithProcessSpan(record)
			span.End()
		}
	})
}

func TestTracerUnknownOffset(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tracer := NewTracer(TracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))))
	for _, offset := range []int64{0, -1} { // kgo sets -1 if producing fails
		r := &kgo.Record{Topic: "orders", Context: context.Background()}
		tracer.OnProduceRecordBuffered(r)
		r.Partition, r.Offset = 3, offset
		tracer.OnProduceRecordUnbuffered(r, nil)
	}

	spans := sr.Ended()
	require.Len(t, spans, 2)
	partition, offset := semconv.MessagingKafkaDestinationPartition(3), semconv.MessagingKafkaMessageOffsetKey
	assert.Subset(t, spans[0].Attributes(), []attribute.KeyValue{partition, offset.Int64(0)})
	assert.Contains(t, spans[1].Attributes(), partition)
	assert.NotContains(t, spans[1].Attributes(), offset.Int64(-1))
}

func TestTracerSharedHeaders(t *testing.T) {
	const parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	spare := make([]kgo.RecordHeader, 0, 8)
	for _, tc := range []struct {
		name    string
		headers []kgo.RecordHeader
	}{
		{"spare capacity", append(spare, kgo.RecordHeader{Key: "k", Value: []byte("v")})},
		{"forwarded traceparent", []kgo.RecordHeader{{Key: "traceparent", Value: []byte(parent)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tp := sdktrace.NewTracerProvider()
			defer tp.Shutdown(t.Context())
			tr := NewTracer(TracerProvider(tp), TracerPropagator(propagation.TraceContext{}))

			want := string(tc.headers[0].Value)
			r1 := &kgo.Record{Topic: "a", Headers: tc.headers, Context: t.Context()}
			r2 := &kgo.Record{Topic: "b", Headers: tc.headers, Context: t.Context()}
			tr.OnProduceRecordBuffered(r1)
			tr.OnProduceRecordBuffered(r2)

			for _, r := range []*kgo.Record{r1, r2} {
				got := trace.SpanContextFromContext(propagation.TraceContext{}.Extract(t.Context(), NewRecordCarrier(r)))
				assert.Equal(t, trace.SpanContextFromContext(r.Context).SpanID(), got.SpanID(), r.Topic)
			}
			assert.Equal(t, want, string(tc.headers[0].Value), "the caller's headers changed")
		})
	}
}
