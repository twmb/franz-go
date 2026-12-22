package kotel

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.18.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/twmb/franz-go/pkg/kgo"
)

type testSampler struct {
	decision        sdktrace.SamplingDecision
	startsWithAttrs int
}

func (*testSampler) Description() string { return "testSampler" }

func (s *testSampler) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if len(p.Attributes) > 0 {
		s.startsWithAttrs++
	}
	return sdktrace.SamplingResult{Decision: s.decision}
}

func TestAttributesAfterSampling(t *testing.T) {
	for _, tc := range []struct {
		name                string
		decision            sdktrace.SamplingDecision
		deferred            bool
		wantStartsWithAttrs int
		wantRecorded        int
	}{
		{"default", sdktrace.RecordAndSample, false, 3, 3},
		{"dropped", sdktrace.Drop, true, 0, 0},
		{"record only", sdktrace.RecordOnly, true, 0, 3},
		{"sampled", sdktrace.RecordAndSample, true, 0, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sampler := &testSampler{decision: tc.decision}
			recorder := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sampler), sdktrace.WithSpanProcessor(recorder))
			defer tp.Shutdown(t.Context())

			formatCalls := 0
			format := func(*kgo.Record) (string, error) {
				formatCalls++
				return "formatted", nil
			}
			opts := []TracerOpt{TracerProvider(tp), TracerPropagator(propagation.TraceContext{}), KeyFormatter(format)}
			if tc.deferred {
				opts = append(opts, AttributesAfterSampling())
			}
			tr := NewTracer(opts...)
			r := &kgo.Record{Topic: "orders", Key: []byte("key"), Context: t.Context()}
			tr.OnProduceRecordBuffered(r)
			id := trace.SpanContextFromContext(r.Context).TraceID()
			tr.OnProduceRecordUnbuffered(r, errors.New("produce failed"))
			r.Context = nil // Recover the trace from the record headers.
			tr.OnFetchRecordBuffered(r)
			tr.OnFetchRecordUnbuffered(r, true)
			_, span := tr.WithProcessSpan(r)
			span.End()

			assert.True(t, id.IsValid())
			assert.Equal(t, id, span.SpanContext().TraceID())
			assert.Equal(t, tc.wantStartsWithAttrs, sampler.startsWithAttrs)
			assert.Equal(t, tc.wantRecorded, formatCalls)
			spans := recorder.Ended()
			assert.Len(t, spans, tc.wantRecorded)
			want := [][]attribute.KeyValue{
				append(tr.publishAttrs(r), semconv.MessagingKafkaDestinationPartition(0), semconv.MessagingKafkaMessageOffsetKey.Int64(0)),
				tr.consumerAttrs(r, semconv.MessagingOperationReceive),
				tr.consumerAttrs(r, semconv.MessagingOperationProcess),
			}
			for i, s := range spans {
				assert.Equal(t, want[i], s.Attributes())
			}
			if len(spans) > 0 {
				assert.Equal(t, codes.Error, spans[0].Status().Code)
				assert.Len(t, spans[0].Events(), 1)
			}
		})
	}
}

type nonRecordingSpan struct {
	noop.Span
	ended, attrsSet bool
}

func (s *nonRecordingSpan) End(...trace.SpanEndOption)          { s.ended = true }
func (s *nonRecordingSpan) SetAttributes(...attribute.KeyValue) { s.attrsSet = true }

func TestProduceCompletionWithoutRecording(t *testing.T) {
	span := new(nonRecordingSpan)
	r := &kgo.Record{Context: trace.ContextWithSpan(t.Context(), span)}
	NewTracer().OnProduceRecordUnbuffered(r, nil)
	assert.True(t, span.ended)
	assert.False(t, span.attrsSet)
}

func BenchmarkTracerAttributesAfterSampling(b *testing.B) {
	run := func(name string, sampler sdktrace.Sampler, extra ...TracerOpt) {
		b.Run(name, func(b *testing.B) {
			tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sampler))
			defer tp.Shutdown(b.Context())
			opts := append(extra, TracerProvider(tp), TracerPropagator(propagation.TraceContext{}),
				ClientID("client"), ConsumerGroup("group"))
			tr := NewTracer(opts...)
			r := &kgo.Record{Topic: "orders", Key: []byte("customer-1234567890"), Value: []byte("value")}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				r.Context, r.Headers = ctx, nil
				tr.OnProduceRecordBuffered(r)
				tr.OnProduceRecordUnbuffered(r, nil)
				r.Context = nil
				tr.OnFetchRecordBuffered(r)
				tr.OnFetchRecordUnbuffered(r, true)
				_, span := tr.WithProcessSpan(r)
				span.End()
			}
		})
	}
	run("dropped/default", sdktrace.NeverSample())
	run("dropped/deferred", sdktrace.NeverSample(), AttributesAfterSampling())
	run("recording/default", sdktrace.AlwaysSample())
	run("recording/deferred", sdktrace.AlwaysSample(), AttributesAfterSampling())
}
