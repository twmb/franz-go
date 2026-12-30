package kotel

import (
	"slices"

	"github.com/twmb/franz-go/pkg/kgo"
)

// RecordCarrier injects and extracts traces from a kgo.Record.
//
// This type exists to satisfy the otel/propagation.TextMapCarrier interface.
type RecordCarrier struct {
	record *kgo.Record
}

// NewRecordCarrier creates a new RecordCarrier.
func NewRecordCarrier(record *kgo.Record) RecordCarrier {
	return RecordCarrier{record: record}
}

// Get retrieves a single value for a given key if it exists.
func (c RecordCarrier) Get(key string) string {
	for _, h := range c.record.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// Set copies the Headers slice and sets the header in the copy, because
// records can share one slice.
func (c RecordCarrier) Set(key, val string) {
	c.record.Headers = copyHeaders(c.record.Headers)
	ownedCarrier{c}.Set(key, val)
}

// Returns a copy of hs with room to add a header.
func copyHeaders(hs []kgo.RecordHeader) []kgo.RecordHeader {
	return slices.Grow(slices.Clip(hs), 1)
}

// A RecordCarrier for a record that shares its Headers slice with no other
// record, so Set writes into the slice.
type ownedCarrier struct{ RecordCarrier }

func (c ownedCarrier) Set(key, val string) {
	// Check if key already exists.
	for i, h := range c.record.Headers {
		if h.Key == key {
			// Key exist, update the value.
			c.record.Headers[i].Value = []byte(val)
			return
		}
	}
	// Key does not exist, append new header.
	c.record.Headers = append(c.record.Headers, kgo.RecordHeader{
		Key:   key,
		Value: []byte(val),
	})
}

// Keys returns a slice of all key identifiers in the carrier.
func (c RecordCarrier) Keys() []string {
	out := make([]string, len(c.record.Headers))
	for i, h := range c.record.Headers {
		out[i] = h.Key
	}
	return out
}
