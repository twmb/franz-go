package sr

import (
	"context"
	"time"
)

// This file exposes a few unexported pieces of the registry-driven serde to
// the external sr_test package, which cannot import srfake under its own
// package name (srfake imports sr, so an internal sr test would be a cycle)
// and therefore lives in package sr_test with a dot import of sr.

// ResolveReferences exposes resolveReferences for tests.
func ResolveReferences(schema Schema, fetch func(subject string, version int) (Schema, error), deps map[string]string) error {
	return resolveReferences(schema, fetch, deps)
}

// NewSchemaLoader exposes newSchemaLoader for tests.
func NewSchemaLoader(cl *Client) *schemaLoader {
	return newSchemaLoader(cl)
}

// WirePayloadForTest exposes the unexported wirePayload method for tests.
func (d *Deserializer) WirePayloadForTest(b []byte) (WirePayload, error) {
	return d.wirePayload(b)
}

// WithSchemaForTest exposes the unexported schemaLoader.withSchema for tests.
func (l *schemaLoader) WithSchemaForTest(ctx context.Context, id int, s Schema) (ResolvedSchema, error) {
	return l.withSchema(ctx, id, s)
}

// SetNowForTest overrides a Resolver's clock so TTL behavior is testable.
func (r *Resolver) SetNowForTest(fn func() time.Time) { r.now = fn }
