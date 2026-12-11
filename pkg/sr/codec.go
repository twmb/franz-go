package sr

import (
	"context"
)

// The registry-driven serde encodes and decodes values through a schema
// registry. [NewSerializer] and [NewDeserializer] own every registry
// interaction - subject naming, schema id resolution, references, caching, and
// the Confluent wire framing - and drive a format-specific [Encoder] and
// [Decoder] that deal only in schema text and payload bytes. See
// github.com/twmb/franz-go/plugin/srproto for a protobuf implementation.
//
// This differs from [Serde], an in-memory id-to-codec map that never contacts
// a registry: use Serde when you already know your ids, the Serializer and
// Deserializer to resolve them. Both share the [ConfluentHeader] wire framing.

// ResolvedSchema is a registry schema together with every schema it
// references, transitively.
type ResolvedSchema struct {
	ID     int
	Schema Schema
	// Deps maps each import name a schema uses (for protobuf, the imported
	// file path) to the referenced schema text. It is cached and shared, so
	// it must not be modified.
	Deps map[string]string
}

// SchemaLoader resolves a schema id or GUID to its schema text and every
// schema it references. A [Deserializer] passes one to each [Decoder] call;
// results are cached per id and concurrent misses are collapsed. The registry
// is contacted only when a method is called, so a Decoder that can unmarshal
// without the schema should not call it.
type SchemaLoader interface {
	Load(ctx context.Context, id int) (ResolvedSchema, error)
	// LoadByGUID is Load for a schema GUID, used when the wire reference was a
	// GUID rather than a numeric id.
	LoadByGUID(ctx context.Context, guid string) (ResolvedSchema, error)
}

// WirePayload is the decoded Confluent schema reference and the payload that
// followed it. Only the reference is decoded; Payload is raw bytes for the
// format's own unmarshaller.
type WirePayload struct {
	// ID is the schema id from the reference, or 0 when it was a GUID.
	ID int

	// GUID is the schema GUID from the reference, or empty when it was a
	// numeric id. Confluent writes the GUID form into the __key_schema_id /
	// __value_schema_id record header rather than the payload prefix.
	GUID string

	// Index is the protobuf message-index path from the reference, nil for
	// formats that do not write one.
	Index []int

	// Payload is the value with the schema reference stripped.
	Payload []byte
}

// Encoder is the format-specific half of a schema registry serializer. A
// Serializer calls RecordName on every encode, Index and SchemaFor only when
// resolving a schema id it has not cached, and AppendMarshal once the id is
// known.
type Encoder interface {
	// RecordName returns the registry record name for v (protobuf fully
	// qualified message name, Avro full name, ...). It names the subject under
	// the RecordName and TopicRecordName strategies and keys the id cache.
	RecordName(v any) (string, error)

	// Index returns the Confluent message-index path for v, or nil for formats
	// that do not use one.
	Index(v any) ([]int, error)

	// SchemaFor returns the registry schema text for v, with its References
	// filled in. A format that derives the schema from the value (as protobuf
	// does from its descriptor) builds it here; a schema-first format (Avro,
	// JSON Schema) may ignore v and return a preset schema it already holds. It
	// is called only when registering or looking up by content, never on the
	// UseSchemaID, UseVersion, or UseLatestVersion paths, so expensive
	// derivation can live here.
	SchemaFor(ctx context.Context, v any) (Schema, error)

	// AppendMarshal appends v's encoded payload to dst, which already holds the
	// wire header, and returns the extended slice.
	AppendMarshal(dst []byte, v any) ([]byte, error)
}

// Verifier is an optional interface an [Encoder] may implement. A Serializer
// calls it on the UseSchemaID and UseLatestVersion paths, where the id came
// from the registry and SchemaFor was never called, so nothing has confirmed
// the schema describes v. This matters for formats that encode a pointer into
// the schema (such as protobuf message indexes), where a mismatch silently
// mislabels the record. Results are cached per id and record name.
type Verifier interface {
	Verify(ctx context.Context, rs ResolvedSchema, v any) error
}

// Decoder is the format-specific half of a schema registry deserializer. Both
// methods receive a [SchemaLoader] rather than a resolved schema, since
// resolving one costs a registry request most decodes do not need; a Decoder
// that can unmarshal from w alone should ignore it.
type Decoder interface {
	// Unmarshal decodes w into the caller-supplied v.
	Unmarshal(ctx context.Context, w WirePayload, s SchemaLoader, v any) error

	// UnmarshalNew decodes w into a newly allocated value whose type is chosen
	// from the schema the value was written with.
	UnmarshalNew(ctx context.Context, w WirePayload, s SchemaLoader) (any, error)
}

// Indexed is an optional interface a [Decoder] implements when its wire format
// carries a message-index path after the schema id, as protobuf does. The
// [Deserializer] decodes an index only for a Decoder that implements Indexed
// and returns true; otherwise the bytes after the id are passed through
// untouched, so an index decode cannot misread an Avro or JSON payload. This
// mirrors the encode side, where [Encoder.Index] returns nil for no index.
type Indexed interface {
	// UsesMessageIndex reports whether this format writes a Confluent message
	// index after the schema id.
	UsesMessageIndex() bool
}
