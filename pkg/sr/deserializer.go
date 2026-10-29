package sr

import (
	"context"
	"errors"
	"fmt"
)

// Deserializer strips the Confluent schema registry wire header and drives a
// [Decoder] for everything format-specific. It handles both framings: the
// schema reference inline in front of the payload ([Deserializer.Decode]), and
// the reference carried in a Kafka record header ([Deserializer.DecodeHeader]).
// It is safe for concurrent use.
//
// Resolving a schema id to schema text is the Deserializer's job, but it is
// done lazily: the registry is consulted only if the Decoder calls the
// [SchemaLoader] it is handed. A format that can unmarshal into a
// caller-supplied value without the schema - as protobuf can - therefore
// makes no registry request at all on that path.
type Deserializer struct {
	dec    Decoder
	header ConfluentHeader
	loader *schemaLoader

	// indexed is true when dec's format writes a Confluent message index
	// after the schema id (protobuf). It is false for formats that do not
	// (Avro, JSON Schema), whose payload must not be run through index
	// decoding or its leading bytes would be misread as an index.
	indexed bool
}

// NewDeserializer returns a Deserializer that fetches schemas with cl and
// decodes with dec.
func NewDeserializer(cl *Client, dec Decoder) (*Deserializer, error) {
	if cl == nil {
		return nil, errors.New("schema registry client is required")
	}
	if dec == nil {
		return nil, errors.New("decoder is required")
	}
	d := &Deserializer{
		dec:    dec,
		loader: newSchemaLoader(cl),
	}
	if ix, ok := dec.(Indexed); ok {
		d.indexed = ix.UsesMessageIndex()
	}
	return d, nil
}

// Decode unmarshals b - a Confluent-framed value, the schema reference (id or
// GUID, then index) in front of the payload - into v.
func (d *Deserializer) Decode(ctx context.Context, b []byte, v any) error {
	w, err := d.wirePayload(b)
	if err != nil {
		return err
	}
	return d.dec.Unmarshal(ctx, w, d.loader, v)
}

// DecodeNew unmarshals b into a newly allocated value whose type the Decoder
// chooses from the schema the value was written with.
func (d *Deserializer) DecodeNew(ctx context.Context, b []byte) (any, error) {
	w, err := d.wirePayload(b)
	if err != nil {
		return nil, err
	}
	return d.dec.UnmarshalNew(ctx, w, d.loader)
}

// DecodeHeader unmarshals a value whose schema reference travels in a Kafka
// record header rather than in front of the payload. ref is the value of the
// __key_schema_id or __value_schema_id record header (as produced by
// [ConfluentHeader.AppendEncodeGUID] or [Serializer.EncodeHeader]); payload is
// the bare encoded message.
func (d *Deserializer) DecodeHeader(ctx context.Context, ref, payload []byte, v any) error {
	w, err := d.headerPayload(ref, payload)
	if err != nil {
		return err
	}
	return d.dec.Unmarshal(ctx, w, d.loader, v)
}

// DecodeHeaderNew is [Deserializer.DecodeHeader] with the allocation behavior
// of [Deserializer.DecodeNew].
func (d *Deserializer) DecodeHeaderNew(ctx context.Context, ref, payload []byte) (any, error) {
	w, err := d.headerPayload(ref, payload)
	if err != nil {
		return nil, err
	}
	return d.dec.UnmarshalNew(ctx, w, d.loader)
}

// decodeRef reads the Confluent schema reference - a schema id or GUID, then
// the message index for formats that carry one - from the front of b, and
// returns it with the unread remainder.
func (d *Deserializer) decodeRef(b []byte) (id int, guid string, index []int, rest []byte, err error) {
	id, guid, rest, err = d.header.DecodeIDOrGUID(b)
	if err != nil {
		return 0, "", nil, nil, err
	}
	if d.indexed {
		index, rest, err = d.header.DecodeIndex(rest, 0)
		if err != nil {
			return 0, "", nil, nil, err
		}
	}
	return id, guid, index, rest, nil
}

// wirePayload decodes an inline-framed value: reference then payload.
func (d *Deserializer) wirePayload(b []byte) (WirePayload, error) {
	id, guid, index, rest, err := d.decodeRef(b)
	if err != nil {
		return WirePayload{}, err
	}
	return WirePayload{ID: id, GUID: guid, Index: index, Payload: rest}, nil
}

// headerPayload decodes a header-framed value: the reference (and index) is the
// record-header bytes ref, the message is the separate payload.
func (d *Deserializer) headerPayload(ref, payload []byte) (WirePayload, error) {
	id, guid, index, rest, err := d.decodeRef(ref)
	if err != nil {
		return WirePayload{}, err
	}
	if len(rest) != 0 {
		return WirePayload{}, fmt.Errorf("schema id record header has %d unexpected trailing bytes", len(rest))
	}
	return WirePayload{ID: id, GUID: guid, Index: index, Payload: payload}, nil
}
