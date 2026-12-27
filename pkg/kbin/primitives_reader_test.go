package kbin

import (
	"bytes"
	"reflect"
	"testing"
)

// TestReaderBytesNullAndEmpty pins the byte-array readers' handling of the null
// (-1) length and the empty (0) length, including the intentional, non-spec
// EventHubs workaround where the non-nullable Bytes/CompactBytes readers return
// an empty (never nil) slice for a -1 length instead of erroring. See the
// comment on Reader.Bytes.
func TestReaderBytesNullAndEmpty(t *testing.T) {
	for _, tc := range []struct {
		name    string
		src     []byte
		read    func(*Reader) []byte
		want    []byte
		wantNil bool
	}{
		{
			name: "Bytes null (-1) is empty and never nil",
			src:  AppendInt32(nil, -1),
			read: (*Reader).Bytes,
			want: []byte{},
		},
		{
			name: "Bytes normal",
			src:  append(AppendInt32(nil, 3), "abc"...),
			read: (*Reader).Bytes,
			want: []byte("abc"),
		},
		{
			name:    "NullableBytes null (-1) is nil",
			src:     AppendInt32(nil, -1),
			read:    (*Reader).NullableBytes,
			wantNil: true,
		},
		{
			name: "NullableBytes normal",
			src:  append(AppendInt32(nil, 2), "hi"...),
			read: (*Reader).NullableBytes,
			want: []byte("hi"),
		},
		{
			name: "CompactBytes null (uvarint 0 => -1) is empty and never nil",
			src:  AppendUvarint(nil, 0),
			read: (*Reader).CompactBytes,
			want: []byte{},
		},
		{
			name: "CompactBytes empty (uvarint 1 => len 0) is empty and never nil",
			src:  AppendUvarint(nil, 1),
			read: (*Reader).CompactBytes,
			want: []byte{},
		},
		{
			name:    "CompactNullableBytes null (uvarint 0 => -1) is nil",
			src:     AppendUvarint(nil, 0),
			read:    (*Reader).CompactNullableBytes,
			wantNil: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &Reader{Src: tc.src}
			got := tc.read(r)
			if err := r.Complete(); err != nil {
				t.Fatalf("Complete() = %v, want nil", err)
			}
			if tc.wantNil {
				if got != nil {
					t.Fatalf("got %v, want nil", got)
				}
				return
			}
			if got == nil {
				t.Fatalf("got nil, want %q", tc.want)
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// A read that fails returns the zero value, as does every later read. We find
// the read functions by reflection, so that a new one is tested as well.
func TestReaderFailedRead(t *testing.T) {
	typ := reflect.TypeFor[*Reader]()
	for i := range typ.NumMethod() {
		m := typ.Method(i)
		args := make([]reflect.Value, 1, 2)
		switch m.Name {
		case "Ok", "Complete":
			continue
		case "Span":
			args = append(args, reflect.ValueOf(5))
		}
		for _, src := range [][]byte{
			nil,
			{0x80},       // a varint that does not end
			{0, 5},       // a string length with no string
			{0, 0, 0, 5}, // a bytes or array length with nothing after
			{6},          // the same, compact
			{10},         // the same, varint
		} {
			r := &Reader{Src: src}
			args[0] = reflect.ValueOf(r)
			var got reflect.Value
			for r.Ok() { // each read that succeeds uses at least a byte
				got = m.Func.Call(args)[0]
			}
			if !got.IsZero() {
				t.Errorf("%s of %v: the failed read returned %#v, want the zero value", m.Name, src, got)
			}
			if got := m.Func.Call(args)[0]; !got.IsZero() {
				t.Errorf("%s of %v: a read after the failed read returned %#v, want the zero value", m.Name, src, got)
			}
			if err := r.Complete(); err != ErrNotEnoughData {
				t.Errorf("%s of %v: got err %v, want %v", m.Name, src, err, ErrNotEnoughData)
			}
		}
	}
}
