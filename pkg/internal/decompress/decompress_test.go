package decompress

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/bits"
	"reflect"
	"runtime"
	"slices"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
)

func TestGzipReserveAndBound(t *testing.T) {
	t.Parallel()
	// The length that ends a gzip stream only sizes a reservation. A
	// false length must not reserve more than 1032 times the compressed
	// size, and the stream must still fail to decompress.
	small := bytes.Repeat([]byte("abc123 "), 512)
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	w.Write(small)
	w.Close()
	gz := buf.Bytes()
	if got, exp := gzipReserve(gz, math.MaxInt32), len(small)+bytes.MinRead; got != exp {
		t.Errorf("gzip reserve: got %d != exp %d", got, exp)
	}
	if got := gzipReserve(gz, 100); got != 100 {
		t.Errorf("gzip reserve past the bound: got %d != exp 100", got)
	}
	for _, claim := range []uint32{0, uint32(len(small)) - 1, uint32(len(small)) + 1, 1 << 31, math.MaxUint32} {
		lie := slices.Clone(gz)
		binary.LittleEndian.PutUint32(lie[len(lie)-4:], claim)
		if got := gzipReserve(lie, math.MaxInt32); got > 1032*len(lie) {
			t.Errorf("gzip claim %d: reserved %d for %d compressed bytes", claim, got, len(lie))
			continue
		}
		if _, err := New(math.MaxInt32).Decompress(nil, lie, codecGzip); err == nil {
			t.Errorf("gzip claim %d: unexpectedly decompressed", claim)
		}
	}
	// On a 32 bit build, a buffer that cannot grow is ErrMax.
	// On every build, any other panic must propagate.
	lim := &io.LimitedReader{R: bytes.NewReader(gz)}
	if bits.UintSize == 32 {
		if err := readBounded(bytes.NewBuffer(make([]byte, 0, 64)), lim, math.MaxInt, 1<<20); !errors.Is(err, ErrMax) {
			t.Errorf("buffer that cannot grow: got err %v, want ErrMax", err)
		}
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("readBounded stopped a panic that was not bytes.ErrTooLarge")
			}
		}()
		readBounded(nil, lim, 0, 1<<20)
	}()
}

// With no dst, zstd returns the decoder's own allocation. We decode twice on
// the same decoder to pin that the second decode does not write into the first
// result, for frames with and without the content size in the header.
func TestZstdDecoderReuse(t *testing.T) {
	t.Parallel()
	inA := bytes.Repeat([]byte("batch A 0123456789 "), 4000)
	inB := bytes.Repeat([]byte("batch B abcdefghij "), 5000)
	for _, sized := range []bool{true, false} {
		compress := func(in []byte) []byte {
			var buf bytes.Buffer
			w, _ := zstd.NewWriter(&buf)
			defer w.Close()
			if sized {
				return w.EncodeAll(in, nil)
			}
			// Flushing midway writes the header before the size is known.
			for _, half := range [][]byte{in[:len(in)/2], in[len(in)/2:]} {
				w.Write(half)
				w.Flush()
			}
			w.Close()
			return buf.Bytes()
		}
		zd := New(math.MaxInt32).unzstdPool.Get().(*zstdDecoder)
		gotA, err := zd.inner.DecodeAll(compress(inA), nil)
		if err != nil || !bytes.Equal(gotA, inA) {
			t.Fatalf("sized %v: first batch: err %v", sized, err)
		}
		if gotB, err := zd.inner.DecodeAll(compress(inB), nil); err != nil || !bytes.Equal(gotB, inB) {
			t.Errorf("sized %v: second batch: err %v", sized, err)
		} else if !bytes.Equal(gotA, inA) {
			t.Errorf("sized %v: first batch modified by a later decode", sized)
		}
		runtime.KeepAlive(zd) // zd's finalizer closes the decoder
	}
}

func Test_xerialDecode(t *testing.T) {
	tests := []struct {
		name            string
		compressedInput string
		want            []byte
		wantErr         bool
	}{
		{
			"Compressed data ok",
			"glNOQVBQWQAAAAABAAAAAQAAAA8NMEhlbGxvLCBXb3JsZCE=",
			[]byte("Hello, World!"),
			false,
		},
		{
			"Compressed data without header",
			"/wYAAHNOYVBwWQERAACChVPDSGVsbG8sIFdvcmxkIQ==",
			nil,
			true,
		},
		{
			"Compressed data less than minimum length, malformed",
			"glNOQVBQWQAAAAABAAAAAQAAAA==",
			nil,
			true,
		},
		{
			"Compressed data not the advertised length",
			"glNOQVBQWQAAAAABAAAAAQAAAA8NMEhlbGxvLCBXb3Js",
			nil,
			true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data, err := base64.StdEncoding.DecodeString(test.compressedInput)
			if err != nil {
				t.Errorf("base64 decode error = %v", err)
				return
			}
			got, err := xerialDecode(nil, data, math.MaxInt32)
			if (err != nil) != test.wantErr {
				t.Errorf("xerialDecode() error = %v, wantErr %v", err, test.wantErr)
				return
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Errorf("got decompress %s != exp compress in %s", got, test.want)
			}
		})
	}
}
