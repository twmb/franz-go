// Package decompress decompresses Kafka record batches, bounding how large a
// batch may decompress to. The package is internal so that kgo and kfake can
// share it.
package decompress

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"runtime"
	"slices"
	"sync"

	"github.com/klauspost/compress/gzip" // same format as compress/gzip, faster in both directions
	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// ErrMax is returned when a batch would decompress past the limit. kgo exports
// this as ErrMaxDecompress, so the text names kgo's option.
var ErrMax = errors.New("decompressed data would exceed MaxDecompressBatchBytes")

// The codecs, as a record batch's attributes number them.
const (
	codecNone int8 = iota
	codecGzip
	codecSnappy
	codecLz4
	codecZstd
)

var byteBuffers = sync.Pool{New: func() any { return bytes.NewBuffer(make([]byte, 8<<10)) }}

// Decompressor decompresses batches, rejecting any batch that would decompress
// past its limit. A Decompressor is safe for concurrent use.
type Decompressor struct {
	ungzPool   sync.Pool
	unlz4Pool  sync.Pool
	unzstdPool sync.Pool
	max        int // how large a batch may decompress to
}

// New returns a decompressor that fails with ErrMax for any compressed batch
// that would decompress to more than max bytes. The max must be between 1 and
// math.MaxInt32.
func New(max int) *Decompressor {
	return &Decompressor{
		max: max,
		ungzPool: sync.Pool{
			New: func() any {
				r := new(gzipDecoder)
				r.lim.R = &r.inner
				return r
			},
		},
		unlz4Pool: sync.Pool{
			New: func() any {
				r := &lz4Decoder{inner: lz4.NewReader(nil)}
				r.lim.R = r.inner
				return r
			},
		},
		unzstdPool: sync.Pool{
			New: func() any {
				zstdDec, _ := zstd.NewReader(nil,
					zstd.WithDecoderLowmem(true),
					zstd.WithDecoderConcurrency(1),
					zstd.WithDecoderMaxMemory(uint64(max)),
				)
				r := &zstdDecoder{zstdDec}
				runtime.SetFinalizer(r, func(r *zstdDecoder) {
					r.inner.Close()
				})
				return r
			},
		},
	}
}

type zstdDecoder struct {
	inner *zstd.Decoder
}

// The gzip and lz4 decoders are pooled together with the bytes.Reader they
// read from and the LimitedReader that bounds their output, so that a
// decompress allocates none of them.
type gzipDecoder struct {
	inner gzip.Reader
	src   bytes.Reader
	lim   io.LimitedReader
}

type lz4Decoder struct {
	inner *lz4.Reader
	src   bytes.Reader
	lim   io.LimitedReader
}

// Decompress decompresses src. An uncompressed src is returned as is.
// Otherwise, if dst is non-nil, we decompress into its capacity, starting at
// index 0, and return a larger slice only if dst is too small. If dst is nil,
// the returned slice is not shared with anything.
func (d *Decompressor) Decompress(dst, src []byte, codec int8) ([]byte, error) {
	dst = dst[:0]
	var lim *io.LimitedReader
	var reserve int
	switch codec {
	case codecNone:
		return src, nil
	// Snappy and zstd decode into dst when it has the capacity and
	// otherwise allocate their own output.
	case codecSnappy:
		return decompressSnappy(dst, src, d.max)
	case codecZstd:
		return d.decompressZstd(dst, src)
	case codecGzip:
		ungz := d.ungzPool.Get().(*gzipDecoder)
		defer d.ungzPool.Put(ungz)
		ungz.src.Reset(src)
		if err := ungz.inner.Reset(&ungz.src); err != nil {
			return nil, err
		}
		lim = &ungz.lim
		reserve = gzipReserve(src, d.max)
	case codecLz4:
		unlz4 := d.unlz4Pool.Get().(*lz4Decoder)
		defer d.unlz4Pool.Put(unlz4)
		unlz4.src.Reset(src)
		unlz4.inner.Reset(&unlz4.src)
		lim = &unlz4.lim
	default:
		return nil, errors.New("unknown compression codec")
	}

	// Gzip and lz4 stream into a bytes.Buffer. With no dst we use our own
	// pooled buffer so it grows once and is reused; we must clone before
	// the deferred Put.
	if dst != nil {
		out := bytes.NewBuffer(dst)
		if err := readBounded(out, lim, reserve, d.max); err != nil {
			return nil, err
		}
		return out.Bytes(), nil
	}
	out := byteBuffers.Get().(*bytes.Buffer)
	out.Reset()
	defer byteBuffers.Put(out)
	if err := readBounded(out, lim, reserve, d.max); err != nil {
		return nil, err
	}
	return slices.Clone(out.Bytes()), nil
}

// A gzip stream ends with the decompressed length of its last member, mod
// 2^32. We reserve that much, but the length is only a hint, so we cap it
// at `max` and at the most that src can decompress to. We add
// bytes.MinRead because ReadFrom grows the buffer again when fewer bytes
// than that are free.
func gzipReserve(src []byte, max int) int {
	// Deflate can say "repeat up to 258 earlier bytes" in two bits, and
	// nothing in deflate is denser, so one compressed byte decompresses
	// to at most 4*258 = 1032 bytes.
	const maxDeflateRatio = 1032
	if len(src) < 4 {
		return 0
	}
	n := int64(binary.LittleEndian.Uint32(src[len(src)-4:])) + bytes.MinRead
	// n is under 2^33, so capping the length at n keeps the product from
	// overflowing and changes no result.
	most := maxDeflateRatio * min(int64(len(src)), n)
	return int(min(n, most, int64(max)))
}

// readBounded streams lim into out, rejecting more than max bytes. We call
// ReadFrom directly rather than io.Copy so that a stack allocated out does
// not escape through the io.Writer interface.
//
// A bytes.Buffer panics with ErrTooLarge when it cannot grow. With max at
// most math.MaxInt32, only a 32 bit build can hit the panic, for a batch
// near a 1GiB max, before we can check max. We return ErrMax rather than
// panic.
func readBounded(out *bytes.Buffer, lim *io.LimitedReader, reserve, max int) (err error) {
	if bits.UintSize == 32 {
		defer func() {
			if r := recover(); r == bytes.ErrTooLarge {
				err = ErrMax
			} else if r != nil {
				panic(r)
			}
		}()
	}
	out.Grow(reserve)
	lim.N = int64(max) + 1
	if n, err := out.ReadFrom(lim); err != nil {
		return err
	} else if n > int64(max) {
		return ErrMax
	}
	return nil
}

func decompressSnappy(dst, src []byte, max int) ([]byte, error) {
	if len(src) > 16 && bytes.HasPrefix(src, XerialPrefix) {
		return xerialDecode(dst, src, max)
	}
	// The decoded length is read from the header and allocated up
	// front; check the claim before decoding.
	if l, err := s2.DecodedLen(src); err != nil {
		return nil, err
	} else if l > max {
		return nil, ErrMax
	}
	return s2.Decode(dst, src)
}

// decompressZstd relies on the decoder's WithDecoderMaxMemory bound: the
// decoder rejects a frame declaring a content size over the bound before
// allocating, errors when a frame outgrows its declared size or the bound
// while decoding, and counts every frame of src against the bound.
func (d *Decompressor) decompressZstd(dst, src []byte) ([]byte, error) {
	unzstd := d.unzstdPool.Get().(*zstdDecoder)
	defer d.unzstdPool.Put(unzstd)
	out, err := unzstd.inner.DecodeAll(src, dst)
	if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
		return nil, fmt.Errorf("%w: %w", ErrMax, err)
	}
	return out, err
}

// XerialPrefix starts snappy data that is framed the way the Java client
// frames it.
var XerialPrefix = []byte{130, 83, 78, 65, 80, 80, 89, 0}

var errMalformedXerial = errors.New("malformed xerial framing")

// xerialDecode appends the decoded chunks to dst (commonly a len-0 pooled
// slice, or nil) and returns the result.
func xerialDecode(dst, src []byte, max int) ([]byte, error) {
	// bytes 0-8: xerial header
	// bytes 8-16: xerial version
	// everything after: uint32 chunk size, snappy chunk
	// we come into this function knowing src is at least 16
	src = src[16:]
	// Walk the chunk headers first, summing the claimed decoded lengths
	// and bounding the total, so that dst grows once. This touches a few
	// bytes per chunk and skips the rest.
	var total int64
	for rem := src; len(rem) > 0; {
		if len(rem) < 4 {
			return nil, errMalformedXerial
		}
		size := int32(binary.BigEndian.Uint32(rem))
		rem = rem[4:]
		if size < 0 || len(rem) < int(size) {
			return nil, errMalformedXerial
		}
		l, err := s2.DecodedLen(rem[:size])
		if err != nil {
			return nil, err
		}
		total += int64(l)
		if total > int64(max-len(dst)) {
			return nil, ErrMax
		}
		rem = rem[size:]
	}
	dst = slices.Grow(dst, int(total))
	// s2 decodes in place when the destination has room for the decoded
	// length, so each chunk decodes straight into dst's spare capacity.
	for len(src) > 0 {
		size := int(binary.BigEndian.Uint32(src))
		src = src[4:]
		l, err := s2.DecodedLen(src[:size])
		if err != nil {
			return nil, err
		}
		if _, err := s2.Decode(dst[len(dst):len(dst)+l], src[:size]); err != nil {
			return nil, err
		}
		dst = dst[:len(dst)+l]
		src = src[size:]
	}
	return dst, nil
}
