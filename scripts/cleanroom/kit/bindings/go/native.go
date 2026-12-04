// Package native calls the basinsync binding kit's C ABI
// (../include/basinsync_native.h): the Kani-checked codec kit.
//
// Build the library first: cargo build --release --manifest-path ../native/Cargo.toml
// (see ../BINDINGS.md). It links statically, so programs need no shared library.
package native

/*
#cgo CFLAGS: -I${SRCDIR}/../include
#cgo LDFLAGS: ${SRCDIR}/../target/release/libbasinsync_native.a -ldl -lpthread -lm
#include <stdlib.h>
#include "basinsync_native.h"
*/
import "C"

import (
	"errors"
	"unsafe"
)

// Kinds of FlexBuffers extensions and JSON0 values.
const (
	KindText            = 0
	KindBigInt          = 1 // decimal text
	KindBytes           = 2
	KindWellKnownSymbol = 3
	KindGlobalSymbol    = 4
)

// MarginLen is the length of counter and standalone margins.
const MarginLen = 24

// Envelope locates one EnvBuf envelope in a feed.
type Envelope struct {
	Offset, Len, MessageOffset, MessageLen uint64
	Format, AlignmentPower                 uint8
}

// End is the envelope's exclusive end offset.
func (e Envelope) End() uint64 { return e.Offset + e.Len }

// Message returns the envelope's message within feed.
func (e Envelope) Message(feed []byte) []byte {
	return feed[e.MessageOffset : e.MessageOffset+e.MessageLen]
}

func ptr(b []byte) (*C.uint8_t, C.size_t) {
	if len(b) == 0 {
		return nil, 0
	}
	return (*C.uint8_t)(unsafe.Pointer(&b[0])), C.size_t(len(b))
}

func take(b C.bsn_buf) []byte {
	if b.ptr == nil {
		return []byte{}
	}
	out := C.GoBytes(unsafe.Pointer(b.ptr), C.int(b.len))
	C.bsn_free(b.ptr, b.len)
	return out
}

func result(status C.int32_t, out C.bsn_buf) ([]byte, error) {
	b := take(out)
	if status != 0 {
		return nil, errors.New(string(b))
	}
	return b, nil
}

func check(status C.int32_t, err C.bsn_buf) error {
	_, e := result(status, err)
	return e
}

type textFn func(*C.uint8_t, C.size_t, *C.bsn_buf) C.int32_t

func textCall(f textFn, in string) (string, error) {
	p, n := ptr([]byte(in))
	var out C.bsn_buf
	b, err := result(f(p, n, &out), out)
	return string(b), err
}

// Version returns {"kit": ..., "turso": ...} as JSON.
func Version() string {
	var out C.bsn_buf
	b, _ := result(C.bsn_version(&out), out)
	return string(b)
}

// Call answers one JSON request (ORACLE-INTERFACE.md operations and keys.*).
func Call(request []byte) []byte {
	p, n := ptr(request)
	var out C.bsn_buf
	C.bsn_call(p, n, &out)
	return take(out)
}

// LexidecimalEncode returns the Lexidecimal text of a decimal integer.
func LexidecimalEncode(decimal string) (string, error) {
	return textCall(func(p *C.uint8_t, n C.size_t, o *C.bsn_buf) C.int32_t { return C.bsn_lexidecimal_encode(p, n, o) }, decimal)
}

// LexidecimalDecode returns the decimal integer of Lexidecimal text.
func LexidecimalDecode(text string) (string, error) {
	return textCall(func(p *C.uint8_t, n C.size_t, o *C.bsn_buf) C.int32_t { return C.bsn_lexidecimal_decode(p, n, o) }, text)
}

// LexidecimalSizePrefix returns a size prefix (see ORACLE-INTERFACE.md).
func LexidecimalSizePrefix(size uint64, negative bool) (string, error) {
	var out C.bsn_buf
	b, err := result(C.bsn_lexidecimal_size_prefix(C.uint64_t(size), C.bool(negative), &out), out)
	return string(b), err
}

// Diffuse16Encode returns the Diffuse16 text of a decimal integer.
func Diffuse16Encode(decimal string) (string, error) {
	return textCall(func(p *C.uint8_t, n C.size_t, o *C.bsn_buf) C.int32_t { return C.bsn_diffuse16_encode(p, n, o) }, decimal)
}

// Diffuse16Decode returns the decimal integer of Diffuse16 text.
func Diffuse16Decode(text string) (string, error) {
	return textCall(func(p *C.uint8_t, n C.size_t, o *C.bsn_buf) C.int32_t { return C.bsn_diffuse16_decode(p, n, o) }, text)
}

// TimelineKey returns the Timeline object key of a decimal Milestone.
func TimelineKey(milestone string) (string, error) {
	return textCall(func(p *C.uint8_t, n C.size_t, o *C.bsn_buf) C.int32_t { return C.bsn_timeline_key(p, n, o) }, milestone)
}

// TimelineMilestone returns the decimal Milestone of a canonical Timeline key.
func TimelineMilestone(key string) (string, error) {
	return textCall(func(p *C.uint8_t, n C.size_t, o *C.bsn_buf) C.int32_t { return C.bsn_timeline_milestone(p, n, o) }, key)
}

// FlowNormalize returns the canonical Flow id.
func FlowNormalize(id string) (string, error) {
	return textCall(func(p *C.uint8_t, n C.size_t, o *C.bsn_buf) C.int32_t { return C.bsn_flow_normalize(p, n, o) }, id)
}

// EnvbufEncode returns one envelope holding message.
func EnvbufEncode(format, alignmentPower uint8, message []byte) ([]byte, error) {
	p, n := ptr(message)
	var out C.bsn_buf
	return result(C.bsn_envbuf_encode(C.uint8_t(format), C.uint8_t(alignmentPower), p, n, &out), out)
}

// EnvbufEnvelopeLen returns the length of the envelope that would hold a
// messageLen-byte message.
func EnvbufEnvelopeLen(messageLen uint64, alignmentPower uint8) (uint64, error) {
	var v C.uint64_t
	var e C.bsn_buf
	err := check(C.bsn_envbuf_envelope_len(C.uint64_t(messageLen), C.uint8_t(alignmentPower), &v, &e), e)
	return uint64(v), err
}

func envelope(e C.bsn_envelope) Envelope {
	return Envelope{uint64(e.offset), uint64(e.len), uint64(e.message_offset), uint64(e.message_len), uint8(e.format), uint8(e.alignment_power)}
}

// EnvbufParseAt parses the envelope whose header starts at offset (nested
// feeds are not descended into).
func EnvbufParseAt(feed []byte, offset uint64) (Envelope, error) {
	p, n := ptr(feed)
	var env C.bsn_envelope
	var e C.bsn_buf
	err := check(C.bsn_envbuf_parse_at(p, n, C.uint64_t(offset), &env, &e), e)
	return envelope(env), err
}

// EnvbufParseEndingAt parses the envelope whose footer ends at end.
func EnvbufParseEndingAt(feed []byte, end uint64) (Envelope, error) {
	p, n := ptr(feed)
	var env C.bsn_envelope
	var e C.bsn_buf
	err := check(C.bsn_envbuf_parse_ending_at(p, n, C.uint64_t(end), &env, &e), e)
	return envelope(env), err
}

// EnvbufDecodeOne decodes exactly one envelope filling wire, validating
// nested feeds.
func EnvbufDecodeOne(wire []byte) (Envelope, error) {
	p, n := ptr(wire)
	var env C.bsn_envelope
	var e C.bsn_buf
	err := check(C.bsn_envbuf_decode_one(p, n, &env, &e), e)
	return envelope(env), err
}

// EnvbufValidateFeed validates a whole feed and returns its top-level
// envelope count.
func EnvbufValidateFeed(feed []byte) (uint64, error) {
	p, n := ptr(feed)
	var count C.uint64_t
	var e C.bsn_buf
	err := check(C.bsn_envbuf_validate_feed(p, n, &count, &e), e)
	return uint64(count), err
}

// EnvbufMarginFreeLen returns the feed's length without trailing margins.
func EnvbufMarginFreeLen(feed []byte) (uint64, error) {
	p, n := ptr(feed)
	var v C.uint64_t
	var e C.bsn_buf
	err := check(C.bsn_envbuf_margin_free_len(p, n, &v, &e), e)
	return uint64(v), err
}

// EnvbufCounterMargin returns the counter margin holding counter.
func EnvbufCounterMargin(counter uint64) []byte {
	out := make([]byte, MarginLen)
	C.bsn_envbuf_counter_margin(C.uint64_t(counter), (*C.uint8_t)(unsafe.Pointer(&out[0])))
	return out
}

// EnvbufStandaloneMargin returns the standalone margin holding counter (1-7).
func EnvbufStandaloneMargin(counter uint8) ([]byte, error) {
	out := make([]byte, MarginLen)
	var e C.bsn_buf
	err := check(C.bsn_envbuf_standalone_margin(C.uint8_t(counter), (*C.uint8_t)(unsafe.Pointer(&out[0])), &e), e)
	return out, err
}

// EnvbufCounterMarginValue reads a counter margin.
func EnvbufCounterMarginValue(wire []byte) (uint64, error) {
	p, n := ptr(wire)
	var v C.uint64_t
	var e C.bsn_buf
	err := check(C.bsn_envbuf_counter_margin_value(p, n, &v, &e), e)
	return uint64(v), err
}

// EnvbufStandaloneMarginValue reads a standalone margin.
func EnvbufStandaloneMarginValue(wire []byte) (uint8, error) {
	p, n := ptr(wire)
	var v C.uint8_t
	var e C.bsn_buf
	err := check(C.bsn_envbuf_standalone_margin_value(p, n, &v, &e), e)
	return uint8(v), err
}

// EnvbufBumpCounterMargin increments feed's trailing counter margin in
// place and returns the new counter.
func EnvbufBumpCounterMargin(feed []byte) (uint64, error) {
	p, n := ptr(feed)
	var v C.uint64_t
	var e C.bsn_buf
	err := check(C.bsn_envbuf_bump_counter_margin(p, n, &v, &e), e)
	return uint64(v), err
}

// FlexbuffersCheckLayout checks a whole document's layout rule; parse it with
// a FlexBuffers library once this passes.
func FlexbuffersCheckLayout(doc []byte) error {
	p, n := ptr(doc)
	var e C.bsn_buf
	return check(C.bsn_flexbuffers_check_layout(p, n, &e), e)
}

// FlexbuffersEncodeExtension encodes a bigint (decimal), well-known symbol, or
// global symbol extension.
func FlexbuffersEncodeExtension(kind uint8, value string) ([]byte, error) {
	p, n := ptr([]byte(value))
	var out C.bsn_buf
	return result(C.bsn_flexbuffers_encode_extension(C.uint8_t(kind), p, n, &out), out)
}

// FlexbuffersDecodeExtension decodes an extension into its kind and text.
func FlexbuffersDecodeExtension(wire []byte) (uint8, string, error) {
	p, n := ptr(wire)
	var kind C.uint8_t
	var out C.bsn_buf
	b, err := result(C.bsn_flexbuffers_decode_extension(p, n, &kind, &out), out)
	return uint8(kind), string(b), err
}

// Json0Encode returns the JSON0 spelling (a JSON string's contents) of a value.
func Json0Encode(kind uint8, value []byte) (string, error) {
	p, n := ptr(value)
	var out C.bsn_buf
	b, err := result(C.bsn_json0_encode(C.uint8_t(kind), p, n, &out), out)
	return string(b), err
}

// Json0Decode interprets a JSON string's contents as JSON0.
func Json0Decode(wire string) (uint8, []byte, error) {
	p, n := ptr([]byte(wire))
	var kind C.uint8_t
	var out C.bsn_buf
	b, err := result(C.bsn_json0_decode(p, n, &kind, &out), out)
	return uint8(kind), b, err
}

// Crc32cAppend extends a CRC32C (start from 0) with data.
func Crc32cAppend(crc uint32, data []byte) uint32 {
	p, n := ptr(data)
	return uint32(C.bsn_crc32c_append(C.uint32_t(crc), p, n))
}

// Sha384 returns the SHA-384 digest of data.
func Sha384(data []byte) [48]byte {
	var out [48]byte
	p, n := ptr(data)
	C.bsn_sha384(p, n, (*C.uint8_t)(unsafe.Pointer(&out[0])))
	return out
}
