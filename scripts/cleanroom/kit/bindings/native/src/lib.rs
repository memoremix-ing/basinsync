//! C ABI over the basinsync codec kit,
//! so rebuilds in other languages call the Kani-checked codecs instead of
//! rewriting them. `include/basinsync_native.h` declares every function.
//!
//! Conventions, the same for every function:
//!
//! - Inputs are `(pointer, length)` pairs; a null pointer with length 0 is
//!   an empty input. Text inputs must be UTF-8.
//! - Fallible functions return `0` on success and `1` on failure. Variable
//!   length results and failure messages go to a caller-provided
//!   [`BsnBuf`]; its bytes belong to the library until the caller passes
//!   them to [`bsn_free`].
//! - Integers that may exceed 64 bits travel as canonical decimal text.
//! - No function unwinds into the caller: a panic becomes failure `1` with
//!   the message `internal error`.

#![allow(clippy::missing_safety_doc)]

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::slice;

use basinsync_codec::{
    crc32c, diffuse16, envbuf, flexbuffers, json0, keys, layout, lexidecimal, sha384, BigInt, Error,
};
use serde_json::{json, Map, Value};

/// Library-owned bytes, released with [`bsn_free`].
#[repr(C)]
pub struct BsnBuf {
    /// Start of the bytes (null when empty).
    pub ptr: *mut u8,
    /// Number of bytes.
    pub len: usize,
}

/// One EnvBuf envelope located in a feed.
#[repr(C)]
#[derive(Default)]
pub struct BsnEnvelope {
    /// Offset of the header within the feed.
    pub offset: u64,
    /// Whole envelope length, including framing and padding.
    pub len: u64,
    /// Offset of the message within the feed.
    pub message_offset: u64,
    /// Message length, excluding padding.
    pub message_len: u64,
    /// Format code (0–7).
    pub format: u8,
    /// Alignment power (0–31).
    pub alignment_power: u8,
}

const OK: i32 = 0;
const FAILED: i32 = 1;

fn give(out: *mut BsnBuf, bytes: Vec<u8>) {
    if out.is_null() {
        return;
    }
    let mut boxed = bytes.into_boxed_slice();
    let len = boxed.len();
    let ptr = if len == 0 { std::ptr::null_mut() } else { boxed.as_mut_ptr() };
    std::mem::forget(boxed);
    unsafe { out.write(BsnBuf { ptr, len }) };
}

/// Run `f`, storing its bytes or its failure message in `out`.
fn answer(out: *mut BsnBuf, f: impl FnOnce() -> Result<Vec<u8>, String>) -> i32 {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(bytes)) => {
            give(out, bytes);
            OK
        }
        Ok(Err(message)) => {
            give(out, message.into_bytes());
            FAILED
        }
        Err(_) => {
            give(out, b"internal error".to_vec());
            FAILED
        }
    }
}

/// Like [`answer`] for results that go to a fixed out-parameter; `err` gets
/// the failure message.
fn act(err: *mut BsnBuf, f: impl FnOnce() -> Result<(), String>) -> i32 {
    answer(err, || f().map(|()| Vec::new()))
}

unsafe fn input<'a>(ptr: *const u8, len: usize) -> &'a [u8] {
    if ptr.is_null() || len == 0 {
        &[]
    } else {
        slice::from_raw_parts(ptr, len)
    }
}

unsafe fn text<'a>(ptr: *const u8, len: usize) -> Result<&'a str, String> {
    std::str::from_utf8(input(ptr, len)).map_err(|_| "input is not UTF-8".to_string())
}

fn codec<T>(r: Result<T, Error>) -> Result<T, String> {
    r.map_err(|e| e.message().to_string())
}

fn decimal(t: &str) -> Result<BigInt, String> {
    codec(BigInt::parse_decimal(t))
}

fn put<T>(dst: *mut T, v: T) {
    if !dst.is_null() {
        unsafe { dst.write(v) };
    }
}

fn envelope(e: envbuf::Envelope) -> BsnEnvelope {
    BsnEnvelope {
        offset: e.offset as u64,
        len: e.len as u64,
        message_offset: e.message_start() as u64,
        message_len: e.message_len as u64,
        format: e.format,
        alignment_power: e.alignment_power,
    }
}

/// Release bytes the library returned in a [`BsnBuf`].
#[no_mangle]
pub unsafe extern "C" fn bsn_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() {
        drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)));
    }
}

/// The kit's version as JSON: `{"kit": "...", "turso": null}`. `turso` will
/// name the delta version once the kit carries a Turso bridge.
#[no_mangle]
pub unsafe extern "C" fn bsn_version(out: *mut BsnBuf) -> i32 {
    answer(out, || Ok(json!({"kit": env!("CARGO_PKG_VERSION"), "turso": null}).to_string().into_bytes()))
}

// ------------------------------------------------------------------ JSON

/// Answer one JSON request: every operation in ORACLE-INTERFACE.md, plus the
/// object-key builders documented in `BINDINGS.md`. Always returns `0`; the
/// response is `{"ok": ...}`, `{"error": "..."}`, or `{"unsupported": true}`.
#[no_mangle]
pub unsafe extern "C" fn bsn_call(request: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || {
        let line = match text(request, len) {
            Ok(line) => line,
            Err(e) => return Ok(json!({ "error": e }).to_string().into_bytes()),
        };
        let response = match serde_json::from_str::<Value>(line) {
            Ok(Value::Object(req)) => match keys_op(&req) {
                Some(Ok(v)) => json!({ "ok": v }),
                Some(Err(e)) => json!({ "error": e }),
                None => basinsync_oracle::respond(line),
            },
            _ => basinsync_oracle::respond(line),
        };
        Ok(response.to_string().into_bytes())
    })
}

fn field<'a>(req: &'a Map<String, Value>, name: &str) -> Result<&'a Value, String> {
    req.get(name).ok_or_else(|| format!("missing field `{name}`"))
}
fn string<'a>(req: &'a Map<String, Value>, name: &str) -> Result<&'a str, String> {
    field(req, name)?.as_str().ok_or_else(|| format!("`{name}` must be a string"))
}
fn integer(req: &Map<String, Value>, name: &str) -> Result<BigInt, String> {
    decimal(string(req, name)?)
}
fn small(req: &Map<String, Value>, name: &str) -> Result<u8, String> {
    field(req, name)?
        .as_u64()
        .and_then(|n| u8::try_from(n).ok())
        .ok_or_else(|| format!("`{name}` must be a small nonnegative integer"))
}
fn bytes(req: &Map<String, Value>, name: &str) -> Result<Vec<u8>, String> {
    field(req, name)?
        .as_array()
        .and_then(|a| a.iter().map(|v| v.as_u64().filter(|&b| b <= 255).map(|b| b as u8)).collect())
        .ok_or_else(|| format!("`{name}` must be an array of bytes"))
}

fn keys_op(req: &Map<String, Value>) -> Option<Result<Value, String>> {
    let op = req.get("op")?.as_str()?;
    let key = |r: Result<String, Error>| codec(r).map(Value::from);
    Some(match op {
        "keys.constants" => Ok(json!({
            "timeline": keys::TIMELINE,
            "basinEpilogue": keys::BASIN_EPILOGUE,
            "analogue": keys::ANALOGUE,
            "kernelHeap": keys::KERNEL_HEAP,
            "userHeap": keys::USER_HEAP,
            "userFlows": keys::USER_FLOWS,
            "emptySentinel": keys::EMPTY_SENTINEL,
            "tombstoneProbes": keys::TOMBSTONE_PROBES,
            "marginProbes": keys::MARGIN_PROBES,
            "maxKeyLength": keys::MAX_KEY_LEN,
            "maxFlowIdLength": keys::MAX_FLOW_ID_LEN,
        })),
        "keys.basinCommitMarker" => (|| key(keys::basin_commit_marker_key(&integer(req, "viewpoint")?)))(),
        "keys.basinPromotionSign" => (|| key(keys::basin_promotion_sign_key(&integer(req, "viewpoint")?)))(),
        "keys.flowCommitMarker" => (|| {
            key(keys::flow_commit_marker_key(string(req, "flow")?, string(req, "revision")?, &integer(req, "viewpoint")?))
        })(),
        "keys.flowPromotionSign" => (|| {
            key(keys::flow_promotion_sign_key(string(req, "flow")?, string(req, "revision")?, &integer(req, "viewpoint")?))
        })(),
        "keys.analogue" => (|| {
            key(keys::analogue_key(
                &integer(req, "lowest")?,
                &integer(req, "highest")?,
                &integer(req, "bulkmanifestStart")?,
                &integer(req, "coordinate")?,
            ))
        })(),
        "keys.nodeId" => (|| key(keys::node_id(&integer(req, "height")?, &integer(req, "version")?, &bytes(req, "token")?)))(),
        "keys.heap" => (|| {
            let space = match string(req, "space")? {
                "kernel" => keys::Space::Kernel,
                "user" => keys::Space::User,
                _ => return Err("`space` must be \"kernel\" or \"user\"".to_string()),
            };
            let generation = match string(req, "generation")? {
                "young" => keys::Generation::Young,
                "old" => keys::Generation::Old,
                _ => return Err("`generation` must be \"young\" or \"old\"".to_string()),
            };
            key(keys::heap_key(space, generation, string(req, "nodeId")?, string(req, "revision")?))
        })(),
        "keys.retainer" => (|| {
            let kind = match string(req, "kind")? {
                "staging" => keys::RetainerKind::Staging,
                "commitMarker" => keys::RetainerKind::CommitMarker,
                _ => return Err("`kind` must be \"staging\" or \"commitMarker\"".to_string()),
            };
            let owner = match field(req, "owner")? {
                Value::Null => None,
                Value::String(s) => Some(s.as_str()),
                _ => return Err("`owner` must be a Flow id or null".to_string()),
            };
            key(keys::retainer_id(kind, owner, &integer(req, "version")?, &integer(req, "viewpoint")?))
        })(),
        "keys.tombstoneProbe" => (|| key(keys::tombstone_probe_key(small(req, "length")?)))(),
        "keys.marginProbe" => (|| key(keys::margin_probe_key(small(req, "counter")?)))(),
        "keys.tombstoneCandidate" => (|| {
            codec(keys::tombstone_candidate(small(req, "length")?)).map(|b| Value::Array(b.into_iter().map(Value::from).collect()))
        })(),
        "keys.isRevision" => string(req, "revision").map(|r| Value::from(keys::is_revision(r))),
        _ => return None,
    })
}

// ------------------------------------------------------- numbers and keys

/// Lexidecimal text of a decimal integer.
#[no_mangle]
pub unsafe extern "C" fn bsn_lexidecimal_encode(dec: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || Ok(lexidecimal::encode(&decimal(text(dec, len)?)?).into_bytes()))
}

/// Decimal integer of Lexidecimal text.
#[no_mangle]
pub unsafe extern "C" fn bsn_lexidecimal_decode(t: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || Ok(codec(lexidecimal::decode(text(t, len)?))?.to_decimal().into_bytes()))
}

/// Lexidecimal size prefix (see `lexidecimal.sizePrefix` in ORACLE-INTERFACE.md).
#[no_mangle]
pub unsafe extern "C" fn bsn_lexidecimal_size_prefix(size: u64, negative: bool, out: *mut BsnBuf) -> i32 {
    answer(out, || Ok(lexidecimal::size_prefix(size, negative).into_bytes()))
}

/// Diffuse16 text of a decimal integer.
#[no_mangle]
pub unsafe extern "C" fn bsn_diffuse16_encode(dec: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || Ok(diffuse16::encode(&decimal(text(dec, len)?)?).into_bytes()))
}

/// Decimal integer of Diffuse16 text.
#[no_mangle]
pub unsafe extern "C" fn bsn_diffuse16_decode(t: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || Ok(codec(diffuse16::decode(text(t, len)?))?.to_decimal().into_bytes()))
}

/// Timeline object key of a decimal Milestone.
#[no_mangle]
pub unsafe extern "C" fn bsn_timeline_key(dec: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || Ok(codec(keys::timeline_key(&decimal(text(dec, len)?)?))?.into_bytes()))
}

/// Decimal Milestone of a canonical Timeline object key.
#[no_mangle]
pub unsafe extern "C" fn bsn_timeline_milestone(key: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || Ok(codec(keys::timeline_milestone(text(key, len)?))?.to_decimal().into_bytes()))
}

/// Canonical Flow id.
#[no_mangle]
pub unsafe extern "C" fn bsn_flow_normalize(id: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || Ok(codec(keys::normalize_flow_id(text(id, len)?))?.into_bytes()))
}

// ------------------------------------------------------------------ EnvBuf

/// One envelope holding `message`.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_encode(
    format: u8,
    alignment_power: u8,
    message: *const u8,
    len: usize,
    out: *mut BsnBuf,
) -> i32 {
    answer(out, || codec(envbuf::encode(format, alignment_power, input(message, len))))
}

/// Length of the envelope that would hold a `message_len`-byte message.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_envelope_len(message_len: u64, alignment_power: u8, out: *mut u64, err: *mut BsnBuf) -> i32 {
    act(err, || {
        let n = usize::try_from(message_len).map_err(|_| "message too large")?;
        put(out, codec(envbuf::envelope_len(n, alignment_power))? as u64);
        Ok(())
    })
}

/// Parse and validate the envelope whose header starts at `offset`; nested
/// feeds are not descended into.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_parse_at(
    feed: *const u8,
    len: usize,
    offset: u64,
    env: *mut BsnEnvelope,
    err: *mut BsnBuf,
) -> i32 {
    act(err, || {
        let e = codec(envbuf::parse_at(input(feed, len), usize::try_from(offset).map_err(|_| "offset too large")?))?;
        put(env, envelope(e));
        Ok(())
    })
}

/// Parse and validate the envelope whose footer ends at `end`.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_parse_ending_at(
    feed: *const u8,
    len: usize,
    end: u64,
    env: *mut BsnEnvelope,
    err: *mut BsnBuf,
) -> i32 {
    act(err, || {
        let e = codec(envbuf::parse_ending_at(input(feed, len), usize::try_from(end).map_err(|_| "end too large")?))?;
        put(env, envelope(e));
        Ok(())
    })
}

/// Exactly one envelope filling `wire`, nested feeds validated.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_decode_one(wire: *const u8, len: usize, env: *mut BsnEnvelope, err: *mut BsnBuf) -> i32 {
    act(err, || {
        put(env, envelope(codec(envbuf::decode_one(input(wire, len)))?));
        Ok(())
    })
}

/// Validate a whole feed, nested feeds included; `count` gets the number of
/// top-level envelopes.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_validate_feed(feed: *const u8, len: usize, count: *mut u64, err: *mut BsnBuf) -> i32 {
    act(err, || {
        put(count, codec(envbuf::validate_feed(input(feed, len)))? as u64);
        Ok(())
    })
}

/// Length of the feed without its trailing margins.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_margin_free_len(feed: *const u8, len: usize, out: *mut u64, err: *mut BsnBuf) -> i32 {
    act(err, || {
        put(out, codec(envbuf::margin_free_len(input(feed, len)))? as u64);
        Ok(())
    })
}

/// The 24-byte counter margin holding `counter`.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_counter_margin(counter: u64, out: *mut u8) {
    if !out.is_null() {
        slice::from_raw_parts_mut(out, envbuf::MARGIN_LEN).copy_from_slice(&envbuf::counter_margin(counter));
    }
}

/// The 24-byte standalone margin holding `counter` (1–7).
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_standalone_margin(counter: u8, out: *mut u8, err: *mut BsnBuf) -> i32 {
    act(err, || {
        let m = codec(envbuf::standalone_margin(counter))?;
        if !out.is_null() {
            slice::from_raw_parts_mut(out, envbuf::MARGIN_LEN).copy_from_slice(&m);
        }
        Ok(())
    })
}

/// The counter of a 24-byte counter margin.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_counter_margin_value(wire: *const u8, len: usize, out: *mut u64, err: *mut BsnBuf) -> i32 {
    act(err, || {
        put(out, codec(envbuf::counter_margin_value(input(wire, len)))?);
        Ok(())
    })
}

/// The counter (1–7) of a 24-byte standalone margin.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_standalone_margin_value(wire: *const u8, len: usize, out: *mut u8, err: *mut BsnBuf) -> i32 {
    act(err, || {
        put(out, codec(envbuf::standalone_margin_value(input(wire, len)))?);
        Ok(())
    })
}

/// Increment the feed's trailing counter margin in place; `out` gets the
/// new counter.
#[no_mangle]
pub unsafe extern "C" fn bsn_envbuf_bump_counter_margin(feed: *mut u8, len: usize, out: *mut u64, err: *mut BsnBuf) -> i32 {
    act(err, || {
        if feed.is_null() {
            return Err("feed is null".into());
        }
        put(out, codec(envbuf::bump_counter_margin(slice::from_raw_parts_mut(feed, len)))?);
        Ok(())
    })
}

// ----------------------------------------------- FlexBuffers and JSON0

/// Extension kinds shared by FlexBuffers and JSON0.
const KIND_TEXT: u8 = 0;
const KIND_BIGINT: u8 = 1;
const KIND_BYTES: u8 = 2;
const KIND_WELL_KNOWN_SYMBOL: u8 = 3;
const KIND_GLOBAL_SYMBOL: u8 = 4;

/// Check a whole FlexBuffers document's layout rule (every referenced value
/// ends at or before the slot holding its offset). Parse the document with
/// a FlexBuffers library after this passes.
#[no_mangle]
pub unsafe extern "C" fn bsn_flexbuffers_check_layout(doc: *const u8, len: usize, err: *mut BsnBuf) -> i32 {
    act(err, || codec(layout::check_layout(input(doc, len))))
}

/// FlexBuffers bytes of an extension: `kind` 1 (bigint, `value` decimal),
/// 3 (well-known symbol), or 4 (global symbol).
#[no_mangle]
pub unsafe extern "C" fn bsn_flexbuffers_encode_extension(kind: u8, value: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || {
        let v = text(value, len)?;
        let ext = match kind {
            KIND_BIGINT => flexbuffers::Extension::BigInt(decimal(v)?),
            KIND_WELL_KNOWN_SYMBOL => flexbuffers::Extension::WellKnownSymbol(v.to_string()),
            KIND_GLOBAL_SYMBOL => flexbuffers::Extension::GlobalSymbol(v.to_string()),
            _ => return Err("kind must be 1, 3, or 4".into()),
        };
        codec(flexbuffers::encode_extension(&ext))
    })
}

/// Decode a FlexBuffers extension; `kind` gets 1, 3, or 4 and `out` the
/// decimal bigint or symbol name.
#[no_mangle]
pub unsafe extern "C" fn bsn_flexbuffers_decode_extension(wire: *const u8, len: usize, kind: *mut u8, out: *mut BsnBuf) -> i32 {
    answer(out, || {
        let (k, v) = match codec(flexbuffers::decode_extension(input(wire, len)))? {
            flexbuffers::Extension::BigInt(n) => (KIND_BIGINT, n.to_decimal()),
            flexbuffers::Extension::WellKnownSymbol(s) => (KIND_WELL_KNOWN_SYMBOL, s),
            flexbuffers::Extension::GlobalSymbol(s) => (KIND_GLOBAL_SYMBOL, s),
        };
        put(kind, k);
        Ok(v.into_bytes())
    })
}

/// The JSON0 spelling (the contents of a JSON string) of a value: `kind` 0
/// (text), 1 (bigint, decimal), 2 (bytes), 3 (well-known symbol), or 4
/// (global symbol).
#[no_mangle]
pub unsafe extern "C" fn bsn_json0_encode(kind: u8, value: *const u8, len: usize, out: *mut BsnBuf) -> i32 {
    answer(out, || {
        let v = match kind {
            KIND_TEXT => json0::Value::String(text(value, len)?.to_string()),
            KIND_BIGINT => json0::Value::BigInt(decimal(text(value, len)?)?),
            KIND_BYTES => json0::Value::Bytes(input(value, len).to_vec()),
            KIND_WELL_KNOWN_SYMBOL => json0::Value::WellKnownSymbol(text(value, len)?.to_string()),
            KIND_GLOBAL_SYMBOL => json0::Value::GlobalSymbol(text(value, len)?.to_string()),
            _ => return Err("kind must be 0–4".into()),
        };
        codec(json0::string_spelling(&v))?.map(String::into_bytes).ok_or_else(|| "not a JSON0 string value".into())
    })
}

/// Interpret a JSON string's contents as JSON0; `kind` gets 0–4 and `out`
/// the text, decimal bigint, bytes, or symbol name.
#[no_mangle]
pub unsafe extern "C" fn bsn_json0_decode(wire: *const u8, len: usize, kind: *mut u8, out: *mut BsnBuf) -> i32 {
    answer(out, || {
        let (k, v) = match codec(json0::interpret_string(text(wire, len)?, json0::Options::default()))? {
            json0::Value::String(t) => (KIND_TEXT, t.into_bytes()),
            json0::Value::BigInt(n) => (KIND_BIGINT, n.to_decimal().into_bytes()),
            json0::Value::Bytes(b) => (KIND_BYTES, b),
            json0::Value::WellKnownSymbol(s) => (KIND_WELL_KNOWN_SYMBOL, s.into_bytes()),
            json0::Value::GlobalSymbol(s) => (KIND_GLOBAL_SYMBOL, s.into_bytes()),
            other => return Err(format!("unsupported JSON0 value {other:?}")),
        };
        put(kind, k);
        Ok(v)
    })
}

// ------------------------------------------------------------- checksums

/// Extend a CRC32C (start from 0) with `data`.
#[no_mangle]
pub unsafe extern "C" fn bsn_crc32c_append(crc: u32, data: *const u8, len: usize) -> u32 {
    crc32c::append(crc, input(data, len))
}

/// SHA-384 digest of `data` into 48 bytes at `out`.
#[no_mangle]
pub unsafe extern "C" fn bsn_sha384(data: *const u8, len: usize, out: *mut u8) {
    if !out.is_null() {
        slice::from_raw_parts_mut(out, sha384::DIGEST_LEN).copy_from_slice(&sha384::digest(input(data, len)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn take(b: BsnBuf) -> Vec<u8> {
        let v = unsafe { input(b.ptr, b.len) }.to_vec();
        unsafe { bsn_free(b.ptr, b.len) };
        v
    }

    fn call(req: &str) -> String {
        let mut out = BsnBuf { ptr: std::ptr::null_mut(), len: 0 };
        assert_eq!(unsafe { bsn_call(req.as_ptr(), req.len(), &mut out) }, OK);
        String::from_utf8(take(out)).unwrap()
    }

    #[test]
    fn typed_and_json_agree() {
        let mut out = BsnBuf { ptr: std::ptr::null_mut(), len: 0 };
        assert_eq!(unsafe { bsn_lexidecimal_encode(b"-17".as_ptr(), 3, &mut out) }, OK);
        assert_eq!(take(out), b"0yuef");
        assert_eq!(call(r#"{"op":"lexidecimal.encode","value":"-17"}"#), r#"{"ok":"0yuef"}"#);
        let mut out = BsnBuf { ptr: std::ptr::null_mut(), len: 0 };
        assert_eq!(unsafe { bsn_lexidecimal_decode(b"0zg00".as_ptr(), 5, &mut out) }, FAILED);
        assert!(!take(out).is_empty());
    }

    #[test]
    fn key_ops() {
        assert_eq!(call(r#"{"op":"keys.marginProbe","counter":3}"#), r#"{"ok":"kernelspace/sentinel/margin/3"}"#);
        assert!(call(r#"{"op":"keys.heap","space":"user","generation":"old","nodeId":"n","revision":"x"}"#)
            .starts_with(r#"{"#));
        assert_eq!(call(r#"{"op":"nope"}"#), r#"{"unsupported":true}"#);
        assert!(call("not json").starts_with(r#"{"error""#));
    }

    #[test]
    fn margins_and_feeds() {
        let mut m = [0u8; 24];
        unsafe { bsn_envbuf_counter_margin(41, m.as_mut_ptr()) };
        let mut next = 0u64;
        let mut err = BsnBuf { ptr: std::ptr::null_mut(), len: 0 };
        assert_eq!(unsafe { bsn_envbuf_bump_counter_margin(m.as_mut_ptr(), 24, &mut next, &mut err) }, OK);
        assert_eq!(next, 42);
        let mut env = BsnEnvelope::default();
        assert_eq!(unsafe { bsn_envbuf_decode_one(m.as_ptr(), 24, &mut env, &mut err) }, OK);
        assert_eq!((env.format, env.message_len, env.message_offset), (6, 8, 8));
    }
}
