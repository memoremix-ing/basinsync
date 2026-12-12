# Kani proofs for `basinsync-codec`

Harnesses live in `src/kani_proofs.rs`, compiled only under `cfg(kani)`. They
target the allocation-free cores (`lexidecimal::{parse, encode_hex_into,
encode_i128, decode_i128, write_size_prefix}`, the same for `diffuse16`,
`envbuf::{encode_into, parse_at, parse_ending_at, decode_envelope,
validate_feed, margin_free_len}`, `flexbuffers::{parse_root, element, validate, encode_into}`,
`keys::normalize_flow_id_into`, `crc32c::{append, parse}`,
`hex::{encode_into, decode_lower_into}`, and `json0::{literal_offset,
is_json_number, base64_*_into}`). The allocating public API wraps
these cores.

Environment: Kani 0.68.0, CBMC 6.11.0, Rust 1.99.1. Every harness ran alone
through `scripts/kani-all.sh` with `timeout 900` and `ulimit -v 16000000`
(16 GB). **Time** is wall clock, including compilation. **Peak** is the
maximum RSS reported by `/usr/bin/time`. "Bytes ≤ N" means a symbolic byte
array of length N with a symbolic length 0..=N; every byte value is covered.

## Results (kit as committed; all 28 harnesses PASS, 2026-12-01)

`envbuf_trailing_margin_any_content` replaced the counter-margin harness on
2026-12-11, when servers stopped writing counter margins; it was run alone then.

Other work shared the CPUs during this run, so times are upper bounds; the
room's own run proved `envbuf_validate_feed_no_panic` in 288 s and
`envbuf_nested_shell` in 383 s.

| Harness | Property | Bound | Result | Time | Peak |
| --- | --- | --- | --- | --- | --- |
| `lex_decode_no_panic` | `parse`/`decode_i128` never panic | bytes ≤ 10 | PASS | 12.2 s | 0.30 GB |
| `lex_size_prefix_any_u64` | size prefix for any `u64` and sign: predicted length, correct alphabets | all `u64` × sign | PASS | 5.2 s | 0.31 GB |
| `lex_roundtrip_i64` | `decode(encode(v)) == v` | all `i64` | PASS | 75.8 s | 1.46 GB |
| `lex_roundtrip_i128` | `decode(encode(v)) == v` | all `i128` | PASS | 92.7 s | 1.47 GB |
| `lex_accepted_is_canonical` | any accepted string re-encodes to itself (noncanonical rejected) | bytes ≤ 8 | PASS | 67.2 s | 1.63 GB |
| `lex_parse_reencode_structural` | the same, width-independent: `encode_hex_into(parse(s)) == s` | bytes ≤ 12 | PASS | 11.8 s | 0.35 GB |
| `lex_order_i16` | `cmp(enc(a), enc(b)) == cmp(a, b)` | all `i16` pairs | PASS | 74.8 s | 1.51 GB |
| `d16_decode_no_panic` | `decode_i128` never panics | bytes ≤ 10 | PASS | 4.3 s | 0.26 GB |
| `d16_roundtrip_i128` | `decode(encode(v)) == v` | all `i128` | PASS | 71.4 s | 1.10 GB |
| `d16_accepted_is_canonical` | accepted strings re-encode to themselves | bytes ≤ 10 | PASS | 41.6 s | 1.14 GB |
| `envbuf_decode_no_panic` | framing decode, forward and backward, never panics (any declared length or power) | bytes ≤ 40 | PASS | 19.3 s | 0.39 GB |
| `envbuf_validate_feed_no_panic` | feed validation, including nested feeds, never panics | bytes ≤ 32 | PASS | 732.3 s | 7.43 GB |
| `envbuf_nested_shell` | a nested envelope is accepted iff its 16-byte symbolic inner feed is one valid envelope | 16 symbolic inner bytes | PASS | 620.9 s | 8.40 GB |
| `envbuf_roundtrip` | encode→decode returns format, power and message; length aligned; backward parse agrees | message ≤ 8, power ≤ 4, formats 000/101/110 | PASS | 28.7 s | 0.76 GB |
| `envbuf_accepted_is_canonical` | any accepted envelope equals the encoder's output for its fields (padding, footer, length canonical) | bytes ≤ 32 | PASS | 17.1 s | 0.54 GB |
| `envbuf_trailing_margin_any_content` | a trailing margin of any content trims back to the margin-free prefix | 8 symbolic margin bytes | PASS | 6.5 s | 0.32 GB |
| `fb_validate_no_panic` | extension validation never panics; accepted bigints have minimal magnitudes | bytes ≤ 10 | PASS | 565.0 s | 8.99 GB |
| `fb_roundtrip` | `x`/`~` minimal magnitudes and ASCII `$` names round-trip through encode/validate | payload ≤ 4 | PASS | 257.1 s | 5.06 GB |
| `fb_minimal_is_canonical` | an accepted extension no longer than its minimal encoding is that encoding | bytes ≤ 7 | PASS | 391.1 s | 5.15 GB |
| `flow_normalize` | never panics; accepted ids keep their length, become lowercase, and normalize idempotently | bytes ≤ 8 | PASS | 4.9 s | 0.32 GB |
| `crc32c_table_matches_bitwise` | table CRC equals the bitwise definition for any seed; split/append is associative | bytes ≤ 4, any seed and split | PASS | 76.8 s | 0.36 GB |
| `crc32c_hex_canonical` | checksum text round-trips; accepted text is exactly its value's spelling | all `u32`; text ≤ 9 | PASS | 4.8 s | 0.27 GB |
| `hex_canonical` | the hex core behind SHA-384 digests round-trips; accepted text re-encodes to itself | bytes ≤ 6, text ≤ 12 | PASS | 7.4 s | 0.26 GB |
| `json0_literal_round_trip` | spelling any literal (leading `0` doubled) and reading it back yields the same text | text ≤ 4 | PASS | 3.2 s | 0.26 GB |
| `json0_classification_total` | every string is exactly one of: literal, escaped literal, tagged value, or the rejected lone "0" | text ≤ 4 | PASS | 2.8 s | 0.26 GB |
| `json0_base64_roundtrip` | base64 and base64url: decode(encode(bytes)) == bytes | bytes ≤ 5, either alphabet | PASS | 18.9 s | 0.35 GB |
| `json0_number_grammar_no_panic` | JSON number grammar check never panics | bytes ≤ 8 | PASS | 3.9 s | 0.26 GB |
| `json0_base64_canonical` | base64/base64url decode never panics; accepted canonical text re-encodes to itself | text ≤ 8, either alphabet | PASS | 19.1 s | 0.35 GB |

The property tests in `cargo test` extend these bounds (arbitrary-precision
values, long inputs), and cross-check against the `sha2`, `crc32c` and
`flexbuffers` crates.

## What Kani found

No property violations were found: every failing run came from resource
limits. Those runs exposed shapes in the code that CBMC handles badly, and
the fixes changed production code:

1. **Recursive nested-feed validation exhausted memory.** In the first run,
   `envbuf_decode_no_panic` (bytes ≤ 40), `envbuf_validate_feed_no_panic`
   (bytes ≤ 32) and `envbuf_roundtrip` were all killed at about 15.9 GB. CBMC
   unwinds recursion to the harness's unwind bound, and each level inlines
   the padding loop. It even encoded the nested branch in `envbuf_roundtrip`,
   where the format was constrained to be non-nested. **Fix:**
   `validate_feed` is now iterative, with a fixed `[usize; 33]` stack
   (`MAX_NESTING = 32`, same limit and semantics), and `decode_envelope` is
   exposed as the framing-only core that `decode_one` wraps.
2. **Symbolic division in `envelope_len`.** `ceil(x / 2^p) * 2^p` with
   symbolic `p` produced a 64-bit divider circuit. Even after (1),
   `envbuf_decode_no_panic` still ran out of memory (14.9 GB). **Fix:**
   rounding up by a mask, `(x + 2^p − 1) & !(2^p − 1)`. The harness then
   passed in 15.7 s with 0.39 GB.
3. **Symbolic division and multiplication by the FlexBuffers element
   width.** At bytes ≤ 12, `fb_validate_no_panic` passed once in 803 s with
   13.9 GB, too close to both caps. Replacing `/ width` and `* width` with
   shifts by `width_code` cut `fb_roundtrip` from 6.6 to 5.1 GB. The 12-byte
   validation run then exceeded the 900 s timeout, so the **bound was reduced
   to 10 bytes** (587 s, 9.4 GB).
4. **Allocation in base64.** The original `json0_base64url_canonical`
   harness, which went through `Vec`/`String`, timed out at 900 s with only
   6 symbolic bytes. **Fix:** allocation-free `base64_encode_into` /
   `base64_decode_into` cores, which the public API now wraps. The new
   harness covers both alphabets at 8 bytes in 15 s.
5. **Script classification.** After running out of memory CBMC prints
   `VERIFICATION:- FAILED`, so the first version of `kani-all.sh` reported
   those runs as FAIL. The script now checks for out-of-memory first.

## Bounds settled on, and why

- Lexidecimal/Diffuse16 round trips cover the whole `i128` domain. The
  arbitrary-precision API shares `parse`/`encode_hex_into` with the `i128`
  path, so `lex_parse_reencode_structural` proves canonicity for any width
  up to a 12-byte string.
- EnvBuf: 40 bytes covers headers that declare every length and power. 32
  bytes is the smallest feed that can hold one nested envelope with one
  inner envelope.
- FlexBuffers: 10 bytes covers 1-, 2- and 4-byte element widths with short
  payloads and every root width that fits. Wider layouts are covered by
  property tests and the reference-crate interop tests.

## Changes on import into the codec kit

- `fb_validate_no_panic`, `fb_roundtrip`: the extension decoder bounds elements
  by the root slot and rejects fixed-length vectors.
- `json0_literal_round_trip`: new, proving the leading-`0` core.
- `sha384_abc_and_no_panic`: removed, since SHA-384 now comes from `sha2`.
- `fb_minimal_is_canonical`, `crc32c_hex_canonical`, `hex_canonical`,
  `json0_classification_total`, `json0_base64_roundtrip`: new. Each proves a
  property that an earlier room proved and this one did not, so the kit now
  covers the union of every room's properties (see `.docs/verification.md`).
  `hex` and `crc32c` gained allocation-free cores for them.
