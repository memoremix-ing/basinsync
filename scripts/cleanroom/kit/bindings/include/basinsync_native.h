/* C ABI of the basinsync binding kit (native/src/lib.rs). See BINDINGS.md.
 *
 * Inputs are (pointer, length) pairs; NULL with length 0 is empty. Fallible
 * functions return 0 on success and 1 on failure; variable-length results
 * and failure messages are written to a bsn_buf that the caller releases
 * with bsn_free(buf.ptr, buf.len). Integers that may exceed 64 bits travel
 * as canonical decimal text. No function unwinds into the caller. */
#ifndef BASINSYNC_NATIVE_H
#define BASINSYNC_NATIVE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct bsn_buf {
  uint8_t *ptr;
  size_t len;
} bsn_buf;

typedef struct bsn_envelope {
  uint64_t offset;         /* header offset in the feed */
  uint64_t len;            /* whole envelope, framing and padding included */
  uint64_t message_offset; /* message offset in the feed */
  uint64_t message_len;    /* message length, padding excluded */
  uint8_t format;          /* 0-7 */
  uint8_t alignment_power; /* 0-31 */
} bsn_envelope;

/* Value kinds for FlexBuffers extensions and JSON0. */
enum {
  BSN_KIND_TEXT = 0,
  BSN_KIND_BIGINT = 1, /* decimal text */
  BSN_KIND_BYTES = 2,
  BSN_KIND_WELL_KNOWN_SYMBOL = 3,
  BSN_KIND_GLOBAL_SYMBOL = 4,
};

void bsn_free(uint8_t *ptr, size_t len);
/* {"kit": "...", "turso": null}; turso names the delta version once a Turso bridge lands */
int32_t bsn_version(bsn_buf *out);

/* One JSON request in, one JSON response out: the ORACLE-INTERFACE.md
 * operations plus the keys.* operations in BINDINGS.md. Always returns 0. */
int32_t bsn_call(const uint8_t *request, size_t len, bsn_buf *out);

/* Numbers and keys (decimal text in or out). */
int32_t bsn_lexidecimal_encode(const uint8_t *decimal, size_t len, bsn_buf *out);
int32_t bsn_lexidecimal_decode(const uint8_t *text, size_t len, bsn_buf *out);
int32_t bsn_lexidecimal_size_prefix(uint64_t size, bool negative, bsn_buf *out);
int32_t bsn_diffuse16_encode(const uint8_t *decimal, size_t len, bsn_buf *out);
int32_t bsn_diffuse16_decode(const uint8_t *text, size_t len, bsn_buf *out);
int32_t bsn_timeline_key(const uint8_t *decimal, size_t len, bsn_buf *out);
int32_t bsn_timeline_milestone(const uint8_t *key, size_t len, bsn_buf *out);
int32_t bsn_flow_normalize(const uint8_t *id, size_t len, bsn_buf *out);

/* EnvBuf. Margins are 24 bytes. */
int32_t bsn_envbuf_encode(uint8_t format, uint8_t alignment_power, const uint8_t *message,
                          size_t len, bsn_buf *out);
int32_t bsn_envbuf_envelope_len(uint64_t message_len, uint8_t alignment_power, uint64_t *out,
                                bsn_buf *err);
int32_t bsn_envbuf_parse_at(const uint8_t *feed, size_t len, uint64_t offset, bsn_envelope *env,
                            bsn_buf *err);
int32_t bsn_envbuf_parse_ending_at(const uint8_t *feed, size_t len, uint64_t end,
                                   bsn_envelope *env, bsn_buf *err);
int32_t bsn_envbuf_decode_one(const uint8_t *wire, size_t len, bsn_envelope *env, bsn_buf *err);
int32_t bsn_envbuf_validate_feed(const uint8_t *feed, size_t len, uint64_t *count, bsn_buf *err);
int32_t bsn_envbuf_margin_free_len(const uint8_t *feed, size_t len, uint64_t *out, bsn_buf *err);
void bsn_envbuf_counter_margin(uint64_t counter, uint8_t out[24]);
int32_t bsn_envbuf_standalone_margin(uint8_t counter, uint8_t out[24], bsn_buf *err);
int32_t bsn_envbuf_counter_margin_value(const uint8_t *wire, size_t len, uint64_t *out,
                                        bsn_buf *err);
int32_t bsn_envbuf_standalone_margin_value(const uint8_t *wire, size_t len, uint8_t *out,
                                           bsn_buf *err);
int32_t bsn_envbuf_bump_counter_margin(uint8_t *feed, size_t len, uint64_t *out, bsn_buf *err);

/* FlexBuffers extensions and layout; JSON0 string values. */
int32_t bsn_flexbuffers_check_layout(const uint8_t *doc, size_t len, bsn_buf *err);
int32_t bsn_flexbuffers_encode_extension(uint8_t kind, const uint8_t *value, size_t len,
                                         bsn_buf *out);
int32_t bsn_flexbuffers_decode_extension(const uint8_t *wire, size_t len, uint8_t *kind,
                                         bsn_buf *out);
int32_t bsn_json0_encode(uint8_t kind, const uint8_t *value, size_t len, bsn_buf *out);
int32_t bsn_json0_decode(const uint8_t *wire, size_t len, uint8_t *kind, bsn_buf *out);

/* Checksums. */
uint32_t bsn_crc32c_append(uint32_t crc, const uint8_t *data, size_t len);
void bsn_sha384(const uint8_t *data, size_t len, uint8_t out[48]);

#ifdef __cplusplus
}
#endif
#endif
