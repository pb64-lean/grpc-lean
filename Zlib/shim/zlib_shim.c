/* FFI shim marshalling borrowed Lean ByteArrays to zlib gzip streams. */

#include <lean/lean.h>
#include <zlib.h>

#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* Lean runtime allocations either succeed or raise the runtime's fatal OOM.
   All recoverable native allocation failures below return none. */
static lean_obj_res some_bytes(const uint8_t *out, size_t len) {
    lean_object *bytes = lean_alloc_sarray(1, len, len);
    memcpy(lean_sarray_cptr(bytes), out, len);
    lean_object *some = lean_alloc_ctor(1, 1, 0);
    lean_ctor_set(some, 0, bytes);
    return some;
}

/* compress : @& ByteArray -> UInt32 -> Option ByteArray */
LEAN_EXPORT lean_obj_res grpc_zlib_gzip_compress(b_lean_obj_arg data,
                                                 uint32_t max_len) {
    size_t len = lean_sarray_size(data);
    if (len > UINT_MAX || max_len == 0) return lean_box(0);

    z_stream stream = {0};
    if (deflateInit2(&stream, Z_DEFAULT_COMPRESSION, Z_DEFLATED, 15 + 16, 8,
                     Z_DEFAULT_STRATEGY) != Z_OK) return lean_box(0);

    /* A single Z_FINISH suffices with deflateBound bytes. Anything larger
       than the caller's budget cannot be selected for transmission. */
    uLong bound = deflateBound(&stream, (uLong)len);
    uInt cap = bound < max_len ? (uInt)bound : max_len;
    uint8_t *out = (uint8_t *)malloc(cap);
    if (!out) {
        deflateEnd(&stream);
        return lean_box(0);
    }
    stream.next_in = lean_sarray_cptr(data);
    stream.avail_in = (uInt)len;
    stream.next_out = out;
    stream.avail_out = cap;
    int ret = deflate(&stream, Z_FINISH);
    size_t written = cap - stream.avail_out;
    int ended = deflateEnd(&stream);
    lean_object *result = ret == Z_STREAM_END && ended == Z_OK
        ? some_bytes(out, written) : lean_box(0);
    free(out);
    return result;
}

/* decompress : @& ByteArray -> UInt32 -> Option ByteArray */
LEAN_EXPORT lean_obj_res grpc_zlib_gzip_decompress(b_lean_obj_arg data,
                                                   uint32_t max_len) {
    size_t len = lean_sarray_size(data);
    if (len > UINT_MAX || len == 0) return lean_box(0);

    z_stream stream = {0};
    if (inflateInit2(&stream, 15 + 16) != Z_OK) return lean_box(0);
    stream.next_in = lean_sarray_cptr(data);
    stream.avail_in = (uInt)len;

    /* Keep one byte of headroom so an exact fit can consume the final
       checksum, including any subsequent empty members. */
    size_t limit = (size_t)max_len + 1;
    if (limit == 0) limit = SIZE_MAX;
    size_t cap = limit < 4096 ? limit : 4096;
    uint8_t *out = (uint8_t *)malloc(cap);
    size_t used = 0;
    int ok = 0;
    while (out) {
        if (used == cap) {
            if (cap == limit) break;
            cap = cap > limit / 2 ? limit : cap * 2;
            uint8_t *grown = (uint8_t *)realloc(out, cap);
            if (!grown) break;
            out = grown;
        }
        stream.next_out = out + used;
        stream.avail_out = (uInt)(cap - used);
        int ret = inflate(&stream, Z_NO_FLUSH);
        used = cap - stream.avail_out;
        if (used > max_len) break;
        if (ret == Z_STREAM_END) {
            if (stream.avail_in == 0) {
                ok = 1;
                break;
            }
            /* RFC 1952 permits concatenated members. Reset keeps next_in
               and avail_in. Gzip-only mode rejects any non-member suffix. */
            if (inflateReset(&stream) != Z_OK) break;
        } else if (ret != Z_OK) {
            break; /* includes Z_BUF_ERROR on truncated input */
        }
    }
    inflateEnd(&stream);
    lean_object *result = ok ? some_bytes(out, used) : lean_box(0);
    free(out);
    return result;
}
