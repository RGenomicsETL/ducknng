#include "ducknng_sql_shared.h"
#include "ducknng_util.h"
#include <mbedtls/sha256.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

DUCKDB_EXTENSION_EXTERN

#define DUCKNNG_VFS_STREAM_BUF_SIZE (4U * 1024U * 1024U)
#define DUCKNNG_VFS_MAX_READ_BYTES  (64U * 1024U * 1024U)

typedef struct ducknng_vfs_exec_state {
    duckdb_file_system fs;
} ducknng_vfs_exec_state;

static void ducknng_vfs_exec_state_destroy(void *ptr) {
    ducknng_vfs_exec_state *st = (ducknng_vfs_exec_state *)ptr;
    if (!st) return;
    if (st->fs) duckdb_destroy_file_system(&st->fs);
    duckdb_free(st);
}

static void ducknng_vfs_init_cb(duckdb_init_info info) {
    ducknng_vfs_exec_state *st = (ducknng_vfs_exec_state *)duckdb_malloc(sizeof(*st));
    duckdb_client_context client_ctx = NULL;
    if (!st) {
        duckdb_scalar_function_init_set_error(info, "ducknng: out of memory initializing VFS state");
        return;
    }
    memset(st, 0, sizeof(*st));
    duckdb_scalar_function_init_get_client_context(info, &client_ctx);
    if (!client_ctx) {
        duckdb_free(st);
        duckdb_scalar_function_init_set_error(info, "ducknng: missing DuckDB client context for VFS");
        return;
    }
    st->fs = duckdb_client_context_get_file_system(client_ctx);
    duckdb_destroy_client_context(&client_ctx);
    if (!st->fs) {
        duckdb_free(st);
        duckdb_scalar_function_init_set_error(info, "ducknng: failed to obtain DuckDB file system");
        return;
    }
    duckdb_scalar_function_init_set_state(info, st, ducknng_vfs_exec_state_destroy);
}

static void ducknng_vfs_hex_encode(const unsigned char digest[32], char out[65]) {
    static const char hex[] = "0123456789abcdef";
    int i;
    for (i = 0; i < 32; i++) {
        out[i * 2] = hex[(digest[i] >> 4) & 0x0F];
        out[i * 2 + 1] = hex[digest[i] & 0x0F];
    }
    out[64] = '\0';
}

static void ducknng_vfs_set_fs_error(duckdb_function_info info, duckdb_file_system fs,
    const char *prefix) {
    duckdb_error_data err = duckdb_file_system_error_data(fs);
    char msg[512];
    if (err && duckdb_error_data_has_error(err)) {
        const char *detail = duckdb_error_data_message(err);
        snprintf(msg, sizeof(msg), "%s: %s", prefix, detail ? detail : "VFS error");
    } else {
        snprintf(msg, sizeof(msg), "%s", prefix);
    }
    if (err) duckdb_destroy_error_data(&err);
    duckdb_scalar_function_set_error(info, msg);
}

static void ducknng_vfs_set_fh_error(duckdb_function_info info, duckdb_file_handle fh,
    const char *prefix) {
    duckdb_error_data err = duckdb_file_handle_error_data(fh);
    char msg[512];
    if (err && duckdb_error_data_has_error(err)) {
        const char *detail = duckdb_error_data_message(err);
        snprintf(msg, sizeof(msg), "%s: %s", prefix, detail ? detail : "VFS handle error");
    } else {
        snprintf(msg, sizeof(msg), "%s", prefix);
    }
    if (err) duckdb_destroy_error_data(&err);
    duckdb_scalar_function_set_error(info, msg);
}

static int ducknng_vfs_open_file(duckdb_file_system fs, const char *path,
    int for_write, int append, duckdb_file_handle *out_fh) {
    duckdb_file_open_options opts = duckdb_create_file_open_options();
    duckdb_state st;
    *out_fh = NULL;
    if (!opts) return -1;
    if (!for_write) {
        duckdb_file_open_options_set_flag(opts, DUCKDB_FILE_FLAG_READ, true);
    } else {
        if (!append) {
            /* DuckDB C API lacks DUCKDB_FILE_FLAG_TRUNCATE; unlink local paths before creating. */
            if (ducknng_ascii_istarts_with(path, "file://")) {
                (void)remove(path + 7);
            } else if (!strstr(path, "://")) {
                (void)remove(path);
            }
        }
        duckdb_file_open_options_set_flag(opts, DUCKDB_FILE_FLAG_WRITE, true);
        duckdb_file_open_options_set_flag(opts, DUCKDB_FILE_FLAG_CREATE, true);
        if (append) {
            duckdb_file_open_options_set_flag(opts, DUCKDB_FILE_FLAG_APPEND, true);
        }
    }
    st = duckdb_file_system_open(fs, path, opts, out_fh);
    duckdb_destroy_file_open_options(&opts);
    return (st == DuckDBSuccess && *out_fh != NULL) ? 0 : -1;
}

static int ducknng_vfs_write_all(duckdb_file_handle fh, const uint8_t *buf, size_t len) {
    size_t written = 0;
    while (written < len) {
        int64_t n = duckdb_file_handle_write(fh, buf + written, (int64_t)(len - written));
        if (n <= 0) return -1;
        written += (size_t)n;
    }
    return 0;
}

static void ducknng_vfs_size_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    ducknng_vfs_exec_state *st = (ducknng_vfs_exec_state *)duckdb_scalar_function_get_state(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;
    int64_t *out = (int64_t *)duckdb_vector_get_data(output);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    if (!st || !st->fs) {
        duckdb_scalar_function_set_error(info, "ducknng: VFS state unavailable");
        return;
    }
    for (row = 0; row < count; row++) {
        duckdb_file_handle fh = NULL;
        char *path;
        if (arg_is_null(duckdb_data_chunk_get_vector(input, 0), row)) {
            set_null(output, row);
            continue;
        }
        path = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        if (!path || !path[0]) {
            if (path) duckdb_free(path);
            set_null(output, row);
            continue;
        }
        if (ducknng_vfs_open_file(st->fs, path, 0, 0, &fh) != 0) {
            duckdb_free(path);
            set_null(output, row);
            continue;
        }
        {
            int64_t sz = duckdb_file_handle_size(fh);
            if (sz < 0) set_null(output, row);
            else out[row] = sz;
        }
        duckdb_file_handle_close(fh);
        duckdb_destroy_file_handle(&fh);
        duckdb_free(path);
    }
}

static void ducknng_vfs_sha256_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    ducknng_vfs_exec_state *st = (ducknng_vfs_exec_state *)duckdb_scalar_function_get_state(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;
    duckdb_vector bytes_vec = duckdb_struct_vector_get_child(output, 0);
    duckdb_vector sha_vec = duckdb_struct_vector_get_child(output, 1);
    int64_t *bytes_out = (int64_t *)duckdb_vector_get_data(bytes_vec);
    uint8_t *buf;

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    if (!st || !st->fs) {
        duckdb_scalar_function_set_error(info, "ducknng: VFS state unavailable");
        return;
    }
    buf = (uint8_t *)duckdb_malloc(DUCKNNG_VFS_STREAM_BUF_SIZE);
    if (!buf) {
        duckdb_scalar_function_set_error(info, "ducknng: out of memory allocating VFS buffer");
        return;
    }
    for (row = 0; row < count; row++) {
        char *path;
        duckdb_file_handle fh = NULL;
        mbedtls_sha256_context sha;
        unsigned char digest[32];
        char hex[65];
        int64_t total = 0;

        if (arg_is_null(duckdb_data_chunk_get_vector(input, 0), row)) {
            set_null(output, row);
            continue;
        }
        path = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        if (!path || !path[0]) {
            if (path) duckdb_free(path);
            duckdb_free(buf);
            duckdb_scalar_function_set_error(info, "ducknng: VFS path must be nonempty");
            return;
        }
        if (ducknng_vfs_open_file(st->fs, path, 0, 0, &fh) != 0) {
            duckdb_free(path);
            duckdb_free(buf);
            ducknng_vfs_set_fs_error(info, st->fs, "ducknng: failed to open VFS path for sha256");
            return;
        }
        mbedtls_sha256_init(&sha);
        if (mbedtls_sha256_starts(&sha, 0) != 0) {
            mbedtls_sha256_free(&sha);
            duckdb_file_handle_close(fh);
            duckdb_destroy_file_handle(&fh);
            duckdb_free(path);
            duckdb_free(buf);
            duckdb_scalar_function_set_error(info, "ducknng: SHA-256 init failed");
            return;
        }
        for (;;) {
            int64_t n = duckdb_file_handle_read(fh, buf, (int64_t)DUCKNNG_VFS_STREAM_BUF_SIZE);
            if (n < 0) {
                mbedtls_sha256_free(&sha);
                ducknng_vfs_set_fh_error(info, fh, "ducknng: VFS read failed during sha256");
                duckdb_file_handle_close(fh);
                duckdb_destroy_file_handle(&fh);
                duckdb_free(path);
                duckdb_free(buf);
                return;
            }
            if (n == 0) break;
            if (mbedtls_sha256_update(&sha, buf, (size_t)n) != 0) {
                mbedtls_sha256_free(&sha);
                duckdb_file_handle_close(fh);
                duckdb_destroy_file_handle(&fh);
                duckdb_free(path);
                duckdb_free(buf);
                duckdb_scalar_function_set_error(info, "ducknng: SHA-256 update failed");
                return;
            }
            total += n;
        }
        mbedtls_sha256_finish(&sha, digest);
        mbedtls_sha256_free(&sha);
        duckdb_file_handle_close(fh);
        duckdb_destroy_file_handle(&fh);
        duckdb_free(path);

        ducknng_vfs_hex_encode(digest, hex);
        bytes_out[row] = total;
        duckdb_vector_assign_string_element_len(sha_vec, row, hex, 64);
    }
    duckdb_free(buf);
}

static void ducknng_vfs_copy_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    ducknng_vfs_exec_state *st = (ducknng_vfs_exec_state *)duckdb_scalar_function_get_state(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;
    duckdb_vector bytes_vec = duckdb_struct_vector_get_child(output, 0);
    duckdb_vector sha_vec = duckdb_struct_vector_get_child(output, 1);
    int64_t *bytes_out = (int64_t *)duckdb_vector_get_data(bytes_vec);
    uint8_t *buf;

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    if (!st || !st->fs) {
        duckdb_scalar_function_set_error(info, "ducknng: VFS state unavailable");
        return;
    }
    buf = (uint8_t *)duckdb_malloc(DUCKNNG_VFS_STREAM_BUF_SIZE);
    if (!buf) {
        duckdb_scalar_function_set_error(info, "ducknng: out of memory allocating VFS buffer");
        return;
    }
    for (row = 0; row < count; row++) {
        duckdb_vector v0 = duckdb_data_chunk_get_vector(input, 0);
        duckdb_vector v1 = duckdb_data_chunk_get_vector(input, 1);
        char *src = NULL;
        char *dst = NULL;
        duckdb_file_handle src_fh = NULL;
        duckdb_file_handle dst_fh = NULL;
        mbedtls_sha256_context sha;
        unsigned char digest[32];
        char hex[65];
        int64_t total = 0;

        if (arg_is_null(v0, row) || arg_is_null(v1, row)) {
            duckdb_free(buf);
            duckdb_scalar_function_set_error(info, "ducknng: VFS copy requires nonempty src and dst paths");
            return;
        }
        src = arg_varchar_dup(v0, row);
        dst = arg_varchar_dup(v1, row);

        if (!src || !src[0] || !dst || !dst[0]) {
            if (src) duckdb_free(src);
            if (dst) duckdb_free(dst);
            duckdb_free(buf);
            duckdb_scalar_function_set_error(info, "ducknng: VFS copy requires nonempty src and dst paths");
            return;
        }
        if (ducknng_vfs_open_file(st->fs, src, 0, 0, &src_fh) != 0) {
            duckdb_free(src);
            duckdb_free(dst);
            duckdb_free(buf);
            ducknng_vfs_set_fs_error(info, st->fs, "ducknng: failed to open VFS source path");
            return;
        }
        if (ducknng_vfs_open_file(st->fs, dst, 1, 0, &dst_fh) != 0) {
            duckdb_file_handle_close(src_fh);
            duckdb_destroy_file_handle(&src_fh);
            duckdb_free(src);
            duckdb_free(dst);
            duckdb_free(buf);
            ducknng_vfs_set_fs_error(info, st->fs, "ducknng: failed to open VFS destination path");
            return;
        }
        mbedtls_sha256_init(&sha);
        if (mbedtls_sha256_starts(&sha, 0) != 0) {
            mbedtls_sha256_free(&sha);
            duckdb_file_handle_close(src_fh);
            duckdb_destroy_file_handle(&src_fh);
            duckdb_file_handle_close(dst_fh);
            duckdb_destroy_file_handle(&dst_fh);
            duckdb_free(src);
            duckdb_free(dst);
            duckdb_free(buf);
            duckdb_scalar_function_set_error(info, "ducknng: SHA-256 init failed");
            return;
        }
        for (;;) {
            int64_t n = duckdb_file_handle_read(src_fh, buf, (int64_t)DUCKNNG_VFS_STREAM_BUF_SIZE);
            if (n < 0) {
                mbedtls_sha256_free(&sha);
                ducknng_vfs_set_fh_error(info, src_fh, "ducknng: VFS read failed during copy");
                duckdb_file_handle_close(src_fh);
                duckdb_destroy_file_handle(&src_fh);
                duckdb_file_handle_close(dst_fh);
                duckdb_destroy_file_handle(&dst_fh);
                duckdb_free(src);
                duckdb_free(dst);
                duckdb_free(buf);
                return;
            }
            if (n == 0) break;
            if (mbedtls_sha256_update(&sha, buf, (size_t)n) != 0 ||
                ducknng_vfs_write_all(dst_fh, buf, (size_t)n) != 0) {
                mbedtls_sha256_free(&sha);
                ducknng_vfs_set_fh_error(info, dst_fh, "ducknng: VFS write failed during copy");
                duckdb_file_handle_close(src_fh);
                duckdb_destroy_file_handle(&src_fh);
                duckdb_file_handle_close(dst_fh);
                duckdb_destroy_file_handle(&dst_fh);
                duckdb_free(src);
                duckdb_free(dst);
                duckdb_free(buf);
                return;
            }
            total += n;
        }
        mbedtls_sha256_finish(&sha, digest);
        mbedtls_sha256_free(&sha);
        if (duckdb_file_handle_close(dst_fh) != DuckDBSuccess) {
            ducknng_vfs_set_fh_error(info, dst_fh, "ducknng: VFS close failed on destination");
            duckdb_destroy_file_handle(&dst_fh);
            duckdb_file_handle_close(src_fh);
            duckdb_destroy_file_handle(&src_fh);
            duckdb_free(src);
            duckdb_free(dst);
            duckdb_free(buf);
            return;
        }
        duckdb_destroy_file_handle(&dst_fh);
        duckdb_file_handle_close(src_fh);
        duckdb_destroy_file_handle(&src_fh);
        duckdb_free(src);
        duckdb_free(dst);

        ducknng_vfs_hex_encode(digest, hex);
        bytes_out[row] = total;
        duckdb_vector_assign_string_element_len(sha_vec, row, hex, 64);
    }
    duckdb_free(buf);
}

static void ducknng_vfs_read_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    ducknng_vfs_exec_state *st = (ducknng_vfs_exec_state *)duckdb_scalar_function_get_state(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    if (!st || !st->fs) {
        duckdb_scalar_function_set_error(info, "ducknng: VFS state unavailable");
        return;
    }
    for (row = 0; row < count; row++) {
        duckdb_vector v0 = duckdb_data_chunk_get_vector(input, 0);
        duckdb_vector v1 = duckdb_data_chunk_get_vector(input, 1);
        duckdb_vector v2 = duckdb_data_chunk_get_vector(input, 2);
        char *path = NULL;
        int64_t offset;
        int64_t req_len;
        duckdb_file_handle fh = NULL;
        uint8_t *buf = NULL;
        size_t got = 0;

        if (arg_is_null(v0, row) || arg_is_null(v1, row) || arg_is_null(v2, row)) {
            set_null(output, row);
            continue;
        }
        path = arg_varchar_dup(v0, row);
        offset = ((int64_t *)duckdb_vector_get_data(v1))[row];
        req_len = ((int64_t *)duckdb_vector_get_data(v2))[row];

        if (!path || !path[0] || offset < 0 || req_len < 0 ||
            (uint64_t)req_len > DUCKNNG_VFS_MAX_READ_BYTES) {
            if (path) duckdb_free(path);
            duckdb_scalar_function_set_error(info,
                "ducknng: VFS read requires nonempty path, offset >= 0, and 0 <= length <= 64 MiB");
            return;
        }
        if (ducknng_vfs_open_file(st->fs, path, 0, 0, &fh) != 0) {
            duckdb_free(path);
            ducknng_vfs_set_fs_error(info, st->fs, "ducknng: failed to open VFS path for read");
            return;
        }
        if (offset > 0 && duckdb_file_handle_seek(fh, offset) != DuckDBSuccess) {
            ducknng_vfs_set_fh_error(info, fh, "ducknng: VFS seek failed");
            duckdb_file_handle_close(fh);
            duckdb_destroy_file_handle(&fh);
            duckdb_free(path);
            return;
        }
        if (req_len > 0) {
            buf = (uint8_t *)duckdb_malloc((size_t)req_len);
            if (!buf) {
                duckdb_file_handle_close(fh);
                duckdb_destroy_file_handle(&fh);
                duckdb_free(path);
                duckdb_scalar_function_set_error(info, "ducknng: out of memory in VFS read");
                return;
            }
            while (got < (size_t)req_len) {
                int64_t n = duckdb_file_handle_read(fh, buf + got, (int64_t)((size_t)req_len - got));
                if (n < 0) {
                    ducknng_vfs_set_fh_error(info, fh, "ducknng: VFS read failed");
                    duckdb_free(buf);
                    duckdb_file_handle_close(fh);
                    duckdb_destroy_file_handle(&fh);
                    duckdb_free(path);
                    return;
                }
                if (n == 0) break;
                got += (size_t)n;
            }
        }
        duckdb_file_handle_close(fh);
        duckdb_destroy_file_handle(&fh);
        duckdb_free(path);
        assign_blob(output, row, buf ? buf : (const uint8_t *)"", (idx_t)got);
        if (buf) duckdb_free(buf);
    }
}

static void ducknng_vfs_write_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    ducknng_vfs_exec_state *st = (ducknng_vfs_exec_state *)duckdb_scalar_function_get_state(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    int64_t *out = (int64_t *)duckdb_vector_get_data(output);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    if (!st || !st->fs) {
        duckdb_scalar_function_set_error(info, "ducknng: VFS state unavailable");
        return;
    }
    for (row = 0; row < count; row++) {
        duckdb_vector v0 = duckdb_data_chunk_get_vector(input, 0);
        duckdb_vector v1 = duckdb_data_chunk_get_vector(input, 1);
        char *path = NULL;
        idx_t blob_len = 0;
        uint8_t *blob = NULL;
        bool append = (ncols >= 3) ? arg_bool(duckdb_data_chunk_get_vector(input, 2), row, false) : false;
        duckdb_file_handle fh = NULL;

        if (arg_is_null(v0, row) || arg_is_null(v1, row)) {
            duckdb_scalar_function_set_error(info, "ducknng: VFS write requires non-null path and blob");
            return;
        }
        path = arg_varchar_dup(v0, row);
        blob = arg_blob_dup(v1, row, &blob_len);
        if (!path || !path[0] || (!blob && blob_len > 0)) {
            if (path) duckdb_free(path);
            if (blob) duckdb_free(blob);
            duckdb_scalar_function_set_error(info, "ducknng: VFS write requires nonempty path and valid blob");
            return;
        }
        if (ducknng_vfs_open_file(st->fs, path, 1, append ? 1 : 0, &fh) != 0) {
            duckdb_free(path);
            if (blob) duckdb_free(blob);
            ducknng_vfs_set_fs_error(info, st->fs, "ducknng: failed to open VFS path for write");
            return;
        }
        if (blob_len > 0 && ducknng_vfs_write_all(fh, blob, (size_t)blob_len) != 0) {
            ducknng_vfs_set_fh_error(info, fh, "ducknng: VFS write failed");
            duckdb_file_handle_close(fh);
            duckdb_destroy_file_handle(&fh);
            duckdb_free(path);
            if (blob) duckdb_free(blob);
            return;
        }
        if (duckdb_file_handle_close(fh) != DuckDBSuccess) {
            ducknng_vfs_set_fh_error(info, fh, "ducknng: VFS close failed after write");
            duckdb_destroy_file_handle(&fh);
            duckdb_free(path);
            if (blob) duckdb_free(blob);
            return;
        }
        duckdb_destroy_file_handle(&fh);
        duckdb_free(path);
        if (blob) duckdb_free(blob);
        out[row] = (int64_t)blob_len;
    }
}

static int register_vfs_scalar(duckdb_connection con, const char *name, idx_t nparams,
    duckdb_scalar_function_t fn, ducknng_sql_context *ctx,
    duckdb_logical_type *param_types, duckdb_logical_type ret_type) {
    duckdb_scalar_function f = duckdb_create_scalar_function();
    idx_t i;
    if (!f) return 0;
    duckdb_scalar_function_set_name(f, name);
    for (i = 0; i < nparams; i++) duckdb_scalar_function_add_parameter(f, param_types[i]);
    duckdb_scalar_function_set_return_type(f, ret_type);
    duckdb_scalar_function_set_function(f, fn);
    duckdb_scalar_function_set_bind(f, ducknng_sql_connection_bind_cb);
    duckdb_scalar_function_set_init(f, ducknng_vfs_init_cb);
    duckdb_scalar_function_set_special_handling(f);
    duckdb_scalar_function_set_volatile(f);
    if (!ducknng_set_scalar_sql_context(f, ctx)) {
        duckdb_destroy_scalar_function(&f);
        return 0;
    }
    if (duckdb_register_scalar_function(con, f) == DuckDBError) {
        duckdb_destroy_scalar_function(&f);
        return 0;
    }
    duckdb_destroy_scalar_function(&f);
    return 1;
}

static duckdb_logical_type make_vfs_hash_struct_type(void) {
    duckdb_logical_type members[2];
    const char *names[2] = {"bytes", "sha256"};
    duckdb_logical_type st;
    members[0] = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
    members[1] = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    st = duckdb_create_struct_type(members, names, 2);
    duckdb_destroy_logical_type(&members[0]);
    duckdb_destroy_logical_type(&members[1]);
    return st;
}

int ducknng_register_sql_vfs(duckdb_connection con, ducknng_sql_context *ctx) {
    duckdb_logical_type t_varchar = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    duckdb_logical_type t_bigint = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
    duckdb_logical_type t_blob = duckdb_create_logical_type(DUCKDB_TYPE_BLOB);
    duckdb_logical_type t_bool = duckdb_create_logical_type(DUCKDB_TYPE_BOOLEAN);
    duckdb_logical_type t_hash_struct = make_vfs_hash_struct_type();
    int ok = 1;

    {
        duckdb_logical_type p[1] = {t_varchar};
        if (ok) ok = register_vfs_scalar(con, "ducknng_vfs_size", 1, ducknng_vfs_size_scalar, ctx, p, t_bigint);
        if (ok) ok = register_vfs_scalar(con, "ducknng_vfs_sha256", 1, ducknng_vfs_sha256_scalar, ctx, p, t_hash_struct);
    }
    {
        duckdb_logical_type p[2] = {t_varchar, t_varchar};
        if (ok) ok = register_vfs_scalar(con, "ducknng_vfs_copy", 2, ducknng_vfs_copy_scalar, ctx, p, t_hash_struct);
    }
    {
        duckdb_logical_type p[3] = {t_varchar, t_bigint, t_bigint};
        if (ok) ok = register_vfs_scalar(con, "ducknng_vfs_read", 3, ducknng_vfs_read_scalar, ctx, p, t_blob);
    }
    {
        duckdb_logical_type p2[2] = {t_varchar, t_blob};
        duckdb_logical_type p3[3] = {t_varchar, t_blob, t_bool};
        /* Register overloaded ducknng_vfs_write(path, data) and (path, data, append) via scalar function set */
        duckdb_scalar_function_set set = duckdb_create_scalar_function_set("ducknng_vfs_write");
        if (!set) {
            ok = 0;
        } else {
            idx_t k;
            for (k = 0; k < 2 && ok; k++) {
                duckdb_scalar_function f = duckdb_create_scalar_function();
                idx_t n = (k == 0) ? 2 : 3;
                duckdb_logical_type *pt = (k == 0) ? p2 : p3;
                idx_t j;
                if (!f) { ok = 0; break; }
                duckdb_scalar_function_set_name(f, "ducknng_vfs_write");
                for (j = 0; j < n; j++) duckdb_scalar_function_add_parameter(f, pt[j]);
                duckdb_scalar_function_set_return_type(f, t_bigint);
                duckdb_scalar_function_set_function(f, ducknng_vfs_write_scalar);
                duckdb_scalar_function_set_bind(f, ducknng_sql_connection_bind_cb);
                duckdb_scalar_function_set_init(f, ducknng_vfs_init_cb);
                duckdb_scalar_function_set_special_handling(f);
                duckdb_scalar_function_set_volatile(f);
                if (!ducknng_set_scalar_sql_context(f, ctx) ||
                    duckdb_add_scalar_function_to_set(set, f) == DuckDBError) {
                    ok = 0;
                }
                duckdb_destroy_scalar_function(&f);
            }
            if (ok && duckdb_register_scalar_function_set(con, set) == DuckDBError) ok = 0;
            duckdb_destroy_scalar_function_set(&set);
        }
    }

    duckdb_destroy_logical_type(&t_varchar);
    duckdb_destroy_logical_type(&t_bigint);
    duckdb_destroy_logical_type(&t_blob);
    duckdb_destroy_logical_type(&t_bool);
    duckdb_destroy_logical_type(&t_hash_struct);
    return ok;
}
