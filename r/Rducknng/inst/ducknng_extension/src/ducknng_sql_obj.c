#include "ducknng_sql_shared.h"
#include "ducknng_http_compat.h"
#include "ducknng_util.h"
#include <mbedtls/md.h>
#include <mbedtls/platform_util.h>
#include <mbedtls/sha256.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>

#ifdef _WIN32
#include <direct.h>
#include <io.h>
#include <windows.h>
#elif defined(__EMSCRIPTEN__)
#include <unistd.h>
#else
#include <dirent.h>
#include <sys/file.h>
#include <unistd.h>
#endif

DUCKDB_EXTENSION_EXTERN

#define DUCKNNG_OBJ_STREAM_BUF    (4U * 1024U * 1024U)
#define DUCKNNG_OBJ_S3_PART_SIZE  (16U * 1024U * 1024U)
#define DUCKNNG_OBJ_S3_SINGLE_MAX (32U * 1024U * 1024U)
#define DUCKNNG_OBJ_MAX_GET_BYTES (64U * 1024U * 1024U)

/* ---- Small helpers ---- */

static void obj_hex_encode(const unsigned char *in, size_t len, char *out) {
    static const char hex[] = "0123456789abcdef";
    size_t i;
    for (i = 0; i < len; i++) {
        out[i * 2] = hex[(in[i] >> 4) & 0x0F];
        out[i * 2 + 1] = hex[in[i] & 0x0F];
    }
    out[len * 2] = '\0';
}

static void obj_sha256_bytes(const uint8_t *data, size_t len, char hex[65]) {
    unsigned char digest[32];
    mbedtls_sha256_context ctx;
    mbedtls_sha256_init(&ctx);
    mbedtls_sha256_starts(&ctx, 0);
    if (len > 0 && data) mbedtls_sha256_update(&ctx, data, len);
    mbedtls_sha256_finish(&ctx, digest);
    mbedtls_sha256_free(&ctx);
    obj_hex_encode(digest, 32, hex);
}

static int obj_hmac_sha256(const unsigned char *key, size_t key_len,
    const unsigned char *msg, size_t msg_len, unsigned char out[32]) {
    const mbedtls_md_info_t *md = mbedtls_md_info_from_type(MBEDTLS_MD_SHA256);
    if (!md) return -1;
    return mbedtls_md_hmac(md, key, key_len, msg, msg_len, out) == 0 ? 0 : -1;
}

static int obj_validate_key(const char *key, char **errmsg) {
    const char *p;
    size_t len;
    if (!key || !key[0]) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: object key must be nonempty");
        return -1;
    }
    len = strlen(key);
    if (key[0] == '/' || key[0] == '\\' || key[len - 1] == '/') {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: object key must be relative and not end with '/'");
        return -1;
    }
    for (p = key; *p; p++) {
        unsigned char c = (unsigned char)*p;
        if (c < 0x20 || c == '\\' || c == ':') {
            if (errmsg) *errmsg = ducknng_strdup("ducknng: object key contains invalid characters");
            return -1;
        }
        if (p[0] == '.' && p[1] == '.' &&
            (p == key || p[-1] == '/') && (p[2] == '\0' || p[2] == '/')) {
            if (errmsg) *errmsg = ducknng_strdup("ducknng: object key cannot contain '..' segments");
            return -1;
        }
    }
    return 0;
}

static int obj_validate_prefix(const char *prefix, char **errmsg) {
    const char *p;
    if (!prefix || !prefix[0]) return 0;
    if (prefix[0] == '/' || prefix[0] == '\\') {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: object prefix must be relative");
        return -1;
    }
    for (p = prefix; *p; p++) {
        unsigned char c = (unsigned char)*p;
        if (c < 0x20 || c == '\\') {
            if (errmsg) *errmsg = ducknng_strdup("ducknng: object prefix contains invalid characters");
            return -1;
        }
        if (p[0] == '.' && p[1] == '.' &&
            (p == prefix || p[-1] == '/') && (p[2] == '\0' || p[2] == '/')) {
            if (errmsg) *errmsg = ducknng_strdup("ducknng: object prefix cannot contain '..' segments");
            return -1;
        }
    }
    return 0;
}

static int obj_mkdir_p(const char *dir) {
    char *copy;
    char *p;
    size_t len;
    if (!dir || !dir[0]) return 0;
    copy = ducknng_strdup(dir);
    if (!copy) return -1;
    len = strlen(copy);
    while (len > 1 && (copy[len - 1] == '/' || copy[len - 1] == '\\')) copy[--len] = '\0';
    for (p = copy + 1; *p; p++) {
        if (*p == '/' || *p == '\\') {
            char saved = *p;
            *p = '\0';
#ifdef _WIN32
            (void)_mkdir(copy);
#else
            (void)mkdir(copy, 0755);
#endif
            *p = saved;
        }
    }
#ifdef _WIN32
    if (_mkdir(copy) != 0 && errno != EEXIST) {
        struct _stat st;
        if (_stat(copy, &st) != 0 || !(st.st_mode & _S_IFDIR)) { duckdb_free(copy); return -1; }
    }
#else
    if (mkdir(copy, 0755) != 0 && errno != EEXIST) {
        struct stat st;
        if (stat(copy, &st) != 0 || !S_ISDIR(st.st_mode)) { duckdb_free(copy); return -1; }
    }
#endif
    duckdb_free(copy);
    return 0;
}

static int obj_ensure_parent_dir(const char *path) {
    const char *slash = strrchr(path, '/');
    char *parent;
    int rc;
    if (!slash || slash == path) return 0;
    parent = (char *)duckdb_malloc((size_t)(slash - path) + 1);
    if (!parent) return -1;
    memcpy(parent, path, (size_t)(slash - path));
    parent[slash - path] = '\0';
    rc = obj_mkdir_p(parent);
    duckdb_free(parent);
    return rc;
}

/* ---- Dynamic string builder ---- */

typedef struct obj_sbuf {
    char *data;
    size_t len;
    size_t cap;
} obj_sbuf;

static void obj_sbuf_free(obj_sbuf *sb) {
    if (sb->data) duckdb_free(sb->data);
    sb->data = NULL;
    sb->len = 0;
    sb->cap = 0;
}

static int obj_sbuf_append_len(obj_sbuf *sb, const char *s, size_t n) {
    size_t need;
    if (n > SIZE_MAX - sb->len - 1) return -1;
    need = sb->len + n + 1;
    if (need > sb->cap) {
        size_t next_cap = sb->cap ? sb->cap : 256;
        char *grown;
        while (next_cap < need) {
            if (next_cap > SIZE_MAX / 2) { next_cap = need; break; }
            next_cap *= 2;
        }
        grown = (char *)duckdb_malloc(next_cap);
        if (!grown) return -1;
        if (sb->data && sb->len > 0) memcpy(grown, sb->data, sb->len);
        if (sb->data) duckdb_free(sb->data);
        sb->data = grown;
        sb->cap = next_cap;
    }
    if (n > 0) memcpy(sb->data + sb->len, s, n);
    sb->len += n;
    sb->data[sb->len] = '\0';
    return 0;
}

static int obj_sbuf_append(obj_sbuf *sb, const char *s) {
    return obj_sbuf_append_len(sb, s, strlen(s));
}

static int obj_sbuf_append_json_escaped(obj_sbuf *sb, const char *s) {
    const unsigned char *p = (const unsigned char *)s;
    if (obj_sbuf_append_len(sb, "\"", 1) != 0) return -1;
    while (*p) {
        if (*p == '"') { if (obj_sbuf_append_len(sb, "\\\"", 2) != 0) return -1; }
        else if (*p == '\\') { if (obj_sbuf_append_len(sb, "\\\\", 2) != 0) return -1; }
        else if (*p < 0x20) {
            char esc[8];
            snprintf(esc, sizeof(esc), "\\u%04x", (unsigned)*p);
            if (obj_sbuf_append(sb, esc) != 0) return -1;
        } else {
            if (obj_sbuf_append_len(sb, (const char *)p, 1) != 0) return -1;
        }
        p++;
    }
    return obj_sbuf_append_len(sb, "\"", 1);
}

static int obj_sbuf_append_uri_encoded(obj_sbuf *sb, const char *s, int encode_slash) {
    static const char hex[] = "0123456789ABCDEF";
    const unsigned char *p = (const unsigned char *)s;
    while (*p) {
        unsigned char c = *p++;
        int unreserved = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                         (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~';
        if (unreserved || (!encode_slash && c == '/')) {
            if (obj_sbuf_append_len(sb, (const char *)&c, 1) != 0) return -1;
        } else {
            char esc[3] = {'%', hex[(c >> 4) & 0x0F], hex[c & 0x0F]};
            if (obj_sbuf_append_len(sb, esc, 3) != 0) return -1;
        }
    }
    return 0;
}

static int obj_sbuf_append_xml_escaped(obj_sbuf *sb, const char *s) {
    const char *p = s ? s : "";
    while (*p) {
        if (*p == '&') { if (obj_sbuf_append(sb, "&amp;") != 0) return -1; }
        else if (*p == '<') { if (obj_sbuf_append(sb, "&lt;") != 0) return -1; }
        else if (*p == '>') { if (obj_sbuf_append(sb, "&gt;") != 0) return -1; }
        else if (*p == '"') { if (obj_sbuf_append(sb, "&quot;") != 0) return -1; }
        else if (*p == '\'') { if (obj_sbuf_append(sb, "&apos;") != 0) return -1; }
        else { if (obj_sbuf_append_len(sb, p, 1) != 0) return -1; }
        p++;
    }
    return 0;
}

/* ---- Local filesystem helpers ---- */

static _Atomic uint64_t obj_tmp_counter = 0;

static char *obj_local_join(const char *root, const char *key) {
    size_t rlen = strlen(root);
    size_t klen = strlen(key);
    int need_slash = (rlen > 0 && root[rlen - 1] != '/');
    char *out = (char *)duckdb_malloc(rlen + (size_t)need_slash + klen + 1);
    if (!out) return NULL;
    memcpy(out, root, rlen);
    if (need_slash) out[rlen++] = '/';
    memcpy(out + rlen, key, klen + 1);
    return out;
}

static char *obj_local_temp_path(const char *target) {
    size_t len = strlen(target);
    char *out = (char *)duckdb_malloc(len + 64);
    uint64_t seq;
    if (!out) return NULL;
    seq = atomic_fetch_add_explicit(&obj_tmp_counter, 1, memory_order_relaxed) + 1;
#ifdef _WIN32
    snprintf(out, len + 64, "%s.ducknng.tmp.%lu.%llu", target,
             (unsigned long)GetCurrentProcessId(), (unsigned long long)seq);
#else
    snprintf(out, len + 64, "%s.ducknng.tmp.%ld.%llu", target,
             (long)getpid(), (unsigned long long)seq);
#endif
    return out;
}

static FILE *obj_open_excl_temp(const char *tmp_path) {
    int fd;
    FILE *fp;
    if (!tmp_path) return NULL;
#ifdef _WIN32
    fd = _open(tmp_path, _O_CREAT | _O_EXCL | _O_WRONLY | _O_BINARY, _S_IREAD | _S_IWRITE);
    if (fd < 0) return NULL;
    fp = _fdopen(fd, "wb");
    if (!fp) { _close(fd); (void)ducknng_remove_file(tmp_path); }
#else
    fd = open(tmp_path, O_CREAT | O_EXCL | O_WRONLY, 0644);
    if (fd < 0) return NULL;
    fp = fdopen(fd, "wb");
    if (!fp) { close(fd); (void)unlink(tmp_path); }
#endif
    return fp;
}

static int obj_local_file_stat_and_etag(const char *path, int *out_exists,
    int64_t *out_size, char out_etag[70], int64_t *out_mtime_ms) {
    struct stat st;
    FILE *fp;
    uint8_t *buf;
    mbedtls_sha256_context sha;
    unsigned char digest[32];
    char hex[65];
    size_t n;

    *out_exists = 0;
    *out_size = 0;
    out_etag[0] = '\0';
    *out_mtime_ms = 0;
    if (stat(path, &st) != 0) {
        if (errno == ENOENT || errno == ENOTDIR) return 0;
        return -1;
    }
    if (!S_ISREG(st.st_mode)) return 0;
    fp = fopen(path, "rb");
    if (!fp) {
        if (errno == ENOENT) return 0;
        return -1;
    }
    buf = (uint8_t *)duckdb_malloc(65536);
    if (!buf) {
        fclose(fp);
        return -1;
    }
    mbedtls_sha256_init(&sha);
    mbedtls_sha256_starts(&sha, 0);
    while ((n = fread(buf, 1, 65536, fp)) > 0) {
        mbedtls_sha256_update(&sha, buf, n);
    }
    duckdb_free(buf);
    if (ferror(fp)) {
        mbedtls_sha256_free(&sha);
        fclose(fp);
        return -1;
    }
    fclose(fp);
    mbedtls_sha256_finish(&sha, digest);
    mbedtls_sha256_free(&sha);
    obj_hex_encode(digest, 32, hex);
    snprintf(out_etag, 70, "\"%s\"", hex);
    *out_exists = 1;
    *out_size = (int64_t)st.st_size;
    *out_mtime_ms = (int64_t)st.st_mtime * 1000;
    return 0;
}

/* Cross-process flock-based store lock for atomic local CAS across all mutating ops. */
typedef struct obj_local_lock {
    int fd;
    char *lpath;
} obj_local_lock;

static int obj_local_lock_acquire(const char *root, obj_local_lock *lk) {
    lk->fd = -1;
    lk->lpath = NULL;
    if (obj_mkdir_p(root) != 0) return -1;
    lk->lpath = obj_local_join(root, ".ducknng.lock");
    if (!lk->lpath) return -1;
#ifdef _WIN32
    {
        int attempts;
        for (attempts = 0; attempts < 500; attempts++) {
            int fd = _open(lk->lpath, _O_CREAT | _O_EXCL | _O_WRONLY, _S_IREAD | _S_IWRITE);
            if (fd >= 0) { _close(fd); return 0; }
            if (errno != EEXIST) break;
            ducknng_sleep_ms(10);
        }
        duckdb_free(lk->lpath);
        lk->lpath = NULL;
        return -1;
    }
#elif defined(__EMSCRIPTEN__)
    /* Single-sandbox WASM has no cross-process POSIX flock. */
    duckdb_free(lk->lpath);
    lk->lpath = NULL;
    return 0;
#else
    lk->fd = open(lk->lpath, O_CREAT | O_RDWR, 0644);
    if (lk->fd < 0) {
        duckdb_free(lk->lpath);
        lk->lpath = NULL;
        return -1;
    }
    while (flock(lk->fd, LOCK_EX) != 0) {
        if (errno == EINTR) continue;
        close(lk->fd);
        lk->fd = -1;
        duckdb_free(lk->lpath);
        lk->lpath = NULL;
        return -1;
    }
    return 0;
#endif
}

static void obj_local_lock_release(obj_local_lock *lk) {
    if (!lk) return;
#ifdef _WIN32
    if (lk->lpath) {
        (void)ducknng_remove_file(lk->lpath);
        duckdb_free(lk->lpath);
        lk->lpath = NULL;
    }
#elif defined(__EMSCRIPTEN__)
    if (lk->lpath) {
        duckdb_free(lk->lpath);
        lk->lpath = NULL;
    }
#else
    if (lk->fd >= 0) {
        (void)flock(lk->fd, LOCK_UN);
        close(lk->fd);
        lk->fd = -1;
    }
    if (lk->lpath) {
        duckdb_free(lk->lpath);
        lk->lpath = NULL;
    }
#endif
}

static int obj_etag_matches(const char *actual, const char *expected) {
    const char *a = actual ? actual : "";
    const char *e = expected ? expected : "";
    size_t alen, elen;
    if (strcmp(e, "*") == 0) return 1;
    if (strcmp(a, e) == 0) return 1;
    /* Strip surrounding quotes for tolerant comparison. */
    alen = strlen(a);
    elen = strlen(e);
    if (alen >= 2 && a[0] == '"' && a[alen - 1] == '"') { a++; alen -= 2; }
    if (elen >= 2 && e[0] == '"' && e[elen - 1] == '"') { e++; elen -= 2; }
    return (alen == elen && memcmp(a, e, alen) == 0);
}

static int obj_atomic_rename(const char *src, const char *dst) {
#ifdef _WIN32
    return MoveFileExA(src, dst, MOVEFILE_REPLACE_EXISTING) ? 0 : -1;
#else
    return rename(src, dst);
#endif
}

static int obj_local_commit_temp(const char *root, const char *tmp_path, const char *dst_path,
    const char *if_none_match, const char *if_match, int *out_conflict, char **errmsg) {
    obj_local_lock lk;
    *out_conflict = 0;
    if (if_none_match && if_none_match[0] && strcmp(if_none_match, "*") != 0) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: if_none_match only supports '*'");
        return -1;
    }
    if (obj_local_lock_acquire(root, &lk) != 0) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: could not acquire local CAS lock");
        return -1;
    }
    if (if_none_match && strcmp(if_none_match, "*") == 0) {
        struct stat st;
        if (stat(dst_path, &st) == 0) {
            obj_local_lock_release(&lk);
            (void)ducknng_remove_file(tmp_path);
            *out_conflict = 1;
            return 0;
        }
    }
    if (if_match && if_match[0]) {
        int exists = 0;
        int64_t sz = 0, mtime = 0;
        char cur_etag[70];
        if (obj_local_file_stat_and_etag(dst_path, &exists, &sz, cur_etag, &mtime) != 0) {
            obj_local_lock_release(&lk);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: failed to stat local object for If-Match");
            return -1;
        }
        if (!exists || !obj_etag_matches(cur_etag, if_match)) {
            obj_local_lock_release(&lk);
            (void)ducknng_remove_file(tmp_path);
            *out_conflict = 1;
            return 0;
        }
    }
    if (obj_atomic_rename(tmp_path, dst_path) != 0) {
        obj_local_lock_release(&lk);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: failed to commit local object");
        return -1;
    }
    obj_local_lock_release(&lk);
    return 0;
}

/* ---- S3 SigV4 helpers ---- */

typedef struct obj_kv {
    const char *k;
    const char *v;
} obj_kv;

static int obj_kv_cmp(const void *a, const void *b) {
    const obj_kv *ka = (const obj_kv *)a;
    const obj_kv *kb = (const obj_kv *)b;
    return strcmp(ka->k, kb->k);
}

static int obj_s3_parse_endpoint_host(const char *endpoint, char *scheme_out, size_t scheme_cap,
    char *host_out, size_t host_cap) {
    const char *p = strstr(endpoint, "://");
    const char *host_start;
    const char *host_end;
    size_t slen, hlen, i;
    if (!p) return -1;
    slen = (size_t)(p - endpoint);
    if (slen == 0 || slen >= scheme_cap) return -1;
    for (i = 0; i < slen; i++) scheme_out[i] = (char)tolower((unsigned char)endpoint[i]);
    scheme_out[slen] = '\0';
    host_start = p + 3;
    host_end = strchr(host_start, '/');
    hlen = host_end ? (size_t)(host_end - host_start) : strlen(host_start);
    if (hlen == 0 || hlen >= host_cap) return -1;
    if (memchr(host_start, '@', hlen) != NULL) return -1;
    for (i = 0; i < hlen; i++) host_out[i] = (char)tolower((unsigned char)host_start[i]);
    host_out[hlen] = '\0';
    /* Strip default ports (:80 for http, :443 for https) for canonical Host header */
    if (strcmp(scheme_out, "http") == 0 && hlen > 3 && strcmp(host_out + hlen - 3, ":80") == 0) {
        host_out[hlen - 3] = '\0';
    } else if (strcmp(scheme_out, "https") == 0 && hlen > 4 && strcmp(host_out + hlen - 4, ":443") == 0) {
        host_out[hlen - 4] = '\0';
    }
    return 0;
}

static char *obj_s3_full_key(const ducknng_obj_store *st, const char *key) {
    if (!st->prefix || !st->prefix[0]) return ducknng_strdup(key ? key : "");
    if (!key || !key[0]) return ducknng_strdup(st->prefix);
    size_t plen = strlen(st->prefix);
    size_t klen = strlen(key);
    int need_slash = (st->prefix[plen - 1] != '/');
    char *out = (char *)duckdb_malloc(plen + (size_t)need_slash + klen + 1);
    if (!out) return NULL;
    memcpy(out, st->prefix, plen);
    if (need_slash) out[plen++] = '/';
    memcpy(out + plen, key, klen + 1);
    return out;
}

/* Pure C11 UTC calendar conversions (zero libc timegm/gmtime_r ABI mismatch on WASM/Windows). */
static void obj_epoch_sec_to_utc(int64_t epoch_sec, int *out_y, int *out_mo, int *out_d,
    int *out_h, int *out_mi, int *out_s) {
    int64_t days = (epoch_sec >= 0) ? (epoch_sec / 86400) : ((epoch_sec - 86399) / 86400);
    int64_t rem = epoch_sec - days * 86400;
    int64_t z = days + 719468;
    int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    int64_t doe = z - era * 146097;
    int64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    int64_t y = yoe + era * 400;
    int64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    int64_t mp = (5 * doy + 2) / 153;
    int64_t d = doy - (153 * mp + 2) / 5 + 1;
    int64_t mo = mp + (mp < 10 ? 3 : -9);
    y += (mo <= 2 ? 1 : 0);
    *out_y = (int)y;
    *out_mo = (int)mo;
    *out_d = (int)d;
    *out_h = (int)(rem / 3600);
    *out_mi = (int)((rem % 3600) / 60);
    *out_s = (int)(rem % 60);
}

static int64_t obj_utc_to_epoch_sec(int year, int month, int day, int hour, int min, int sec) {
    int64_t y = (int64_t)year - (month <= 2 ? 1 : 0);
    int64_t era = (y >= 0 ? y : y - 399) / 400;
    int64_t yoe = y - era * 400;
    int64_t doy = (153 * ((int64_t)month + (month > 2 ? -3 : 9)) + 2) / 5 + (int64_t)day - 1;
    int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    int64_t days = era * 146097 + doe - 719468;
    return days * 86400 + (int64_t)hour * 3600 + (int64_t)min * 60 + (int64_t)sec;
}

static int obj_s3_signed_request(ducknng_runtime *rt, const ducknng_obj_store *st,
    const char *method, const char *s3_key, const obj_kv *qparams, size_t nqparams,
    const obj_kv *extra_hdrs, size_t nextra_hdrs,
    const uint8_t *body, size_t body_len,
    uint16_t *out_status, char **out_headers_json, uint8_t **out_body, size_t *out_body_len,
    char **errmsg) {
    char scheme[16], ep_host[256];
    obj_sbuf host_hdr = {0}, k_secret = {0};
    obj_sbuf uri = {0}, canon_qs = {0}, full_url = {0}, canon_hdrs = {0}, signed_hdrs = {0};
    obj_sbuf canon_req = {0}, str_to_sign = {0}, req_hdrs_json = {0};
    char payload_hash[65], canon_hash[65], amz_date[80], date_stamp[40], sig_hex[65];
    unsigned char k_date[32], k_region[32], k_service[32], k_signing[32], sig_raw[32];
    obj_kv hdrs[16];
    size_t nhdrs = 0, i;
    time_t now = time(NULL);
    int utc_y = 0, utc_mo = 0, utc_d = 0, utc_h = 0, utc_mi = 0, utc_s = 0;
    ducknng_tls_opts tls_opts;
    int has_tls = 0;
    int rc = -1;

    memset(k_date, 0, sizeof(k_date));
    memset(k_region, 0, sizeof(k_region));
    memset(k_service, 0, sizeof(k_service));
    memset(k_signing, 0, sizeof(k_signing));
    memset(sig_raw, 0, sizeof(sig_raw));

    ducknng_tls_opts_init(&tls_opts);
    if (st->tls_config_id != 0) {
        if (ducknng_runtime_copy_tls_opts(rt, st->tls_config_id, &tls_opts, errmsg) != 0) {
            return -1;
        }
        has_tls = 1;
    }

    if (obj_s3_parse_endpoint_host(st->endpoint, scheme, sizeof(scheme), ep_host, sizeof(ep_host)) != 0) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: invalid S3 endpoint URL");
        goto cleanup;
    }
    if (st->path_style) {
        if (obj_sbuf_append(&host_hdr, ep_host) != 0) goto oom;
        if (obj_sbuf_append(&uri, "/") != 0 ||
            obj_sbuf_append_uri_encoded(&uri, st->bucket, 1) != 0) goto oom;
        if (s3_key && s3_key[0]) {
            if (obj_sbuf_append(&uri, "/") != 0 ||
                obj_sbuf_append_uri_encoded(&uri, s3_key, 0) != 0) goto oom;
        } else if (nqparams > 0) {
            if (obj_sbuf_append(&uri, "/") != 0) goto oom;
        }
    } else {
        if (obj_sbuf_append(&host_hdr, st->bucket) != 0 ||
            obj_sbuf_append(&host_hdr, ".") != 0 ||
            obj_sbuf_append(&host_hdr, ep_host) != 0) goto oom;
        if (obj_sbuf_append(&uri, "/") != 0) goto oom;
        if (s3_key && s3_key[0]) {
            if (obj_sbuf_append_uri_encoded(&uri, s3_key, 0) != 0) goto oom;
        }
    }

    /* Build sorted canonical query string */
    if (nqparams > 0) {
        obj_kv qsorted[8];
        if (nqparams > 8) {
            if (errmsg) *errmsg = ducknng_strdup("ducknng: too many S3 query parameters");
            goto cleanup;
        }
        memcpy(qsorted, qparams, sizeof(obj_kv) * nqparams);
        qsort(qsorted, nqparams, sizeof(obj_kv), obj_kv_cmp);
        for (i = 0; i < nqparams; i++) {
            if (i > 0 && obj_sbuf_append(&canon_qs, "&") != 0) goto oom;
            if (obj_sbuf_append_uri_encoded(&canon_qs, qsorted[i].k, 1) != 0 ||
                obj_sbuf_append(&canon_qs, "=") != 0 ||
                obj_sbuf_append_uri_encoded(&canon_qs, qsorted[i].v ? qsorted[i].v : "", 1) != 0) {
                goto oom;
            }
        }
    }

    if (obj_sbuf_append(&full_url, scheme) != 0 || obj_sbuf_append(&full_url, "://") != 0 ||
        obj_sbuf_append(&full_url, host_hdr.data) != 0 || obj_sbuf_append(&full_url, uri.data) != 0) goto oom;
    if (canon_qs.len > 0) {
        if (obj_sbuf_append(&full_url, "?") != 0 || obj_sbuf_append(&full_url, canon_qs.data) != 0) goto oom;
    }

    obj_epoch_sec_to_utc((int64_t)now, &utc_y, &utc_mo, &utc_d, &utc_h, &utc_mi, &utc_s);
    snprintf(amz_date, sizeof(amz_date), "%04d%02d%02dT%02d%02d%02dZ",
             utc_y, utc_mo, utc_d, utc_h, utc_mi, utc_s);
    snprintf(date_stamp, sizeof(date_stamp), "%04d%02d%02d",
             utc_y, utc_mo, utc_d);

    obj_sha256_bytes(body, body_len, payload_hash);

    hdrs[nhdrs].k = "host"; hdrs[nhdrs].v = host_hdr.data; nhdrs++;
    hdrs[nhdrs].k = "x-amz-content-sha256"; hdrs[nhdrs].v = payload_hash; nhdrs++;
    hdrs[nhdrs].k = "x-amz-date"; hdrs[nhdrs].v = amz_date; nhdrs++;
    if (body_len == 0 && (strcmp(method, "PUT") == 0 || strcmp(method, "POST") == 0)) {
        hdrs[nhdrs].k = "content-length"; hdrs[nhdrs].v = "0"; nhdrs++;
    }
    if (st->session_token && st->session_token[0]) {
        hdrs[nhdrs].k = "x-amz-security-token"; hdrs[nhdrs].v = st->session_token; nhdrs++;
    }
    for (i = 0; i < nextra_hdrs && nhdrs < 16; i++) {
        if (extra_hdrs[i].k && extra_hdrs[i].v) {
            hdrs[nhdrs++] = extra_hdrs[i];
        }
    }
    qsort(hdrs, nhdrs, sizeof(obj_kv), obj_kv_cmp);

    for (i = 0; i < nhdrs; i++) {
        if (obj_sbuf_append(&canon_hdrs, hdrs[i].k) != 0 ||
            obj_sbuf_append(&canon_hdrs, ":") != 0 ||
            obj_sbuf_append(&canon_hdrs, hdrs[i].v) != 0 ||
            obj_sbuf_append(&canon_hdrs, "\n") != 0) goto oom;
        if (i > 0 && obj_sbuf_append(&signed_hdrs, ";") != 0) goto oom;
        if (obj_sbuf_append(&signed_hdrs, hdrs[i].k) != 0) goto oom;
    }

    if (obj_sbuf_append(&canon_req, method) != 0 || obj_sbuf_append(&canon_req, "\n") != 0 ||
        obj_sbuf_append(&canon_req, uri.data) != 0 || obj_sbuf_append(&canon_req, "\n") != 0 ||
        obj_sbuf_append(&canon_req, canon_qs.data ? canon_qs.data : "") != 0 ||
        obj_sbuf_append(&canon_req, "\n") != 0 ||
        obj_sbuf_append(&canon_req, canon_hdrs.data) != 0 || obj_sbuf_append(&canon_req, "\n") != 0 ||
        obj_sbuf_append(&canon_req, signed_hdrs.data) != 0 || obj_sbuf_append(&canon_req, "\n") != 0 ||
        obj_sbuf_append(&canon_req, payload_hash) != 0) goto oom;

    obj_sha256_bytes((const uint8_t *)canon_req.data, canon_req.len, canon_hash);

    if (obj_sbuf_append(&str_to_sign, "AWS4-HMAC-SHA256\n") != 0 ||
        obj_sbuf_append(&str_to_sign, amz_date) != 0 || obj_sbuf_append(&str_to_sign, "\n") != 0 ||
        obj_sbuf_append(&str_to_sign, date_stamp) != 0 || obj_sbuf_append(&str_to_sign, "/") != 0 ||
        obj_sbuf_append(&str_to_sign, st->region) != 0 || obj_sbuf_append(&str_to_sign, "/s3/aws4_request\n") != 0 ||
        obj_sbuf_append(&str_to_sign, canon_hash) != 0) goto oom;

    if (obj_sbuf_append(&req_hdrs_json, "[") != 0) goto oom;
    for (i = 0; i < nhdrs; i++) {
        if (strcmp(hdrs[i].k, "host") == 0) continue;
        if (req_hdrs_json.len > 1 && obj_sbuf_append(&req_hdrs_json, ",") != 0) goto oom;
        if (obj_sbuf_append(&req_hdrs_json, "{\"name\":") != 0 ||
            obj_sbuf_append_json_escaped(&req_hdrs_json, hdrs[i].k) != 0 ||
            obj_sbuf_append(&req_hdrs_json, ",\"value\":") != 0 ||
            obj_sbuf_append_json_escaped(&req_hdrs_json, hdrs[i].v) != 0 ||
            obj_sbuf_append(&req_hdrs_json, "}") != 0) goto oom;
    }

    if (st->access_key && st->access_key[0] && st->secret_key && st->secret_key[0]) {
        obj_sbuf auth = {0};
        if (obj_sbuf_append(&k_secret, "AWS4") != 0 ||
            obj_sbuf_append(&k_secret, st->secret_key) != 0) goto oom;
        if (obj_hmac_sha256((const unsigned char *)k_secret.data, k_secret.len,
                (const unsigned char *)date_stamp, strlen(date_stamp), k_date) != 0 ||
            obj_hmac_sha256(k_date, 32, (const unsigned char *)st->region, strlen(st->region), k_region) != 0 ||
            obj_hmac_sha256(k_region, 32, (const unsigned char *)"s3", 2, k_service) != 0 ||
            obj_hmac_sha256(k_service, 32, (const unsigned char *)"aws4_request", 12, k_signing) != 0 ||
            obj_hmac_sha256(k_signing, 32, (const unsigned char *)str_to_sign.data, str_to_sign.len, sig_raw) != 0) {
            if (errmsg) *errmsg = ducknng_strdup("ducknng: SigV4 HMAC computation failed");
            goto cleanup;
        }
        obj_hex_encode(sig_raw, 32, sig_hex);
        if (obj_sbuf_append(&auth, "AWS4-HMAC-SHA256 Credential=") != 0 ||
            obj_sbuf_append(&auth, st->access_key) != 0 || obj_sbuf_append(&auth, "/") != 0 ||
            obj_sbuf_append(&auth, date_stamp) != 0 || obj_sbuf_append(&auth, "/") != 0 ||
            obj_sbuf_append(&auth, st->region) != 0 ||
            obj_sbuf_append(&auth, "/s3/aws4_request, SignedHeaders=") != 0 ||
            obj_sbuf_append(&auth, signed_hdrs.data) != 0 ||
            obj_sbuf_append(&auth, ", Signature=") != 0 ||
            obj_sbuf_append(&auth, sig_hex) != 0) {
            if (auth.data) mbedtls_platform_zeroize(auth.data, auth.len);
            obj_sbuf_free(&auth);
            goto oom;
        }
        if (req_hdrs_json.len > 1 && obj_sbuf_append(&req_hdrs_json, ",") != 0) {
            if (auth.data) mbedtls_platform_zeroize(auth.data, auth.len);
            obj_sbuf_free(&auth);
            goto oom;
        }
        if (obj_sbuf_append(&req_hdrs_json, "{\"name\":\"Authorization\",\"value\":") != 0 ||
            obj_sbuf_append_json_escaped(&req_hdrs_json, auth.data) != 0 ||
            obj_sbuf_append(&req_hdrs_json, "}") != 0) {
            if (auth.data) mbedtls_platform_zeroize(auth.data, auth.len);
            obj_sbuf_free(&auth);
            goto oom;
        }
        if (auth.data) mbedtls_platform_zeroize(auth.data, auth.len);
        obj_sbuf_free(&auth);
    }
    if (obj_sbuf_append(&req_hdrs_json, "]") != 0) goto oom;

    rc = ducknng_http_transact(full_url.data, method, req_hdrs_json.data,
        body, body_len, st->timeout_ms > 0 ? st->timeout_ms : 60000,
        has_tls ? &tls_opts : NULL,
        out_status, out_headers_json, out_body, out_body_len, errmsg);
    goto cleanup;

oom:
    if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory building S3 request");
cleanup:
    mbedtls_platform_zeroize(k_date, sizeof(k_date));
    mbedtls_platform_zeroize(k_region, sizeof(k_region));
    mbedtls_platform_zeroize(k_service, sizeof(k_service));
    mbedtls_platform_zeroize(k_signing, sizeof(k_signing));
    mbedtls_platform_zeroize(sig_raw, sizeof(sig_raw));
    if (k_secret.data) mbedtls_platform_zeroize(k_secret.data, k_secret.len);
    obj_sbuf_free(&k_secret);
    obj_sbuf_free(&host_hdr);
    if (has_tls) ducknng_tls_opts_reset(&tls_opts);
    obj_sbuf_free(&uri);
    obj_sbuf_free(&canon_qs);
    obj_sbuf_free(&full_url);
    obj_sbuf_free(&canon_hdrs);
    obj_sbuf_free(&signed_hdrs);
    obj_sbuf_free(&canon_req);
    obj_sbuf_free(&str_to_sign);
    obj_sbuf_free(&req_hdrs_json);
    return rc;
}

static const char *obj_find_bounded(const char *hay, const char *end, const char *needle) {
    size_t nlen = strlen(needle);
    const char *p;
    if (nlen == 0) return hay;
    if (!hay || !end || end < hay || (size_t)(end - hay) < nlen) return NULL;
    for (p = hay; p <= end - nlen; p++) {
        if (*p == needle[0] && memcmp(p, needle, nlen) == 0) return p;
    }
    return NULL;
}

/* Minimal XML tag extractor for S3 ListObjectsV2 / CreateMultipartUpload / CompleteMultipartUpload. */
static int obj_xml_extract_tag(const char *xml, const char *end, const char *tag,
    char **out_val, const char **out_next) {
    char open_tag[64], close_tag[64];
    const char *s, *e;
    size_t olen;
    *out_val = NULL;
    if (out_next) *out_next = end;
    snprintf(open_tag, sizeof(open_tag), "<%s>", tag);
    snprintf(close_tag, sizeof(close_tag), "</%s>", tag);
    olen = strlen(open_tag);
    s = obj_find_bounded(xml, end, open_tag);
    if (!s) return 0;
    s += olen;
    e = obj_find_bounded(s, end, close_tag);
    if (!e) return 0;
    /* XML entity unescape (&amp; &lt; &gt; &quot; &apos; &#NN; &#xHH;) */
    {
        obj_sbuf sb = {0};
        const char *p = s;
        while (p < e) {
            if (*p == '&') {
                if (p + 5 <= e && memcmp(p, "&amp;", 5) == 0) { obj_sbuf_append_len(&sb, "&", 1); p += 5; continue; }
                if (p + 4 <= e && memcmp(p, "&lt;", 4) == 0) { obj_sbuf_append_len(&sb, "<", 1); p += 4; continue; }
                if (p + 4 <= e && memcmp(p, "&gt;", 4) == 0) { obj_sbuf_append_len(&sb, ">", 1); p += 4; continue; }
                if (p + 6 <= e && memcmp(p, "&quot;", 6) == 0) { obj_sbuf_append_len(&sb, "\"", 1); p += 6; continue; }
                if (p + 6 <= e && memcmp(p, "&apos;", 6) == 0) { obj_sbuf_append_len(&sb, "'", 1); p += 6; continue; }
                if (p + 3 < e && p[1] == '#') {
                    const char *semi = (const char *)memchr(p + 2, ';', (size_t)(e - (p + 2)));
                    if (semi && semi > p + 2 && semi - (p + 2) <= 8) {
                        char num[16];
                        size_t nl = (size_t)(semi - (p + 2));
                        unsigned long cp;
                        char *ep_end = NULL;
                        memcpy(num, p + 2, nl);
                        num[nl] = '\0';
                        cp = (num[0] == 'x' || num[0] == 'X')
                            ? strtoul(num + 1, &ep_end, 16)
                            : strtoul(num, &ep_end, 10);
                        if (ep_end && *ep_end == '\0' && cp > 0 && cp < 128) {
                            char ch = (char)cp;
                            obj_sbuf_append_len(&sb, &ch, 1);
                            p = semi + 1;
                            continue;
                        }
                    }
                }
            }
            obj_sbuf_append_len(&sb, p, 1);
            p++;
        }
        *out_val = sb.data ? sb.data : ducknng_strdup("");
    }
    if (out_next) *out_next = e + strlen(close_tag);
    return 1;
}

static int64_t obj_parse_iso8601_ms(const char *s) {
    int y = 0, mo = 0, d = 0, h = 0, mi = 0, sec = 0;
    if (!s || sscanf(s, "%d-%d-%dT%d:%d:%d", &y, &mo, &d, &h, &mi, &sec) != 6) return 0;
    if (mo < 1 || mo > 12 || d < 1 || d > 31) return 0;
    return obj_utc_to_epoch_sec(y, mo, d, h, mi, sec) * 1000;
}

/* ---- Local directory recursive ls ---- */

typedef struct obj_ls_row {
    char *key;
    int64_t size;
    char *etag;
    int64_t mtime_ms;
    char *next_cursor;
} obj_ls_row;

typedef struct obj_ls_list {
    obj_ls_row *rows;
    size_t count;
    size_t cap;
} obj_ls_list;

static void obj_ls_list_free(obj_ls_list *list) {
    size_t i;
    if (!list) return;
    for (i = 0; i < list->count; i++) {
        if (list->rows[i].key) duckdb_free(list->rows[i].key);
        if (list->rows[i].etag) duckdb_free(list->rows[i].etag);
        if (list->rows[i].next_cursor) duckdb_free(list->rows[i].next_cursor);
    }
    if (list->rows) duckdb_free(list->rows);
    list->rows = NULL;
    list->count = 0;
    list->cap = 0;
}

static int obj_ls_list_push(obj_ls_list *list, const char *key, int64_t size,
    const char *etag, int64_t mtime_ms, const char *next_cursor) {
    if (list->count == list->cap) {
        size_t next_cap = list->cap ? list->cap * 2 : 32;
        obj_ls_row *grown = (obj_ls_row *)duckdb_malloc(sizeof(*grown) * next_cap);
        if (!grown) return -1;
        if (list->rows && list->count > 0) memcpy(grown, list->rows, sizeof(*grown) * list->count);
        if (list->rows) duckdb_free(list->rows);
        list->rows = grown;
        list->cap = next_cap;
    }
    list->rows[list->count].key = ducknng_strdup(key);
    list->rows[list->count].size = size;
    list->rows[list->count].etag = ducknng_strdup(etag ? etag : "");
    list->rows[list->count].mtime_ms = mtime_ms;
    list->rows[list->count].next_cursor = next_cursor ? ducknng_strdup(next_cursor) : NULL;
    list->count++;
    return 0;
}

static int obj_ls_row_cmp(const void *a, const void *b) {
    const obj_ls_row *ra = (const obj_ls_row *)a;
    const obj_ls_row *rb = (const obj_ls_row *)b;
    return strcmp(ra->key, rb->key);
}

static int obj_local_walk(const char *root, const char *rel, const char *prefix,
    obj_ls_list *out, int depth) {
#if defined(__EMSCRIPTEN__)
    (void)root; (void)rel; (void)prefix; (void)out; (void)depth;
    return 0;
#elif defined(_WIN32)
    char *dir_path;
    char *pattern;
    WIN32_FIND_DATAA ffd;
    HANDLE h;
    if (depth > 64) return 0;
    dir_path = (rel && rel[0]) ? obj_local_join(root, rel) : ducknng_strdup(root);
    if (!dir_path) return -1;
    pattern = obj_local_join(dir_path, "*");
    duckdb_free(dir_path);
    if (!pattern) return -1;
    h = FindFirstFileA(pattern, &ffd);
    duckdb_free(pattern);
    if (h == INVALID_HANDLE_VALUE) return 0;
    do {
        char *child_rel;
        if (strcmp(ffd.cFileName, ".") == 0 || strcmp(ffd.cFileName, "..") == 0) continue;
        if (strstr(ffd.cFileName, ".ducknng.tmp.") != NULL ||
            strstr(ffd.cFileName, ".ducknng.lock") != NULL) continue;
        if (ffd.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) continue;
        child_rel = (rel && rel[0]) ? obj_local_join(rel, ffd.cFileName) : ducknng_strdup(ffd.cFileName);
        if (!child_rel) { FindClose(h); return -1; }
        if (ffd.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) {
            size_t plen = prefix ? strlen(prefix) : 0;
            size_t clen = strlen(child_rel);
            int match = (plen == 0) ||
                (clen <= plen ? strncmp(prefix, child_rel, clen) == 0 : strncmp(child_rel, prefix, plen) == 0);
            if (match && obj_local_walk(root, child_rel, prefix, out, depth + 1) != 0) {
                duckdb_free(child_rel);
                FindClose(h);
                return -1;
            }
        } else {
            if (!prefix || !prefix[0] || strncmp(child_rel, prefix, strlen(prefix)) == 0) {
                int64_t sz = ((int64_t)ffd.nFileSizeHigh << 32) | (int64_t)ffd.nFileSizeLow;
                if (obj_ls_list_push(out, child_rel, sz, "", 0, NULL) != 0) {
                    duckdb_free(child_rel);
                    FindClose(h);
                    return -1;
                }
            }
        }
        duckdb_free(child_rel);
    } while (FindNextFileA(h, &ffd));
    FindClose(h);
    return 0;
#else
    char *dir_path;
    DIR *dp;
    struct dirent *de;
    if (depth > 64) return 0;
    dir_path = (rel && rel[0]) ? obj_local_join(root, rel) : ducknng_strdup(root);
    if (!dir_path) return -1;
    dp = opendir(dir_path);
    if (!dp) {
        duckdb_free(dir_path);
        return (errno == ENOENT) ? 0 : -1;
    }
    while ((de = readdir(dp)) != NULL) {
        char *child_rel;
        char *child_full;
        struct stat st;
        if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0) continue;
        if (strstr(de->d_name, ".ducknng.tmp.") != NULL ||
            strstr(de->d_name, ".ducknng.lock") != NULL) continue;
        child_rel = (rel && rel[0]) ? obj_local_join(rel, de->d_name) : ducknng_strdup(de->d_name);
        if (!child_rel) { closedir(dp); duckdb_free(dir_path); return -1; }
        child_full = obj_local_join(root, child_rel);
        if (!child_full) { duckdb_free(child_rel); closedir(dp); duckdb_free(dir_path); return -1; }
        if (lstat(child_full, &st) == 0) {
            if (S_ISDIR(st.st_mode)) {
                /* Recurse if directory can contain keys matching prefix. */
                size_t plen = prefix ? strlen(prefix) : 0;
                size_t clen = strlen(child_rel);
                int match = (plen == 0) ||
                    (clen <= plen ? strncmp(prefix, child_rel, clen) == 0 : strncmp(child_rel, prefix, plen) == 0);
                if (match && obj_local_walk(root, child_rel, prefix, out, depth + 1) != 0) {
                    duckdb_free(child_full);
                    duckdb_free(child_rel);
                    closedir(dp);
                    duckdb_free(dir_path);
                    return -1;
                }
            } else if (S_ISREG(st.st_mode)) {
                if (!prefix || !prefix[0] || strncmp(child_rel, prefix, strlen(prefix)) == 0) {
                    /* Defer SHA-256 ETag computation until pagination selects the returned page. */
                    if (obj_ls_list_push(out, child_rel, (int64_t)st.st_size, "",
                            (int64_t)st.st_mtime * 1000, NULL) != 0) {
                        duckdb_free(child_full);
                        duckdb_free(child_rel);
                        closedir(dp);
                        duckdb_free(dir_path);
                        return -1;
                    }
                }
            }
        }
        duckdb_free(child_full);
        duckdb_free(child_rel);
    }
    closedir(dp);
    duckdb_free(dir_path);
    return 0;
#endif
}

/* ---- Store lookup helper (copies under rt->mu so I/O runs unlocked) ---- */

static int obj_find_store_copy(ducknng_runtime *rt, const char *name,
    ducknng_obj_store *out, char **errmsg) {
    memset(out, 0, sizeof(*out));
    if (!rt || !name || !name[0]) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: object store name is required");
        return -1;
    }
    return ducknng_runtime_copy_obj_store(rt, name, out, errmsg);
}

/* ---- SQL Functions: register / unregister / list ---- */

static void ducknng_obj_register_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    bool *out = (bool *)duckdb_vector_get_data(output);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *name = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *root_uri = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        char *opts = (ncols >= 3 && !arg_is_null(duckdb_data_chunk_get_vector(input, 2), row))
            ? arg_varchar_dup(duckdb_data_chunk_get_vector(input, 2), row) : NULL;
        char *errmsg = NULL;
        int rc;

        if (!name || !name[0] || !root_uri || !root_uri[0]) {
            if (name) duckdb_free(name);
            if (root_uri) duckdb_free(root_uri);
            if (opts) duckdb_free(opts);
            duckdb_scalar_function_set_error(info, "ducknng: obj_register requires nonempty name and root_uri");
            return;
        }
        rc = ducknng_runtime_register_obj_store(ctx->rt, name, root_uri, opts, &errmsg);
        duckdb_free(name);
        duckdb_free(root_uri);
        if (opts) duckdb_free(opts);
        if (rc != 0) {
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: failed to register object store");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        out[row] = true;
    }
}

static void ducknng_obj_unregister_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;
    bool *out = (bool *)duckdb_vector_get_data(output);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *name = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        if (!name || !name[0]) {
            if (name) duckdb_free(name);
            out[row] = false;
            continue;
        }
        out[row] = ducknng_runtime_unregister_obj_store(ctx->rt, name) ? true : false;
        duckdb_free(name);
    }
}

typedef struct obj_stores_bind_data {
    uint64_t connection_id;
} obj_stores_bind_data;

static void destroy_obj_stores_bind(void *ptr) {
    if (ptr) duckdb_free(ptr);
}

typedef struct obj_stores_scan_data {
    ducknng_obj_store *stores;
    size_t count;
    size_t offset;
} obj_stores_scan_data;

static void destroy_obj_stores_scan(void *ptr) {
    obj_stores_scan_data *d = (obj_stores_scan_data *)ptr;
    if (!d) return;
    ducknng_runtime_obj_stores_snapshot_free(d->stores, d->count);
    duckdb_free(d);
}

static void ducknng_obj_list_stores_bind(duckdb_bind_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_bind_get_extra_info(info);
    uint64_t cid = 0;
    obj_stores_bind_data *bd;
    duckdb_logical_type t_str = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    duckdb_logical_type t_bool = duckdb_create_logical_type(DUCKDB_TYPE_BOOLEAN);
    duckdb_logical_type t_u64 = duckdb_create_logical_type(DUCKDB_TYPE_UBIGINT);
    if (ducknng_reject_table_inside_authorizer(info, ctx, &cid)) {
        duckdb_destroy_logical_type(&t_str);
        duckdb_destroy_logical_type(&t_bool);
        duckdb_destroy_logical_type(&t_u64);
        return;
    }
    bd = (obj_stores_bind_data *)duckdb_malloc(sizeof(*bd));
    if (!bd) {
        duckdb_destroy_logical_type(&t_str);
        duckdb_destroy_logical_type(&t_bool);
        duckdb_destroy_logical_type(&t_u64);
        duckdb_bind_set_error(info, "ducknng: out of memory");
        return;
    }
    bd->connection_id = cid;
    duckdb_bind_add_result_column(info, "name", t_str);
    duckdb_bind_add_result_column(info, "kind", t_str);
    duckdb_bind_add_result_column(info, "root_uri", t_str);
    duckdb_bind_add_result_column(info, "endpoint", t_str);
    duckdb_bind_add_result_column(info, "region", t_str);
    duckdb_bind_add_result_column(info, "path_style", t_bool);
    duckdb_bind_add_result_column(info, "tls_config_id", t_u64);
    duckdb_destroy_logical_type(&t_str);
    duckdb_destroy_logical_type(&t_bool);
    duckdb_destroy_logical_type(&t_u64);
    duckdb_bind_set_bind_data(info, bd, destroy_obj_stores_bind);
}

static void ducknng_obj_list_stores_init(duckdb_init_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_init_get_extra_info(info);
    obj_stores_bind_data *bd = (obj_stores_bind_data *)duckdb_init_get_bind_data(info);
    obj_stores_scan_data *d;
    char *errmsg = NULL;
    if (bd && ducknng_reject_init_inside_authorizer(info, ctx, bd->connection_id)) return;
    d = (obj_stores_scan_data *)duckdb_malloc(sizeof(*d));
    if (!d) { duckdb_init_set_error(info, "ducknng: out of memory"); return; }
    memset(d, 0, sizeof(*d));
    if (ducknng_runtime_obj_stores_snapshot(ctx->rt, &d->stores, &d->count, &errmsg) != 0) {
        duckdb_free(d);
        duckdb_init_set_error(info, errmsg ? errmsg : "ducknng: snapshot failed");
        if (errmsg) duckdb_free(errmsg);
        return;
    }
    duckdb_init_set_max_threads(info, 1);
    duckdb_init_set_init_data(info, d, destroy_obj_stores_scan);
}

static void ducknng_obj_list_stores_scan(duckdb_function_info info, duckdb_data_chunk output) {
    obj_stores_scan_data *d = (obj_stores_scan_data *)duckdb_function_get_init_data(info);
    idx_t cap = duckdb_vector_size();
    idx_t n = 0;
    bool *ps = (bool *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 5));
    uint64_t *tls = (uint64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 6));
    while (d->offset < d->count && n < cap) {
        ducknng_obj_store *s = &d->stores[d->offset++];
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 0), n, s->name ? s->name : "");
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 1), n,
            s->is_s3 ? "s3" : "local");
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 2), n, s->root_uri ? s->root_uri : "");
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 3), n, s->endpoint ? s->endpoint : "");
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 4), n, s->region ? s->region : "");
        ps[n] = s->path_style ? true : false;
        tls[n] = s->tls_config_id;
        n++;
    }
    duckdb_data_chunk_set_size(output, n);
}

/* ---- Verb 1: ducknng_obj_stat(store, key) ---- */

static void ducknng_obj_stat_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;
    bool *exists_out = (bool *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 0));
    int64_t *size_out = (int64_t *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 1));
    duckdb_vector etag_vec = duckdb_struct_vector_get_child(output, 2);
    int64_t *mtime_out = (int64_t *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 3));

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *sname = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *key = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        ducknng_obj_store st;
        char *errmsg = NULL;
        if (obj_validate_key(key, &errmsg) != 0 || obj_find_store_copy(ctx->rt, sname, &st, &errmsg) != 0) {
            if (sname) duckdb_free(sname);
            if (key) duckdb_free(key);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: obj_stat failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_free(sname);
        if (!st.is_s3) {
            char *full = obj_local_join(st.root_uri, key);
            int exists = 0;
            int64_t sz = 0, mt = 0;
            char etag[70];
            if (!full || obj_local_file_stat_and_etag(full, &exists, &sz, etag, &mt) != 0) {
                if (full) duckdb_free(full);
                duckdb_free(key);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, "ducknng: local obj_stat failed");
                return;
            }
            duckdb_free(full);
            exists_out[row] = exists ? true : false;
            size_out[row] = sz;
            duckdb_vector_assign_string_element(etag_vec, row, etag);
            mtime_out[row] = mt;
        } else {
            char *s3k = obj_s3_full_key(&st, key);
            uint16_t status = 0;
            char *rhdrs = NULL;
            uint8_t *rbody = NULL;
            size_t rbody_len = 0;
            if (!s3k || obj_s3_signed_request(ctx->rt, &st, "HEAD", s3k, NULL, 0, NULL, 0, NULL, 0,
                    &status, &rhdrs, &rbody, &rbody_len, &errmsg) != 0) {
                if (s3k) duckdb_free(s3k);
                duckdb_free(key);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: S3 HEAD failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            duckdb_free(s3k);
            if (rbody) duckdb_free(rbody);
            if (status == 404) {
                exists_out[row] = false;
                size_out[row] = 0;
                duckdb_vector_assign_string_element(etag_vec, row, "");
                mtime_out[row] = 0;
            } else if (status >= 200 && status < 300) {
                char *cl = NULL, *et = NULL;
                exists_out[row] = true;
                size_out[row] = 0;
                mtime_out[row] = 0;
                if (rhdrs) {
                    if (ducknng_http_headers_json_get_header(rhdrs, "content-length", 0, &cl, NULL) == 1 && cl) {
                        size_out[row] = (int64_t)strtoll(cl, NULL, 10);
                        duckdb_free(cl);
                    }
                    if (ducknng_http_headers_json_get_header(rhdrs, "etag", 0, &et, NULL) == 1 && et) {
                        duckdb_vector_assign_string_element(etag_vec, row, et);
                        duckdb_free(et);
                    } else {
                        duckdb_vector_assign_string_element(etag_vec, row, "");
                    }
                } else {
                    duckdb_vector_assign_string_element(etag_vec, row, "");
                }
            } else {
                char msg[128];
                snprintf(msg, sizeof(msg), "ducknng: S3 HEAD returned HTTP %u", (unsigned)status);
                if (rhdrs) duckdb_free(rhdrs);
                duckdb_free(key);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, msg);
                return;
            }
            if (rhdrs) duckdb_free(rhdrs);
        }
        duckdb_free(key);
        ducknng_obj_store_reset(&st);
    }
}

/* ---- Verb 2: ducknng_obj_ls(store, prefix [, limit [, cursor]]) ---- */

typedef struct obj_ls_bind_data {
    char *store_name;
    char *prefix;
    int64_t limit;
    char *cursor;
    uint64_t connection_id;
} obj_ls_bind_data;

typedef struct obj_ls_init_data {
    obj_ls_list list;
    size_t offset;
} obj_ls_init_data;

static void destroy_obj_ls_bind(void *ptr) {
    obj_ls_bind_data *b = (obj_ls_bind_data *)ptr;
    if (!b) return;
    if (b->store_name) duckdb_free(b->store_name);
    if (b->prefix) duckdb_free(b->prefix);
    if (b->cursor) duckdb_free(b->cursor);
    duckdb_free(b);
}

static void destroy_obj_ls_init(void *ptr) {
    obj_ls_init_data *d = (obj_ls_init_data *)ptr;
    if (!d) return;
    obj_ls_list_free(&d->list);
    duckdb_free(d);
}

static void ducknng_obj_ls_bind(duckdb_bind_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_bind_get_extra_info(info);
    obj_ls_bind_data *bd;
    idx_t np = duckdb_bind_get_parameter_count(info);
    duckdb_value v0, v1;
    char *errmsg = NULL;
    uint64_t cid = 0;

    if (ducknng_reject_table_inside_authorizer(info, ctx, &cid)) return;
    bd = (obj_ls_bind_data *)duckdb_malloc(sizeof(*bd));
    if (!bd) { duckdb_bind_set_error(info, "ducknng: out of memory"); return; }
    memset(bd, 0, sizeof(*bd));
    bd->connection_id = cid;
    bd->limit = 1000;

    v0 = duckdb_bind_get_parameter(info, 0);
    v1 = duckdb_bind_get_parameter(info, 1);
    bd->store_name = duckdb_get_varchar(v0);
    bd->prefix = duckdb_is_null_value(v1) ? ducknng_strdup("") : duckdb_get_varchar(v1);
    duckdb_destroy_value(&v0);
    duckdb_destroy_value(&v1);
    (void)np;
    {
        duckdb_value v_lim = duckdb_bind_get_named_parameter(info, "max_keys");
        if (v_lim) {
            if (!duckdb_is_null_value(v_lim)) bd->limit = duckdb_get_int64(v_lim);
            duckdb_destroy_value(&v_lim);
        }
    }
    {
        duckdb_value v_cur = duckdb_bind_get_named_parameter(info, "cursor");
        if (v_cur) {
            if (!duckdb_is_null_value(v_cur)) bd->cursor = duckdb_get_varchar(v_cur);
            duckdb_destroy_value(&v_cur);
        }
    }
    if (!bd->store_name || !bd->store_name[0] || bd->limit <= 0 ||
        obj_validate_prefix(bd->prefix, &errmsg) != 0) {
        duckdb_bind_set_error(info, errmsg ? errmsg : "ducknng: invalid obj_ls parameters");
        if (errmsg) duckdb_free(errmsg);
        destroy_obj_ls_bind(bd);
        return;
    }

    {
        duckdb_logical_type t_str = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
        duckdb_logical_type t_i64 = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
        duckdb_bind_add_result_column(info, "key", t_str);
        duckdb_bind_add_result_column(info, "size", t_i64);
        duckdb_bind_add_result_column(info, "etag", t_str);
        duckdb_bind_add_result_column(info, "mtime_ms", t_i64);
        duckdb_bind_add_result_column(info, "next_cursor", t_str);
        duckdb_destroy_logical_type(&t_str);
        duckdb_destroy_logical_type(&t_i64);
    }
    duckdb_bind_set_bind_data(info, bd, destroy_obj_ls_bind);
}

static void ducknng_obj_ls_init(duckdb_init_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_init_get_extra_info(info);
    obj_ls_bind_data *bd = (obj_ls_bind_data *)duckdb_init_get_bind_data(info);
    obj_ls_init_data *d;
    ducknng_obj_store st;
    char *errmsg = NULL;

    if (ducknng_reject_init_inside_authorizer(info, ctx, bd->connection_id)) return;
    if (obj_find_store_copy(ctx->rt, bd->store_name, &st, &errmsg) != 0) {
        duckdb_init_set_error(info, errmsg ? errmsg : "ducknng: store not found");
        if (errmsg) duckdb_free(errmsg);
        return;
    }
    d = (obj_ls_init_data *)duckdb_malloc(sizeof(*d));
    if (!d) { ducknng_obj_store_reset(&st); duckdb_init_set_error(info, "ducknng: out of memory"); return; }
    memset(d, 0, sizeof(*d));

    if (!st.is_s3) {
        obj_ls_list all = {0};
        size_t i, taken = 0;
        int truncated = 0;
        const char *last_key = NULL;
        if (obj_local_walk(st.root_uri, "", bd->prefix, &all, 0) != 0) {
            obj_ls_list_free(&all);
            duckdb_free(d);
            ducknng_obj_store_reset(&st);
            duckdb_init_set_error(info, "ducknng: local obj_ls walk failed");
            return;
        }
        if (all.count > 1) qsort(all.rows, all.count, sizeof(obj_ls_row), obj_ls_row_cmp);
        for (i = 0; i < all.count; i++) {
            char *full_p;
            int exists = 0;
            int64_t sz = 0, mt = 0;
            char etag[70];
            if (bd->cursor && bd->cursor[0] && strcmp(all.rows[i].key, bd->cursor) <= 0) continue;
            if ((int64_t)taken >= bd->limit) { truncated = 1; break; }
            full_p = obj_local_join(st.root_uri, all.rows[i].key);
            if (!full_p || obj_local_file_stat_and_etag(full_p, &exists, &sz, etag, &mt) != 0) {
                if (full_p) duckdb_free(full_p);
                continue;
            }
            duckdb_free(full_p);
            if (!exists) continue;
            if (obj_ls_list_push(&d->list, all.rows[i].key, sz, etag, mt, NULL) != 0) {
                obj_ls_list_free(&all);
                obj_ls_list_free(&d->list);
                duckdb_free(d);
                ducknng_obj_store_reset(&st);
                duckdb_init_set_error(info, "ducknng: out of memory in obj_ls");
                return;
            }
            last_key = all.rows[i].key;
            taken++;
        }
        if (truncated && last_key && d->list.count > 0) {
            for (i = 0; i < d->list.count; i++) {
                d->list.rows[i].next_cursor = ducknng_strdup(last_key);
            }
        }
        obj_ls_list_free(&all);
    } else {
        char *s3_prefix = NULL;
        if (st.prefix && st.prefix[0] && (!bd->prefix || !bd->prefix[0])) {
            size_t plen = strlen(st.prefix);
            s3_prefix = (char *)duckdb_malloc(plen + 2);
            if (s3_prefix) {
                memcpy(s3_prefix, st.prefix, plen);
                s3_prefix[plen] = '/';
                s3_prefix[plen + 1] = '\0';
            }
        } else {
            s3_prefix = obj_s3_full_key(&st, bd->prefix);
        }
        char max_keys_buf[32];
        obj_kv q[4];
        size_t nq = 0;
        uint16_t status = 0;
        char *rhdrs = NULL;
        uint8_t *rbody = NULL;
        size_t rbody_len = 0;
        snprintf(max_keys_buf, sizeof(max_keys_buf), "%lld", (long long)bd->limit);
        q[nq].k = "list-type"; q[nq].v = "2"; nq++;
        q[nq].k = "max-keys"; q[nq].v = max_keys_buf; nq++;
        if (s3_prefix && s3_prefix[0]) { q[nq].k = "prefix"; q[nq].v = s3_prefix; nq++; }
        if (bd->cursor && bd->cursor[0]) { q[nq].k = "continuation-token"; q[nq].v = bd->cursor; nq++; }
        if (obj_s3_signed_request(ctx->rt, &st, "GET", "", q, nq, NULL, 0, NULL, 0,
                &status, &rhdrs, &rbody, &rbody_len, &errmsg) != 0) {
            if (s3_prefix) duckdb_free(s3_prefix);
            duckdb_free(d);
            ducknng_obj_store_reset(&st);
            duckdb_init_set_error(info, errmsg ? errmsg : "ducknng: S3 ListObjectsV2 failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        if (s3_prefix) duckdb_free(s3_prefix);
        if (rhdrs) duckdb_free(rhdrs);
        if (status < 200 || status >= 300) {
            char msg[128];
            snprintf(msg, sizeof(msg), "ducknng: S3 ListObjectsV2 returned HTTP %u", (unsigned)status);
            if (rbody) duckdb_free(rbody);
            duckdb_free(d);
            ducknng_obj_store_reset(&st);
            duckdb_init_set_error(info, msg);
            return;
        }
        if (rbody && rbody_len > 0) {
            char *xml = (char *)duckdb_malloc(rbody_len + 1);
            if (xml) {
                const char *xml_end, *cur, *next_tok_pos;
                char *next_token = NULL;
                size_t strip_len = (st.prefix && st.prefix[0]) ? strlen(st.prefix) : 0;
                memcpy(xml, rbody, rbody_len);
                xml[rbody_len] = '\0';
                xml_end = xml + rbody_len;
                obj_xml_extract_tag(xml, xml_end, "NextContinuationToken", &next_token, &next_tok_pos);
                cur = xml;
                while (cur < xml_end) {
                    const char *cs = obj_find_bounded(cur, xml_end, "<Contents>");
                    const char *ce;
                    char *k = NULL, *szs = NULL, *et = NULL, *lm = NULL;
                    const char *rel_k;
                    if (!cs) break;
                    ce = obj_find_bounded(cs, xml_end, "</Contents>");
                    if (!ce) break;
                    obj_xml_extract_tag(cs, ce, "Key", &k, NULL);
                    obj_xml_extract_tag(cs, ce, "Size", &szs, NULL);
                    obj_xml_extract_tag(cs, ce, "ETag", &et, NULL);
                    obj_xml_extract_tag(cs, ce, "LastModified", &lm, NULL);
                    if (k) {
                        int include_row = 1;
                        rel_k = k;
                        if (strip_len > 0) {
                            if (strncmp(rel_k, st.prefix, strip_len) == 0 && rel_k[strip_len] == '/') {
                                rel_k += strip_len + 1;
                            } else {
                                include_row = 0;
                            }
                        }
                        if (include_row && rel_k[0]) {
                            (void)obj_ls_list_push(&d->list, rel_k,
                                szs ? (int64_t)strtoll(szs, NULL, 10) : 0,
                                et ? et : "",
                                lm ? obj_parse_iso8601_ms(lm) : 0,
                                next_token);
                        }
                    }
                    if (k) duckdb_free(k);
                    if (szs) duckdb_free(szs);
                    if (et) duckdb_free(et);
                    if (lm) duckdb_free(lm);
                    cur = ce + 11;
                }
                if (next_token) duckdb_free(next_token);
                duckdb_free(xml);
            }
        }
        if (rbody) duckdb_free(rbody);
    }
    ducknng_obj_store_reset(&st);
    duckdb_init_set_max_threads(info, 1);
    duckdb_init_set_init_data(info, d, destroy_obj_ls_init);
}

static void ducknng_obj_ls_scan(duckdb_function_info info, duckdb_data_chunk output) {
    obj_ls_init_data *d = (obj_ls_init_data *)duckdb_function_get_init_data(info);
    idx_t cap = duckdb_vector_size();
    idx_t n = 0;
    int64_t *sz = (int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 1));
    int64_t *mt = (int64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 3));
    duckdb_vector nc_vec = duckdb_data_chunk_get_vector(output, 4);
    while (d->offset < d->list.count && n < cap) {
        obj_ls_row *r = &d->list.rows[d->offset++];
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 0), n, r->key);
        sz[n] = r->size;
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 2), n, r->etag);
        mt[n] = r->mtime_ms;
        if (r->next_cursor && r->next_cursor[0]) {
            duckdb_vector_assign_string_element(nc_vec, n, r->next_cursor);
        } else {
            set_null(nc_vec, n);
        }
        n++;
    }
    duckdb_data_chunk_set_size(output, n);
}

/* ---- Verb 3: ducknng_obj_get(store, key) and ducknng_obj_get_file(store, key, local_dst) ---- */

static void ducknng_obj_get_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;
    bool *found_out = (bool *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 0));
    duckdb_vector body_vec = duckdb_struct_vector_get_child(output, 1);
    int64_t *size_out = (int64_t *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 2));
    duckdb_vector etag_vec = duckdb_struct_vector_get_child(output, 3);
    duckdb_vector sha_vec = duckdb_struct_vector_get_child(output, 4);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *sname = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *key = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        ducknng_obj_store st;
        char *errmsg = NULL;
        if (obj_validate_key(key, &errmsg) != 0 || obj_find_store_copy(ctx->rt, sname, &st, &errmsg) != 0) {
            if (sname) duckdb_free(sname);
            if (key) duckdb_free(key);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: obj_get failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_free(sname);
        if (!st.is_s3) {
            char *full = obj_local_join(st.root_uri, key);
            struct stat fst;
            FILE *fp;
            uint8_t *buf = NULL;
            char hex[65], etag[70];
            if (!full || stat(full, &fst) != 0 || !S_ISREG(fst.st_mode)) {
                if (full) duckdb_free(full);
                found_out[row] = false;
                set_null(body_vec, row);
                size_out[row] = 0;
                duckdb_vector_assign_string_element(etag_vec, row, "");
                duckdb_vector_assign_string_element(sha_vec, row, "");
            } else {
                if ((uint64_t)fst.st_size > DUCKNNG_OBJ_MAX_GET_BYTES) {
                    duckdb_free(full); duckdb_free(key); ducknng_obj_store_reset(&st);
                    duckdb_scalar_function_set_error(info, "ducknng: object exceeds 64 MiB; use ducknng_obj_get_file()");
                    return;
                }
                fp = fopen(full, "rb");
                duckdb_free(full);
                if (!fp) {
                    found_out[row] = false; set_null(body_vec, row); size_out[row] = 0;
                    duckdb_vector_assign_string_element(etag_vec, row, "");
                    duckdb_vector_assign_string_element(sha_vec, row, "");
                } else {
                    if (fst.st_size > 0) {
                        buf = (uint8_t *)duckdb_malloc((size_t)fst.st_size);
                        if (!buf || fread(buf, 1, (size_t)fst.st_size, fp) != (size_t)fst.st_size) {
                            if (buf) duckdb_free(buf);
                            fclose(fp); duckdb_free(key); ducknng_obj_store_reset(&st);
                            duckdb_scalar_function_set_error(info, "ducknng: failed reading local object");
                            return;
                        }
                    }
                    fclose(fp);
                    obj_sha256_bytes(buf, (size_t)fst.st_size, hex);
                    snprintf(etag, sizeof(etag), "\"%s\"", hex);
                    found_out[row] = true;
                    assign_blob(body_vec, row, buf ? buf : (const uint8_t *)"", (idx_t)fst.st_size);
                    size_out[row] = (int64_t)fst.st_size;
                    duckdb_vector_assign_string_element(etag_vec, row, etag);
                    duckdb_vector_assign_string_element(sha_vec, row, hex);
                    if (buf) duckdb_free(buf);
                }
            }
        } else {
            char *s3k = obj_s3_full_key(&st, key);
            uint16_t status = 0;
            char *rhdrs = NULL;
            uint8_t *rbody = NULL;
            size_t rbody_len = 0;
            if (!s3k || obj_s3_signed_request(ctx->rt, &st, "GET", s3k, NULL, 0, NULL, 0, NULL, 0,
                    &status, &rhdrs, &rbody, &rbody_len, &errmsg) != 0) {
                if (s3k) duckdb_free(s3k);
                duckdb_free(key); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: S3 GET failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            duckdb_free(s3k);
            if (status == 404) {
                found_out[row] = false; set_null(body_vec, row); size_out[row] = 0;
                duckdb_vector_assign_string_element(etag_vec, row, "");
                duckdb_vector_assign_string_element(sha_vec, row, "");
            } else if (status >= 200 && status < 300) {
                char hex[65];
                char *et = NULL;
                if (rbody_len > DUCKNNG_OBJ_MAX_GET_BYTES) {
                    if (rhdrs) duckdb_free(rhdrs);
                    if (rbody) duckdb_free(rbody);
                    duckdb_free(key); ducknng_obj_store_reset(&st);
                    duckdb_scalar_function_set_error(info, "ducknng: object exceeds 64 MiB; use ducknng_obj_get_file()");
                    return;
                }
                obj_sha256_bytes(rbody, rbody_len, hex);
                found_out[row] = true;
                assign_blob(body_vec, row, rbody ? rbody : (const uint8_t *)"", (idx_t)rbody_len);
                size_out[row] = (int64_t)rbody_len;
                if (rhdrs && ducknng_http_headers_json_get_header(rhdrs, "etag", 0, &et, NULL) == 1 && et) {
                    duckdb_vector_assign_string_element(etag_vec, row, et);
                    duckdb_free(et);
                } else {
                    duckdb_vector_assign_string_element(etag_vec, row, "");
                }
                duckdb_vector_assign_string_element(sha_vec, row, hex);
            } else {
                char msg[128];
                snprintf(msg, sizeof(msg), "ducknng: S3 GET returned HTTP %u", (unsigned)status);
                if (rhdrs) duckdb_free(rhdrs);
                if (rbody) duckdb_free(rbody);
                duckdb_free(key); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, msg);
                return;
            }
            if (rhdrs) duckdb_free(rhdrs);
            if (rbody) duckdb_free(rbody);
        }
        duckdb_free(key);
        ducknng_obj_store_reset(&st);
    }
}

static void ducknng_obj_get_file_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;
    bool *found_out = (bool *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 0));
    int64_t *bytes_out = (int64_t *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 1));
    duckdb_vector etag_vec = duckdb_struct_vector_get_child(output, 2);
    duckdb_vector sha_vec = duckdb_struct_vector_get_child(output, 3);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *sname = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *key = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        char *dst = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 2), row);
        ducknng_obj_store st;
        char *errmsg = NULL;
        if (!dst || !dst[0] || obj_validate_key(key, &errmsg) != 0 ||
            obj_find_store_copy(ctx->rt, sname, &st, &errmsg) != 0) {
            if (sname) duckdb_free(sname);
            if (key) duckdb_free(key);
            if (dst) duckdb_free(dst);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: obj_get_file failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_free(sname);
        if (obj_ensure_parent_dir(dst) != 0) {
            duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
            duckdb_scalar_function_set_error(info, "ducknng: could not create destination parent directory");
            return;
        }
        if (!st.is_s3) {
            char *full = obj_local_join(st.root_uri, key);
            struct stat fst;
            FILE *in = NULL;
            if (full && stat(full, &fst) == 0 && S_ISREG(fst.st_mode)) {
                in = fopen(full, "rb");
            }
            if (full) duckdb_free(full);
            if (!in) {
                found_out[row] = false; bytes_out[row] = 0;
                duckdb_vector_assign_string_element(etag_vec, row, "");
                duckdb_vector_assign_string_element(sha_vec, row, "");
            } else {
                char *tmp = obj_local_temp_path(dst);
                FILE *out_fp = obj_open_excl_temp(tmp);
                uint8_t *buf = (uint8_t *)duckdb_malloc(DUCKNNG_OBJ_STREAM_BUF);
                mbedtls_sha256_context sha;
                unsigned char digest[32];
                char hex[65], etag[70];
                int64_t total = 0;
                size_t n;
                int io_err = 0;
                if (!tmp || !out_fp || !buf) {
                    if (out_fp) fclose(out_fp);
                    if (tmp) { (void)ducknng_remove_file(tmp); duckdb_free(tmp); }
                    if (buf) duckdb_free(buf);
                    fclose(in); duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                    duckdb_scalar_function_set_error(info, "ducknng: obj_get_file allocation/open failed");
                    return;
                }
                mbedtls_sha256_init(&sha);
                mbedtls_sha256_starts(&sha, 0);
                while ((n = fread(buf, 1, DUCKNNG_OBJ_STREAM_BUF, in)) > 0) {
                    mbedtls_sha256_update(&sha, buf, n);
                    if (fwrite(buf, 1, n, out_fp) != n) {
                        io_err = 1;
                        break;
                    }
                    total += (int64_t)n;
                }
                if (ferror(in)) io_err = 1;
                mbedtls_sha256_finish(&sha, digest);
                mbedtls_sha256_free(&sha);
                if (fclose(out_fp) != 0) io_err = 1;
                fclose(in);
                duckdb_free(buf);
                if (io_err) {
                    (void)ducknng_remove_file(tmp); duckdb_free(tmp);
                    duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                    duckdb_scalar_function_set_error(info, "ducknng: obj_get_file I/O failed");
                    return;
                }
                if (obj_atomic_rename(tmp, dst) != 0) {
                    (void)ducknng_remove_file(tmp); duckdb_free(tmp);
                    duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                    duckdb_scalar_function_set_error(info, "ducknng: obj_get_file atomic rename failed");
                    return;
                }
                duckdb_free(tmp);
                obj_hex_encode(digest, 32, hex);
                snprintf(etag, sizeof(etag), "\"%s\"", hex);
                found_out[row] = true;
                bytes_out[row] = total;
                duckdb_vector_assign_string_element(etag_vec, row, etag);
                duckdb_vector_assign_string_element(sha_vec, row, hex);
            }
        } else {
            /* S3 streaming download via HEAD + 16 MiB Range GETs (If-Match pinned to etag). */
            char *s3k = obj_s3_full_key(&st, key);
            uint16_t status = 0;
            char *rhdrs = NULL, *et = NULL, *cl = NULL;
            uint8_t *rbody = NULL;
            size_t rbody_len = 0;
            int64_t obj_size = -1;
            if (!s3k || obj_s3_signed_request(ctx->rt, &st, "HEAD", s3k, NULL, 0, NULL, 0, NULL, 0,
                    &status, &rhdrs, &rbody, &rbody_len, &errmsg) != 0) {
                if (s3k) duckdb_free(s3k);
                duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: S3 HEAD failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            if (rbody) duckdb_free(rbody);
            if (status == 404) {
                if (rhdrs) duckdb_free(rhdrs);
                duckdb_free(s3k);
                found_out[row] = false; bytes_out[row] = 0;
                duckdb_vector_assign_string_element(etag_vec, row, "");
                duckdb_vector_assign_string_element(sha_vec, row, "");
            } else if (status < 200 || status >= 300) {
                char msg[128];
                snprintf(msg, sizeof(msg), "ducknng: S3 HEAD returned HTTP %u", (unsigned)status);
                if (rhdrs) duckdb_free(rhdrs);
                duckdb_free(s3k); duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, msg);
                return;
            } else {
                char *tmp;
                FILE *out_fp;
                mbedtls_sha256_context sha;
                unsigned char digest[32];
                char hex[65];
                int64_t offset = 0;
                if (rhdrs) {
                    if (ducknng_http_headers_json_get_header(rhdrs, "content-length", 0, &cl, NULL) == 1 && cl) {
                        char *ep = NULL;
                        long long parsed = strtoll(cl, &ep, 10);
                        if (ep && *ep == '\0' && parsed >= 0) obj_size = (int64_t)parsed;
                        duckdb_free(cl);
                    }
                    (void)ducknng_http_headers_json_get_header(rhdrs, "etag", 0, &et, NULL);
                    duckdb_free(rhdrs);
                }
                if (obj_size < 0) {
                    if (et) duckdb_free(et);
                    duckdb_free(s3k); duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                    duckdb_scalar_function_set_error(info, "ducknng: S3 HEAD missing valid Content-Length");
                    return;
                }
                tmp = obj_local_temp_path(dst);
                out_fp = obj_open_excl_temp(tmp);
                if (!tmp || !out_fp) {
                    if (out_fp) fclose(out_fp);
                    if (tmp) { (void)ducknng_remove_file(tmp); duckdb_free(tmp); }
                    if (et) duckdb_free(et);
                    duckdb_free(s3k); duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                    duckdb_scalar_function_set_error(info, "ducknng: could not open temp destination");
                    return;
                }
                mbedtls_sha256_init(&sha);
                mbedtls_sha256_starts(&sha, 0);
                while (offset < obj_size) {
                    int64_t end = offset + (int64_t)DUCKNNG_OBJ_S3_PART_SIZE - 1;
                    char range_val[64];
                    obj_kv eh[2];
                    size_t neh = 0;
                    uint16_t cst = 0;
                    char *chdrs = NULL;
                    uint8_t *cbody = NULL;
                    size_t cbody_len = 0;
                    if (end >= obj_size) end = obj_size - 1;
                    snprintf(range_val, sizeof(range_val), "bytes=%lld-%lld",
                             (long long)offset, (long long)end);
                    eh[neh].k = "range"; eh[neh].v = range_val; neh++;
                    if (et && et[0]) { eh[neh].k = "if-match"; eh[neh].v = et; neh++; }
                    if (obj_s3_signed_request(ctx->rt, &st, "GET", s3k, NULL, 0, eh, neh, NULL, 0,
                            &cst, &chdrs, &cbody, &cbody_len, &errmsg) != 0 ||
                        (cst != 200 && cst != 206) || (int64_t)cbody_len != (end - offset + 1)) {
                        mbedtls_sha256_free(&sha);
                        fclose(out_fp);
                        (void)ducknng_remove_file(tmp); duckdb_free(tmp);
                        if (chdrs) duckdb_free(chdrs);
                        if (cbody) duckdb_free(cbody);
                        if (et) duckdb_free(et);
                        duckdb_free(s3k); duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                        duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: S3 range GET failed");
                        if (errmsg) duckdb_free(errmsg);
                        return;
                    }
                    mbedtls_sha256_update(&sha, cbody, cbody_len);
                    if (fwrite(cbody, 1, cbody_len, out_fp) != cbody_len) {
                        mbedtls_sha256_free(&sha);
                        fclose(out_fp);
                        (void)ducknng_remove_file(tmp); duckdb_free(tmp);
                        if (chdrs) duckdb_free(chdrs);
                        if (cbody) duckdb_free(cbody);
                        if (et) duckdb_free(et);
                        duckdb_free(s3k); duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                        duckdb_scalar_function_set_error(info, "ducknng: local write failed during S3 get_file");
                        return;
                    }
                    if (chdrs) duckdb_free(chdrs);
                    if (cbody) duckdb_free(cbody);
                    offset += (int64_t)cbody_len;
                }
                mbedtls_sha256_finish(&sha, digest);
                mbedtls_sha256_free(&sha);
                if (fclose(out_fp) != 0 || obj_atomic_rename(tmp, dst) != 0) {
                    (void)ducknng_remove_file(tmp); duckdb_free(tmp);
                    if (et) duckdb_free(et);
                    duckdb_free(s3k); duckdb_free(key); duckdb_free(dst); ducknng_obj_store_reset(&st);
                    duckdb_scalar_function_set_error(info, "ducknng: finalize failed after S3 get_file");
                    return;
                }
                duckdb_free(tmp);
                duckdb_free(s3k);
                obj_hex_encode(digest, 32, hex);
                found_out[row] = true;
                bytes_out[row] = obj_size;
                duckdb_vector_assign_string_element(etag_vec, row, et ? et : "");
                duckdb_vector_assign_string_element(sha_vec, row, hex);
                if (et) duckdb_free(et);
            }
        }
        duckdb_free(key);
        duckdb_free(dst);
        ducknng_obj_store_reset(&st);
    }
}

/* ---- Verb 4: ducknng_obj_put(store, key, body [, if_none_match [, if_match]]) ---- */

static void ducknng_obj_put_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    bool *ok_out = (bool *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 0));
    bool *conflict_out = (bool *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 1));
    duckdb_vector etag_vec = duckdb_struct_vector_get_child(output, 2);
    int64_t *bytes_out = (int64_t *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 3));
    duckdb_vector sha_vec = duckdb_struct_vector_get_child(output, 4);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *sname = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *key = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        idx_t blen = 0;
        uint8_t *body = NULL;
        char *if_nm = (ncols >= 4 && !arg_is_null(duckdb_data_chunk_get_vector(input, 3), row))
            ? arg_varchar_dup(duckdb_data_chunk_get_vector(input, 3), row) : NULL;
        char *if_m = (ncols >= 5 && !arg_is_null(duckdb_data_chunk_get_vector(input, 4), row))
            ? arg_varchar_dup(duckdb_data_chunk_get_vector(input, 4), row) : NULL;
        ducknng_obj_store st;
        char *errmsg = NULL;
        char hex[65];

        if (arg_is_null(duckdb_data_chunk_get_vector(input, 2), row)) {
            if (sname) duckdb_free(sname);
            if (key) duckdb_free(key);
            if (if_nm) duckdb_free(if_nm);
            if (if_m) duckdb_free(if_m);
            duckdb_scalar_function_set_error(info, "ducknng: obj_put body must not be NULL");
            return;
        }
        body = arg_blob_dup(duckdb_data_chunk_get_vector(input, 2), row, &blen);
        if ((!body && blen > 0) || obj_validate_key(key, &errmsg) != 0 ||
            obj_find_store_copy(ctx->rt, sname, &st, &errmsg) != 0) {
            if (sname) duckdb_free(sname);
            if (key) duckdb_free(key);
            if (body) duckdb_free(body);
            if (if_nm) duckdb_free(if_nm);
            if (if_m) duckdb_free(if_m);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: obj_put failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_free(sname);
        obj_sha256_bytes(body, (size_t)blen, hex);

        if (!st.is_s3) {
            char *dst = obj_local_join(st.root_uri, key);
            char *tmp;
            FILE *fp;
            int conflict = 0;
            char etag[70];
            if (!dst || obj_ensure_parent_dir(dst) != 0) {
                if (dst) duckdb_free(dst);
                if (body) duckdb_free(body);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                duckdb_free(key); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, "ducknng: failed to prepare local object path");
                return;
            }
            tmp = obj_local_temp_path(dst);
            fp = obj_open_excl_temp(tmp);
            if (!tmp || !fp || (blen > 0 && fwrite(body, 1, (size_t)blen, fp) != (size_t)blen) ||
                fclose(fp) != 0) {
                if (!tmp || !fp) { if (fp) fclose(fp); }
                if (tmp) { (void)ducknng_remove_file(tmp); duckdb_free(tmp); }
                duckdb_free(dst);
                if (body) duckdb_free(body);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                duckdb_free(key); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, "ducknng: local obj_put write failed");
                return;
            }
            if (obj_local_commit_temp(st.root_uri, tmp, dst, if_nm, if_m, &conflict, &errmsg) != 0) {
                (void)ducknng_remove_file(tmp); duckdb_free(tmp); duckdb_free(dst);
                if (body) duckdb_free(body);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                duckdb_free(key); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: local obj_put commit failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            duckdb_free(tmp);
            duckdb_free(dst);
            snprintf(etag, sizeof(etag), "\"%s\"", hex);
            ok_out[row] = conflict ? false : true;
            conflict_out[row] = conflict ? true : false;
            duckdb_vector_assign_string_element(etag_vec, row, conflict ? "" : etag);
            bytes_out[row] = conflict ? 0 : (int64_t)blen;
            duckdb_vector_assign_string_element(sha_vec, row, conflict ? "" : hex);
        } else {
            char *s3k = obj_s3_full_key(&st, key);
            obj_kv eh[2];
            size_t neh = 0;
            uint16_t status = 0;
            char *rhdrs = NULL;
            uint8_t *rbody = NULL;
            size_t rbody_len = 0;
            if (if_nm && if_nm[0]) { eh[neh].k = "if-none-match"; eh[neh].v = if_nm; neh++; }
            if (if_m && if_m[0]) { eh[neh].k = "if-match"; eh[neh].v = if_m; neh++; }
            if (!s3k || obj_s3_signed_request(ctx->rt, &st, "PUT", s3k, NULL, 0, eh, neh,
                    body, (size_t)blen, &status, &rhdrs, &rbody, &rbody_len, &errmsg) != 0) {
                if (s3k) duckdb_free(s3k);
                if (body) duckdb_free(body);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                duckdb_free(key); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: S3 PUT failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            duckdb_free(s3k);
            if (rbody) duckdb_free(rbody);
            if (status == 412 || status == 409) {
                ok_out[row] = false;
                conflict_out[row] = true;
                duckdb_vector_assign_string_element(etag_vec, row, "");
                bytes_out[row] = 0;
                duckdb_vector_assign_string_element(sha_vec, row, "");
            } else if (status >= 200 && status < 300) {
                char *et = NULL;
                ok_out[row] = true;
                conflict_out[row] = false;
                if (rhdrs && ducknng_http_headers_json_get_header(rhdrs, "etag", 0, &et, NULL) == 1 && et) {
                    duckdb_vector_assign_string_element(etag_vec, row, et);
                    duckdb_free(et);
                } else {
                    duckdb_vector_assign_string_element(etag_vec, row, "");
                }
                bytes_out[row] = (int64_t)blen;
                duckdb_vector_assign_string_element(sha_vec, row, hex);
            } else {
                char msg[128];
                snprintf(msg, sizeof(msg), "ducknng: S3 PUT returned HTTP %u", (unsigned)status);
                if (rhdrs) duckdb_free(rhdrs);
                if (body) duckdb_free(body);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                duckdb_free(key); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, msg);
                return;
            }
            if (rhdrs) duckdb_free(rhdrs);
        }
        if (body) duckdb_free(body);
        if (if_nm) duckdb_free(if_nm);
        if (if_m) duckdb_free(if_m);
        duckdb_free(key);
        ducknng_obj_store_reset(&st);
    }
}

/* ---- Verb 5: ducknng_obj_put_file(store, key, local_src [, if_none_match [, if_match]]) ---- */

static void ducknng_obj_put_file_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    bool *ok_out = (bool *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 0));
    bool *conflict_out = (bool *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 1));
    duckdb_vector etag_vec = duckdb_struct_vector_get_child(output, 2);
    int64_t *bytes_out = (int64_t *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 3));
    duckdb_vector sha_vec = duckdb_struct_vector_get_child(output, 4);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *sname = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *key = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        char *src = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 2), row);
        char *if_nm = (ncols >= 4 && !arg_is_null(duckdb_data_chunk_get_vector(input, 3), row))
            ? arg_varchar_dup(duckdb_data_chunk_get_vector(input, 3), row) : NULL;
        char *if_m = (ncols >= 5 && !arg_is_null(duckdb_data_chunk_get_vector(input, 4), row))
            ? arg_varchar_dup(duckdb_data_chunk_get_vector(input, 4), row) : NULL;
        ducknng_obj_store st;
        struct stat sst;
        char *errmsg = NULL;

        if (!src || !src[0] || obj_validate_key(key, &errmsg) != 0 ||
            obj_find_store_copy(ctx->rt, sname, &st, &errmsg) != 0) {
            if (sname) duckdb_free(sname);
            if (key) duckdb_free(key);
            if (src) duckdb_free(src);
            if (if_nm) duckdb_free(if_nm);
            if (if_m) duckdb_free(if_m);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: obj_put_file failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_free(sname);
        if (stat(src, &sst) != 0 || !S_ISREG(sst.st_mode)) {
            duckdb_free(key); duckdb_free(src);
            if (if_nm) duckdb_free(if_nm);
            if (if_m) duckdb_free(if_m);
            ducknng_obj_store_reset(&st);
            duckdb_scalar_function_set_error(info, "ducknng: local source file does not exist");
            return;
        }

        if (!st.is_s3) {
            char *dst = obj_local_join(st.root_uri, key);
            char *tmp = dst ? obj_local_temp_path(dst) : NULL;
            FILE *in = fopen(src, "rb");
            FILE *out_fp = NULL;
            uint8_t *buf = (uint8_t *)duckdb_malloc(DUCKNNG_OBJ_STREAM_BUF);
            mbedtls_sha256_context sha;
            unsigned char digest[32];
            char hex[65], etag[70];
            int64_t total = 0;
            size_t n;
            int conflict = 0;
            int io_err = 0;

            if (dst && obj_ensure_parent_dir(dst) == 0 && tmp) out_fp = obj_open_excl_temp(tmp);
            if (!dst || !tmp || !in || !out_fp || !buf) {
                if (in) fclose(in);
                if (out_fp) fclose(out_fp);
                if (tmp) { (void)ducknng_remove_file(tmp); duckdb_free(tmp); }
                if (dst) duckdb_free(dst);
                if (buf) duckdb_free(buf);
                duckdb_free(key); duckdb_free(src);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, "ducknng: local obj_put_file open failed");
                return;
            }
            mbedtls_sha256_init(&sha);
            mbedtls_sha256_starts(&sha, 0);
            while ((n = fread(buf, 1, DUCKNNG_OBJ_STREAM_BUF, in)) > 0) {
                mbedtls_sha256_update(&sha, buf, n);
                if (fwrite(buf, 1, n, out_fp) != n) {
                    io_err = 1;
                    break;
                }
                total += (int64_t)n;
            }
            if (ferror(in)) io_err = 1;
            mbedtls_sha256_finish(&sha, digest);
            mbedtls_sha256_free(&sha);
            fclose(in);
            if (fclose(out_fp) != 0) io_err = 1;
            duckdb_free(buf);
            if (io_err) {
                (void)ducknng_remove_file(tmp); duckdb_free(tmp); duckdb_free(dst);
                duckdb_free(key); duckdb_free(src);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, "ducknng: local obj_put_file I/O failed");
                return;
            }
            if (obj_local_commit_temp(st.root_uri, tmp, dst, if_nm, if_m, &conflict, &errmsg) != 0) {
                (void)ducknng_remove_file(tmp); duckdb_free(tmp); duckdb_free(dst);
                duckdb_free(key); duckdb_free(src);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: local obj_put_file commit failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            duckdb_free(tmp);
            duckdb_free(dst);
            obj_hex_encode(digest, 32, hex);
            snprintf(etag, sizeof(etag), "\"%s\"", hex);
            ok_out[row] = conflict ? false : true;
            conflict_out[row] = conflict ? true : false;
            duckdb_vector_assign_string_element(etag_vec, row, conflict ? "" : etag);
            bytes_out[row] = conflict ? 0 : total;
            duckdb_vector_assign_string_element(sha_vec, row, conflict ? "" : hex);
        } else if ((uint64_t)sst.st_size <= DUCKNNG_OBJ_S3_SINGLE_MAX) {
            /* Single PUT for files <= 32 MiB */
            FILE *in = fopen(src, "rb");
            uint8_t *buf = sst.st_size > 0 ? (uint8_t *)duckdb_malloc((size_t)sst.st_size) : NULL;
            char *s3k = obj_s3_full_key(&st, key);
            obj_kv eh[2];
            size_t neh = 0;
            uint16_t status = 0;
            char *rhdrs = NULL;
            uint8_t *rbody = NULL;
            size_t rbody_len = 0;
            char hex[65];

            if (!in || (sst.st_size > 0 && (!buf || fread(buf, 1, (size_t)sst.st_size, in) != (size_t)sst.st_size)) || !s3k) {
                if (in) fclose(in);
                if (buf) duckdb_free(buf);
                if (s3k) duckdb_free(s3k);
                duckdb_free(key); duckdb_free(src);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, "ducknng: failed reading local file for S3 put_file");
                return;
            }
            fclose(in);
            obj_sha256_bytes(buf, (size_t)sst.st_size, hex);
            if (if_nm && if_nm[0]) { eh[neh].k = "if-none-match"; eh[neh].v = if_nm; neh++; }
            if (if_m && if_m[0]) { eh[neh].k = "if-match"; eh[neh].v = if_m; neh++; }
            if (obj_s3_signed_request(ctx->rt, &st, "PUT", s3k, NULL, 0, eh, neh,
                    buf, (size_t)sst.st_size, &status, &rhdrs, &rbody, &rbody_len, &errmsg) != 0) {
                if (buf) duckdb_free(buf);
                duckdb_free(s3k); duckdb_free(key); duckdb_free(src);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: S3 put_file failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            if (buf) duckdb_free(buf);
            duckdb_free(s3k);
            if (rbody) duckdb_free(rbody);
            if (status == 412 || status == 409) {
                ok_out[row] = false; conflict_out[row] = true;
                duckdb_vector_assign_string_element(etag_vec, row, "");
                bytes_out[row] = 0;
                duckdb_vector_assign_string_element(sha_vec, row, "");
            } else if (status >= 200 && status < 300) {
                char *et = NULL;
                ok_out[row] = true; conflict_out[row] = false;
                if (rhdrs && ducknng_http_headers_json_get_header(rhdrs, "etag", 0, &et, NULL) == 1 && et) {
                    duckdb_vector_assign_string_element(etag_vec, row, et);
                    duckdb_free(et);
                } else {
                    duckdb_vector_assign_string_element(etag_vec, row, "");
                }
                bytes_out[row] = (int64_t)sst.st_size;
                duckdb_vector_assign_string_element(sha_vec, row, hex);
            } else {
                char msg[128];
                snprintf(msg, sizeof(msg), "ducknng: S3 put_file returned HTTP %u", (unsigned)status);
                if (rhdrs) duckdb_free(rhdrs);
                duckdb_free(key); duckdb_free(src);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, msg);
                return;
            }
            if (rhdrs) duckdb_free(rhdrs);
        } else {
            /* S3 Multipart Upload for files > 32 MiB (streams 16 MiB parts). */
            char *s3k = obj_s3_full_key(&st, key);
            obj_kv q_init[1] = {{"uploads", ""}};
            uint16_t status = 0;
            char *rhdrs = NULL, *upload_id = NULL;
            uint8_t *rbody = NULL, *part_buf = NULL;
            size_t rbody_len = 0;
            FILE *in = NULL;
            obj_sbuf complete_xml = {0};
            mbedtls_sha256_context sha;
            unsigned char digest[32];
            char hex[65];
            int part_num = 0;
            int64_t total = 0;
            int failed = 0;

            if (!s3k || obj_s3_signed_request(ctx->rt, &st, "POST", s3k, q_init, 1, NULL, 0, NULL, 0,
                    &status, &rhdrs, &rbody, &rbody_len, &errmsg) != 0 || status < 200 || status >= 300) {
                if (rhdrs) duckdb_free(rhdrs);
                if (rbody) duckdb_free(rbody);
                if (s3k) duckdb_free(s3k);
                duckdb_free(key); duckdb_free(src);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: S3 CreateMultipartUpload failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            if (rhdrs) duckdb_free(rhdrs);
            if (rbody && rbody_len > 0) {
                char *xml = (char *)duckdb_malloc(rbody_len + 1);
                if (xml) {
                    memcpy(xml, rbody, rbody_len); xml[rbody_len] = '\0';
                    obj_xml_extract_tag(xml, xml + rbody_len, "UploadId", &upload_id, NULL);
                    duckdb_free(xml);
                }
            }
            if (rbody) duckdb_free(rbody);
            in = fopen(src, "rb");
            part_buf = (uint8_t *)duckdb_malloc(DUCKNNG_OBJ_S3_PART_SIZE);
            if (!upload_id || !upload_id[0] || !in || !part_buf ||
                obj_sbuf_append(&complete_xml, "<CompleteMultipartUpload>") != 0) {
                failed = 1;
            } else {
                mbedtls_sha256_init(&sha);
                mbedtls_sha256_starts(&sha, 0);
                for (;;) {
                    size_t n = fread(part_buf, 1, DUCKNNG_OBJ_S3_PART_SIZE, in);
                    char pnum_s[16];
                    obj_kv qp[2];
                    uint16_t pst = 0;
                    char *phdrs = NULL, *pet = NULL;
                    uint8_t *pbody = NULL;
                    size_t pbody_len = 0;
                    if (n == 0) break;
                    part_num++;
                    total += (int64_t)n;
                    mbedtls_sha256_update(&sha, part_buf, n);
                    snprintf(pnum_s, sizeof(pnum_s), "%d", part_num);
                    qp[0].k = "partNumber"; qp[0].v = pnum_s;
                    qp[1].k = "uploadId"; qp[1].v = upload_id;
                    if (obj_s3_signed_request(ctx->rt, &st, "PUT", s3k, qp, 2, NULL, 0,
                            part_buf, n, &pst, &phdrs, &pbody, &pbody_len, &errmsg) != 0 ||
                        pst < 200 || pst >= 300 ||
                        !phdrs || ducknng_http_headers_json_get_header(phdrs, "etag", 0, &pet, NULL) != 1 || !pet) {
                        if (phdrs) duckdb_free(phdrs);
                        if (pbody) duckdb_free(pbody);
                        if (pet) duckdb_free(pet);
                        failed = 1;
                        break;
                    }
                    if (obj_sbuf_append(&complete_xml, "<Part><PartNumber>") != 0 ||
                        obj_sbuf_append(&complete_xml, pnum_s) != 0 ||
                        obj_sbuf_append(&complete_xml, "</PartNumber><ETag>") != 0 ||
                        obj_sbuf_append_xml_escaped(&complete_xml, pet) != 0 ||
                        obj_sbuf_append(&complete_xml, "</ETag></Part>") != 0) {
                        failed = 1;
                    }
                    duckdb_free(pet);
                    duckdb_free(phdrs);
                    if (pbody) duckdb_free(pbody);
                    if (failed) break;
                }
                if (ferror(in)) failed = 1;
                mbedtls_sha256_finish(&sha, digest);
                mbedtls_sha256_free(&sha);
                if (!failed && obj_sbuf_append(&complete_xml, "</CompleteMultipartUpload>") != 0) failed = 1;
            }
            if (in) fclose(in);
            if (part_buf) duckdb_free(part_buf);
            if (!failed) {
                obj_kv qc[1] = {{"uploadId", upload_id}};
                obj_kv eh[2];
                size_t neh = 0;
                uint16_t cst = 0;
                char *chdrs = NULL;
                uint8_t *cbody = NULL;
                size_t cbody_len = 0;
                if (if_nm && if_nm[0]) { eh[neh].k = "if-none-match"; eh[neh].v = if_nm; neh++; }
                if (if_m && if_m[0]) { eh[neh].k = "if-match"; eh[neh].v = if_m; neh++; }
                if (obj_s3_signed_request(ctx->rt, &st, "POST", s3k, qc, 1, eh, neh,
                        (const uint8_t *)complete_xml.data, complete_xml.len,
                        &cst, &chdrs, &cbody, &cbody_len, &errmsg) != 0) {
                    failed = 1;
                } else if (cst == 412 || cst == 409) {
                    /* Abort the orphaned multipart upload on CAS conflict. */
                    if (upload_id && upload_id[0]) {
                        obj_kv qa[1] = {{"uploadId", upload_id}};
                        uint16_t ast = 0; char *ah = NULL; uint8_t *ab = NULL; size_t abl = 0;
                        (void)obj_s3_signed_request(ctx->rt, &st, "DELETE", s3k, qa, 1, NULL, 0, NULL, 0,
                            &ast, &ah, &ab, &abl, NULL);
                        if (ah) duckdb_free(ah);
                        if (ab) duckdb_free(ab);
                    }
                    ok_out[row] = false; conflict_out[row] = true;
                    duckdb_vector_assign_string_element(etag_vec, row, "");
                    bytes_out[row] = 0;
                    duckdb_vector_assign_string_element(sha_vec, row, "");
                } else if (cst >= 200 && cst < 300) {
                    char *et = NULL;
                    int has_err_tag = 0;
                    if (cbody && cbody_len > 0) {
                        char *xml = (char *)duckdb_malloc(cbody_len + 1);
                        if (xml) {
                            memcpy(xml, cbody, cbody_len); xml[cbody_len] = '\0';
                            if (obj_find_bounded(xml, xml + cbody_len, "<Error>") != NULL) {
                                has_err_tag = 1;
                            } else {
                                obj_xml_extract_tag(xml, xml + cbody_len, "ETag", &et, NULL);
                            }
                            duckdb_free(xml);
                        }
                    }
                    if (has_err_tag || !et || !et[0]) {
                        if (et) duckdb_free(et);
                        failed = 1;
                    } else {
                        obj_hex_encode(digest, 32, hex);
                        ok_out[row] = true; conflict_out[row] = false;
                        duckdb_vector_assign_string_element(etag_vec, row, et);
                        bytes_out[row] = total;
                        duckdb_vector_assign_string_element(sha_vec, row, hex);
                        duckdb_free(et);
                    }
                } else {
                    failed = 1;
                }
                if (chdrs) duckdb_free(chdrs);
                if (cbody) duckdb_free(cbody);
            }
            if (failed) {
                if (upload_id && upload_id[0]) {
                    obj_kv qa[1] = {{"uploadId", upload_id}};
                    uint16_t ast = 0; char *ah = NULL; uint8_t *ab = NULL; size_t abl = 0;
                    (void)obj_s3_signed_request(ctx->rt, &st, "DELETE", s3k, qa, 1, NULL, 0, NULL, 0,
                        &ast, &ah, &ab, &abl, NULL);
                    if (ah) duckdb_free(ah);
                    if (ab) duckdb_free(ab);
                }
                obj_sbuf_free(&complete_xml);
                if (upload_id) duckdb_free(upload_id);
                duckdb_free(s3k); duckdb_free(key); duckdb_free(src);
                if (if_nm) duckdb_free(if_nm);
                if (if_m) duckdb_free(if_m);
                ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: S3 multipart upload failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            obj_sbuf_free(&complete_xml);
            if (upload_id) duckdb_free(upload_id);
            duckdb_free(s3k);
        }
        duckdb_free(key);
        duckdb_free(src);
        if (if_nm) duckdb_free(if_nm);
        if (if_m) duckdb_free(if_m);
        ducknng_obj_store_reset(&st);
    }
}

/* ---- Verb 6: ducknng_obj_delete(store, key [, if_match]) ---- */

static void ducknng_obj_delete_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    bool *del_out = (bool *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 0));
    bool *conf_out = (bool *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 1));

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *sname = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *key = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        char *if_m = (ncols >= 3 && !arg_is_null(duckdb_data_chunk_get_vector(input, 2), row))
            ? arg_varchar_dup(duckdb_data_chunk_get_vector(input, 2), row) : NULL;
        ducknng_obj_store st;
        char *errmsg = NULL;
        if (obj_validate_key(key, &errmsg) != 0 || obj_find_store_copy(ctx->rt, sname, &st, &errmsg) != 0) {
            if (sname) duckdb_free(sname);
            if (key) duckdb_free(key);
            if (if_m) duckdb_free(if_m);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: obj_delete failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_free(sname);
        if (!st.is_s3) {
            char *full = obj_local_join(st.root_uri, key);
            obj_local_lock lk;
            if (!full) {
                duckdb_free(key); if (if_m) duckdb_free(if_m); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, "ducknng: out of memory");
                return;
            }
            if (obj_local_lock_acquire(st.root_uri, &lk) != 0) {
                duckdb_free(full); duckdb_free(key); if (if_m) duckdb_free(if_m); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, "ducknng: could not acquire local CAS lock");
                return;
            }
            if (if_m && if_m[0]) {
                int exists = 0; int64_t sz = 0, mt = 0; char cur_et[70];
                if (obj_local_file_stat_and_etag(full, &exists, &sz, cur_et, &mt) != 0) {
                    obj_local_lock_release(&lk); duckdb_free(full); duckdb_free(key); duckdb_free(if_m);
                    ducknng_obj_store_reset(&st);
                    duckdb_scalar_function_set_error(info, "ducknng: stat failed in obj_delete");
                    return;
                }
                if (!exists) {
                    del_out[row] = false; conf_out[row] = false;
                } else if (!obj_etag_matches(cur_et, if_m)) {
                    del_out[row] = false; conf_out[row] = true;
                } else {
                    del_out[row] = (ducknng_remove_file(full) == 0);
                    conf_out[row] = false;
                }
            } else {
                struct stat fst;
                if (stat(full, &fst) != 0 && errno == ENOENT) {
                    del_out[row] = false; conf_out[row] = false;
                } else {
                    del_out[row] = (ducknng_remove_file(full) == 0);
                    conf_out[row] = false;
                }
            }
            obj_local_lock_release(&lk);
            duckdb_free(full);
        } else {
            char *s3k = obj_s3_full_key(&st, key);
            obj_kv eh[1];
            size_t neh = 0;
            uint16_t status = 0;
            char *rhdrs = NULL;
            uint8_t *rbody = NULL;
            size_t rbody_len = 0;
            if (if_m && if_m[0]) { eh[neh].k = "if-match"; eh[neh].v = if_m; neh++; }
            if (!s3k || obj_s3_signed_request(ctx->rt, &st, "DELETE", s3k, NULL, 0, eh, neh, NULL, 0,
                    &status, &rhdrs, &rbody, &rbody_len, &errmsg) != 0) {
                if (s3k) duckdb_free(s3k);
                if (if_m) duckdb_free(if_m);
                duckdb_free(key); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: S3 DELETE failed");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
            duckdb_free(s3k);
            if (rhdrs) duckdb_free(rhdrs);
            if (rbody) duckdb_free(rbody);
            if (status == 412 || status == 409) {
                del_out[row] = false; conf_out[row] = true;
            } else if (status == 404) {
                del_out[row] = false; conf_out[row] = false;
            } else if (status >= 200 && status < 300) {
                del_out[row] = true; conf_out[row] = false;
            } else {
                char msg[128];
                snprintf(msg, sizeof(msg), "ducknng: S3 DELETE returned HTTP %u", (unsigned)status);
                if (if_m) duckdb_free(if_m);
                duckdb_free(key); ducknng_obj_store_reset(&st);
                duckdb_scalar_function_set_error(info, msg);
                return;
            }
        }
        if (if_m) duckdb_free(if_m);
        duckdb_free(key);
        ducknng_obj_store_reset(&st);
    }
}

/* ---- Registration helpers ---- */

static int register_obj_scalar_set(duckdb_connection con, const char *name,
    duckdb_scalar_function_t fn, ducknng_sql_context *ctx,
    idx_t min_params, idx_t max_params, duckdb_logical_type *all_params,
    duckdb_logical_type ret_type) {
    duckdb_scalar_function_set set = duckdb_create_scalar_function_set(name);
    idx_t n, j;
    int ok = 1;
    if (!set) return 0;
    for (n = min_params; n <= max_params && ok; n++) {
        duckdb_scalar_function f = duckdb_create_scalar_function();
        if (!f) { ok = 0; break; }
        duckdb_scalar_function_set_name(f, name);
        for (j = 0; j < n; j++) duckdb_scalar_function_add_parameter(f, all_params[j]);
        duckdb_scalar_function_set_return_type(f, ret_type);
        duckdb_scalar_function_set_function(f, fn);
        duckdb_scalar_function_set_bind(f, ducknng_sql_connection_bind_cb);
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
    return ok;
}

static int register_obj_ls_set(duckdb_connection con, ducknng_sql_context *ctx) {
    duckdb_table_function tf = duckdb_create_table_function();
    duckdb_logical_type t_str = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    duckdb_logical_type t_i64 = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
    int ok = (tf != NULL);
    if (ok) {
        duckdb_table_function_set_name(tf, "ducknng_obj_ls");
        duckdb_table_function_add_parameter(tf, t_str);
        duckdb_table_function_add_parameter(tf, t_str);
        duckdb_table_function_add_named_parameter(tf, "max_keys", t_i64);
        duckdb_table_function_add_named_parameter(tf, "cursor", t_str);
        duckdb_table_function_set_bind(tf, ducknng_obj_ls_bind);
        duckdb_table_function_set_init(tf, ducknng_obj_ls_init);
        duckdb_table_function_set_function(tf, ducknng_obj_ls_scan);
        if (!ducknng_set_table_sql_context(tf, ctx) ||
            duckdb_register_table_function(con, tf) == DuckDBError) {
            ok = 0;
        }
        duckdb_destroy_table_function(&tf);
    }
    duckdb_destroy_logical_type(&t_str);
    duckdb_destroy_logical_type(&t_i64);
    return ok;
}

int ducknng_register_sql_obj(duckdb_connection con, ducknng_sql_context *ctx) {
    duckdb_logical_type t_str = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    duckdb_logical_type t_bool = duckdb_create_logical_type(DUCKDB_TYPE_BOOLEAN);
    duckdb_logical_type t_i64 = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
    duckdb_logical_type t_blob = duckdb_create_logical_type(DUCKDB_TYPE_BLOB);
    int ok = 1;

    /* ducknng_obj_register(name, root_uri [, options_json]) */
    {
        duckdb_logical_type p[3] = {t_str, t_str, t_str};
        if (ok) ok = register_obj_scalar_set(con, "ducknng_obj_register",
            ducknng_obj_register_scalar, ctx, 2, 3, p, t_bool);
    }
    /* ducknng_obj_unregister(name) */
    {
        duckdb_type p[1] = {DUCKDB_TYPE_VARCHAR};
        if (ok) ok = DUCKNNG_REGISTER_VOLATILE_SCALAR(con, "ducknng_obj_unregister", 1,
            ducknng_obj_unregister_scalar, ctx, p, DUCKDB_TYPE_BOOLEAN);
    }
    /* ducknng_obj_list_stores() */
    if (ok) ok = DUCKNNG_REGISTER_TABLE(con, "ducknng_obj_list_stores", ctx, 0, NULL,
        ducknng_obj_list_stores_bind, ducknng_obj_list_stores_init, ducknng_obj_list_stores_scan);

    /* ducknng_obj_stat(store, key) -> STRUCT(exists, size, etag, mtime_ms) */
    {
        duckdb_logical_type m[4] = {t_bool, t_i64, t_str, t_i64};
        const char *nm[4] = {"exists", "size", "etag", "mtime_ms"};
        duckdb_logical_type st = duckdb_create_struct_type(m, nm, 4);
        duckdb_logical_type p[2] = {t_str, t_str};
        if (ok) ok = register_obj_scalar_set(con, "ducknng_obj_stat",
            ducknng_obj_stat_scalar, ctx, 2, 2, p, st);
        duckdb_destroy_logical_type(&st);
    }
    /* ducknng_obj_ls(store, prefix [, limit [, cursor]]) */
    if (ok) ok = register_obj_ls_set(con, ctx);

    /* ducknng_obj_get(store, key) -> STRUCT(found, body, size, etag, sha256) */
    {
        duckdb_logical_type m[5] = {t_bool, t_blob, t_i64, t_str, t_str};
        const char *nm[5] = {"found", "body", "size", "etag", "sha256"};
        duckdb_logical_type st = duckdb_create_struct_type(m, nm, 5);
        duckdb_logical_type p[2] = {t_str, t_str};
        if (ok) ok = register_obj_scalar_set(con, "ducknng_obj_get",
            ducknng_obj_get_scalar, ctx, 2, 2, p, st);
        duckdb_destroy_logical_type(&st);
    }
    /* ducknng_obj_get_file(store, key, local_dst) -> STRUCT(found, bytes, etag, sha256) */
    {
        duckdb_logical_type m[4] = {t_bool, t_i64, t_str, t_str};
        const char *nm[4] = {"found", "bytes", "etag", "sha256"};
        duckdb_logical_type st = duckdb_create_struct_type(m, nm, 4);
        duckdb_logical_type p[3] = {t_str, t_str, t_str};
        if (ok) ok = register_obj_scalar_set(con, "ducknng_obj_get_file",
            ducknng_obj_get_file_scalar, ctx, 3, 3, p, st);
        duckdb_destroy_logical_type(&st);
    }
    /* ducknng_obj_put(store, key, body [, if_none_match [, if_match]]) -> STRUCT(ok, conflict, etag, bytes, sha256) */
    {
        duckdb_logical_type m[5] = {t_bool, t_bool, t_str, t_i64, t_str};
        const char *nm[5] = {"ok", "conflict", "etag", "bytes", "sha256"};
        duckdb_logical_type st = duckdb_create_struct_type(m, nm, 5);
        duckdb_logical_type p[5] = {t_str, t_str, t_blob, t_str, t_str};
        if (ok) ok = register_obj_scalar_set(con, "ducknng_obj_put",
            ducknng_obj_put_scalar, ctx, 3, 5, p, st);
        duckdb_destroy_logical_type(&st);
    }
    /* ducknng_obj_put_file(store, key, local_src [, if_none_match [, if_match]]) -> STRUCT(ok, conflict, etag, bytes, sha256) */
    {
        duckdb_logical_type m[5] = {t_bool, t_bool, t_str, t_i64, t_str};
        const char *nm[5] = {"ok", "conflict", "etag", "bytes", "sha256"};
        duckdb_logical_type st = duckdb_create_struct_type(m, nm, 5);
        duckdb_logical_type p[5] = {t_str, t_str, t_str, t_str, t_str};
        if (ok) ok = register_obj_scalar_set(con, "ducknng_obj_put_file",
            ducknng_obj_put_file_scalar, ctx, 3, 5, p, st);
        duckdb_destroy_logical_type(&st);
    }
    /* ducknng_obj_delete(store, key [, if_match]) -> STRUCT(deleted, conflict) */
    {
        duckdb_logical_type m[2] = {t_bool, t_bool};
        const char *nm[2] = {"deleted", "conflict"};
        duckdb_logical_type st = duckdb_create_struct_type(m, nm, 2);
        duckdb_logical_type p[3] = {t_str, t_str, t_str};
        if (ok) ok = register_obj_scalar_set(con, "ducknng_obj_delete",
            ducknng_obj_delete_scalar, ctx, 2, 3, p, st);
        duckdb_destroy_logical_type(&st);
    }

    duckdb_destroy_logical_type(&t_str);
    duckdb_destroy_logical_type(&t_bool);
    duckdb_destroy_logical_type(&t_i64);
    duckdb_destroy_logical_type(&t_blob);
    return ok;
}
