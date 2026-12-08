#include "ducknng_sql_shared.h"
#include "ducknng_util.h"
#include <mbedtls/sha256.h>
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

DUCKDB_EXTENSION_EXTERN

#define HYBRID_MAX_JSON_DEPTH 64
#define HYBRID_MAX_JSON_NODES 131072

/* ---- Dynamic string builder ---- */

typedef struct hsbuf {
    char *data;
    size_t len;
    size_t cap;
} hsbuf;

static void hsbuf_free(hsbuf *sb) {
    if (sb->data) duckdb_free(sb->data);
    sb->data = NULL;
    sb->len = 0;
    sb->cap = 0;
}

static int hsbuf_append_len(hsbuf *sb, const char *s, size_t n) {
    size_t need;
    if (n > SIZE_MAX - sb->len - 1) return -1;
    need = sb->len + n + 1;
    if (need > sb->cap) {
        size_t next = sb->cap ? sb->cap : 256;
        char *grown;
        while (next < need) {
            if (next > SIZE_MAX / 2) { next = need; break; }
            next *= 2;
        }
        grown = (char *)duckdb_malloc(next);
        if (!grown) return -1;
        if (sb->data && sb->len > 0) memcpy(grown, sb->data, sb->len);
        if (sb->data) duckdb_free(sb->data);
        sb->data = grown;
        sb->cap = next;
    }
    if (n > 0) memcpy(sb->data + sb->len, s, n);
    sb->len += n;
    sb->data[sb->len] = '\0';
    return 0;
}

static int hsbuf_append(hsbuf *sb, const char *s) {
    return hsbuf_append_len(sb, s, strlen(s));
}

static int hsbuf_append_sql_str(hsbuf *sb, const char *s) {
    const char *p = s ? s : "";
    if (hsbuf_append_len(sb, "'", 1) != 0) return -1;
    while (*p) {
        if (*p == '\'') {
            if (hsbuf_append_len(sb, "''", 2) != 0) return -1;
        } else {
            if (hsbuf_append_len(sb, p, 1) != 0) return -1;
        }
        p++;
    }
    return hsbuf_append_len(sb, "'", 1);
}

static int hsbuf_append_sql_ident(hsbuf *sb, const char *s) {
    const char *p = s ? s : "";
    if (hsbuf_append_len(sb, "\"", 1) != 0) return -1;
    while (*p) {
        if (*p == '"') {
            if (hsbuf_append_len(sb, "\"\"", 2) != 0) return -1;
        } else {
            if (hsbuf_append_len(sb, p, 1) != 0) return -1;
        }
        p++;
    }
    return hsbuf_append_len(sb, "\"", 1);
}

static int hsbuf_append_json_str(hsbuf *sb, const char *s) {
    const unsigned char *p = (const unsigned char *)(s ? s : "");
    if (hsbuf_append_len(sb, "\"", 1) != 0) return -1;
    while (*p) {
        unsigned char c = *p++;
        if (c == '"') { if (hsbuf_append_len(sb, "\\\"", 2) != 0) return -1; }
        else if (c == '\\') { if (hsbuf_append_len(sb, "\\\\", 2) != 0) return -1; }
        else if (c == '\b') { if (hsbuf_append_len(sb, "\\b", 2) != 0) return -1; }
        else if (c == '\f') { if (hsbuf_append_len(sb, "\\f", 2) != 0) return -1; }
        else if (c == '\n') { if (hsbuf_append_len(sb, "\\n", 2) != 0) return -1; }
        else if (c == '\r') { if (hsbuf_append_len(sb, "\\r", 2) != 0) return -1; }
        else if (c == '\t') { if (hsbuf_append_len(sb, "\\t", 2) != 0) return -1; }
        else if (c < 0x20) {
            char esc[8];
            snprintf(esc, sizeof(esc), "\\u%04x", (unsigned)c);
            if (hsbuf_append(sb, esc) != 0) return -1;
        } else {
            if (hsbuf_append_len(sb, (const char *)&c, 1) != 0) return -1;
        }
    }
    return hsbuf_append_len(sb, "\"", 1);
}

/* ---- Bounded JSON DOM (preserves 64-bit integers verbatim as raw text) ---- */

typedef enum jtype {
    J_NULL = 0,
    J_BOOL,
    J_NUM,
    J_STR,
    J_ARR,
    J_OBJ
} jtype;

typedef struct jval jval;
typedef struct jpair {
    char *key;
    jval *val;
} jpair;

struct jval {
    jtype type;
    int bval;
    char *sval; /* string text for J_STR or exact number literal for J_NUM */
    jval **items;
    size_t count;
    size_t cap;
    jpair *pairs;
};

static void jval_free(jval *v) {
    size_t i;
    if (!v) return;
    if (v->sval) duckdb_free(v->sval);
    if (v->type == J_ARR && v->items) {
        for (i = 0; i < v->count; i++) jval_free(v->items[i]);
        duckdb_free(v->items);
    } else if (v->type == J_OBJ && v->pairs) {
        for (i = 0; i < v->count; i++) {
            if (v->pairs[i].key) duckdb_free(v->pairs[i].key);
            jval_free(v->pairs[i].val);
        }
        duckdb_free(v->pairs);
    }
    duckdb_free(v);
}

static jval *jval_new(jtype t) {
    jval *v = (jval *)duckdb_malloc(sizeof(*v));
    if (!v) return NULL;
    memset(v, 0, sizeof(*v));
    v->type = t;
    return v;
}

static jval *jval_str(const char *s) {
    jval *v = jval_new(J_STR);
    if (!v) return NULL;
    v->sval = ducknng_strdup(s ? s : "");
    if (!v->sval) { duckdb_free(v); return NULL; }
    return v;
}

static jval *jval_clone(const jval *src) {
    jval *dst;
    size_t i;
    if (!src) return NULL;
    dst = jval_new(src->type);
    if (!dst) return NULL;
    dst->bval = src->bval;
    if (src->sval) {
        dst->sval = ducknng_strdup(src->sval);
        if (!dst->sval) { jval_free(dst); return NULL; }
    }
    if (src->type == J_ARR && src->count > 0) {
        dst->items = (jval **)duckdb_malloc(sizeof(jval *) * src->count);
        if (!dst->items) { jval_free(dst); return NULL; }
        dst->cap = src->count;
        for (i = 0; i < src->count; i++) {
            dst->items[i] = jval_clone(src->items[i]);
            if (!dst->items[i]) { dst->count = i; jval_free(dst); return NULL; }
            dst->count = i + 1;
        }
    } else if (src->type == J_OBJ && src->count > 0) {
        dst->pairs = (jpair *)duckdb_malloc(sizeof(jpair) * src->count);
        if (!dst->pairs) { jval_free(dst); return NULL; }
        dst->cap = src->count;
        for (i = 0; i < src->count; i++) {
            dst->pairs[i].key = ducknng_strdup(src->pairs[i].key);
            dst->pairs[i].val = jval_clone(src->pairs[i].val);
            if (!dst->pairs[i].key || !dst->pairs[i].val) {
                dst->count = i + 1; jval_free(dst); return NULL;
            }
            dst->count = i + 1;
        }
    }
    return dst;
}

static int jval_arr_push(jval *arr, jval *item) {
    if (!arr || arr->type != J_ARR || !item) return -1;
    if (arr->count == arr->cap) {
        size_t next = arr->cap ? arr->cap * 2 : 8;
        jval **grown = (jval **)duckdb_malloc(sizeof(jval *) * next);
        if (!grown) return -1;
        if (arr->items && arr->count > 0) memcpy(grown, arr->items, sizeof(jval *) * arr->count);
        if (arr->items) duckdb_free(arr->items);
        arr->items = grown;
        arr->cap = next;
    }
    arr->items[arr->count++] = item;
    return 0;
}

static jval *jval_obj_get(const jval *obj, const char *key) {
    size_t i;
    if (!obj || obj->type != J_OBJ || !key) return NULL;
    for (i = 0; i < obj->count; i++) {
        if (strcmp(obj->pairs[i].key, key) == 0) return obj->pairs[i].val;
    }
    return NULL;
}

static const char *jval_obj_get_str(const jval *obj, const char *key) {
    jval *v = jval_obj_get(obj, key);
    return (v && v->type == J_STR && v->sval) ? v->sval : NULL;
}

static int jval_obj_set(jval *obj, const char *key, jval *val) {
    size_t i;
    if (!obj || obj->type != J_OBJ || !key || !val) return -1;
    for (i = 0; i < obj->count; i++) {
        if (strcmp(obj->pairs[i].key, key) == 0) {
            jval_free(obj->pairs[i].val);
            obj->pairs[i].val = val;
            return 0;
        }
    }
    if (obj->count == obj->cap) {
        size_t next = obj->cap ? obj->cap * 2 : 8;
        jpair *grown = (jpair *)duckdb_malloc(sizeof(jpair) * next);
        if (!grown) return -1;
        if (obj->pairs && obj->count > 0) memcpy(grown, obj->pairs, sizeof(jpair) * obj->count);
        if (obj->pairs) duckdb_free(obj->pairs);
        obj->pairs = grown;
        obj->cap = next;
    }
    obj->pairs[obj->count].key = ducknng_strdup(key);
    obj->pairs[obj->count].val = val;
    if (!obj->pairs[obj->count].key) return -1;
    obj->count++;
    return 0;
}

typedef struct jparser {
    const char *p;
    size_t nodes;
    int depth;
} jparser;

static void jskip_ws(jparser *jp) {
    while (*jp->p == ' ' || *jp->p == '\t' || *jp->p == '\r' || *jp->p == '\n') jp->p++;
}

static char *jparse_string_raw(jparser *jp) {
    hsbuf sb = {0};
    if (*jp->p != '"') return NULL;
    jp->p++;
    while (*jp->p && *jp->p != '"') {
        if (*jp->p == '\\') {
            jp->p++;
            switch (*jp->p) {
                case '"': case '\\': case '/': hsbuf_append_len(&sb, jp->p, 1); jp->p++; break;
                case 'b': hsbuf_append_len(&sb, "\b", 1); jp->p++; break;
                case 'f': hsbuf_append_len(&sb, "\f", 1); jp->p++; break;
                case 'n': hsbuf_append_len(&sb, "\n", 1); jp->p++; break;
                case 'r': hsbuf_append_len(&sb, "\r", 1); jp->p++; break;
                case 't': hsbuf_append_len(&sb, "\t", 1); jp->p++; break;
                case 'u': {
                    unsigned cp = 0;
                    int k;
                    jp->p++;
                    for (k = 0; k < 4; k++) {
                        char c = jp->p[k];
                        if (!isxdigit((unsigned char)c)) { hsbuf_free(&sb); return NULL; }
                        cp = (cp << 4) | (unsigned)(isdigit((unsigned char)c) ? (c - '0') : (tolower((unsigned char)c) - 'a' + 10));
                    }
                    jp->p += 4;
                    if (cp < 0x80) {
                        char b = (char)cp;
                        hsbuf_append_len(&sb, &b, 1);
                    } else if (cp < 0x800) {
                        char b[2] = {(char)(0xC0 | (cp >> 6)), (char)(0x80 | (cp & 0x3F))};
                        hsbuf_append_len(&sb, b, 2);
                    } else {
                        char b[3] = {(char)(0xE0 | (cp >> 12)), (char)(0x80 | ((cp >> 6) & 0x3F)), (char)(0x80 | (cp & 0x3F))};
                        hsbuf_append_len(&sb, b, 3);
                    }
                    break;
                }
                default: hsbuf_free(&sb); return NULL;
            }
        } else {
            hsbuf_append_len(&sb, jp->p, 1);
            jp->p++;
        }
    }
    if (*jp->p != '"') { hsbuf_free(&sb); return NULL; }
    jp->p++;
    return sb.data ? sb.data : ducknng_strdup("");
}

static jval *jparse_value(jparser *jp);

static jval *jparse_array(jparser *jp) {
    jval *arr = jval_new(J_ARR);
    if (!arr) return NULL;
    jp->p++; /* '[' */
    jskip_ws(jp);
    if (*jp->p == ']') { jp->p++; return arr; }
    for (;;) {
        jval *item = jparse_value(jp);
        if (!item || jval_arr_push(arr, item) != 0) {
            if (item) jval_free(item);
            jval_free(arr);
            return NULL;
        }
        jskip_ws(jp);
        if (*jp->p == ',') { jp->p++; continue; }
        if (*jp->p == ']') { jp->p++; return arr; }
        jval_free(arr);
        return NULL;
    }
}

static jval *jparse_object(jparser *jp) {
    jval *obj = jval_new(J_OBJ);
    if (!obj) return NULL;
    jp->p++; /* '{' */
    jskip_ws(jp);
    if (*jp->p == '}') { jp->p++; return obj; }
    for (;;) {
        char *key;
        jval *val;
        jskip_ws(jp);
        key = jparse_string_raw(jp);
        if (!key) { jval_free(obj); return NULL; }
        jskip_ws(jp);
        if (*jp->p != ':') { duckdb_free(key); jval_free(obj); return NULL; }
        jp->p++;
        val = jparse_value(jp);
        if (!val || jval_obj_set(obj, key, val) != 0) {
            duckdb_free(key);
            if (val) jval_free(val);
            jval_free(obj);
            return NULL;
        }
        duckdb_free(key);
        jskip_ws(jp);
        if (*jp->p == ',') { jp->p++; continue; }
        if (*jp->p == '}') { jp->p++; return obj; }
        jval_free(obj);
        return NULL;
    }
}

static jval *jparse_value(jparser *jp) {
    jval *v;
    jskip_ws(jp);
    if (jp->depth >= HYBRID_MAX_JSON_DEPTH || jp->nodes >= HYBRID_MAX_JSON_NODES) return NULL;
    jp->nodes++;
    if (*jp->p == '{') {
        jp->depth++; v = jparse_object(jp); jp->depth--; return v;
    }
    if (*jp->p == '[') {
        jp->depth++; v = jparse_array(jp); jp->depth--; return v;
    }
    if (*jp->p == '"') {
        char *s = jparse_string_raw(jp);
        if (!s) return NULL;
        v = jval_new(J_STR);
        if (!v) { duckdb_free(s); return NULL; }
        v->sval = s;
        return v;
    }
    if (strncmp(jp->p, "true", 4) == 0) {
        jp->p += 4; v = jval_new(J_BOOL); if (v) v->bval = 1; return v;
    }
    if (strncmp(jp->p, "false", 5) == 0) {
        jp->p += 5; v = jval_new(J_BOOL); if (v) v->bval = 0; return v;
    }
    if (strncmp(jp->p, "null", 4) == 0) {
        jp->p += 4; return jval_new(J_NULL);
    }
    if (*jp->p == '-' || isdigit((unsigned char)*jp->p)) {
        const char *start = jp->p;
        if (*jp->p == '-') jp->p++;
        while (isdigit((unsigned char)*jp->p)) jp->p++;
        if (*jp->p == '.') { jp->p++; while (isdigit((unsigned char)*jp->p)) jp->p++; }
        if (*jp->p == 'e' || *jp->p == 'E') {
            jp->p++;
            if (*jp->p == '+' || *jp->p == '-') jp->p++;
            while (isdigit((unsigned char)*jp->p)) jp->p++;
        }
        v = jval_new(J_NUM);
        if (!v) return NULL;
        v->sval = (char *)duckdb_malloc((size_t)(jp->p - start) + 1);
        if (!v->sval) { duckdb_free(v); return NULL; }
        memcpy(v->sval, start, (size_t)(jp->p - start));
        v->sval[jp->p - start] = '\0';
        return v;
    }
    return NULL;
}

static jval *jparse(const char *json) {
    jparser jp;
    jval *root;
    if (!json) return NULL;
    jp.p = json;
    jp.nodes = 0;
    jp.depth = 0;
    root = jparse_value(&jp);
    if (!root) return NULL;
    jskip_ws(&jp);
    if (*jp.p != '\0') { jval_free(root); return NULL; }
    return root;
}

static int jdump_rec(const jval *v, hsbuf *sb) {
    size_t i;
    if (!v) return hsbuf_append(sb, "null");
    switch (v->type) {
        case J_NULL: return hsbuf_append(sb, "null");
        case J_BOOL: return hsbuf_append(sb, v->bval ? "true" : "false");
        case J_NUM:  return hsbuf_append(sb, v->sval ? v->sval : "0");
        case J_STR:  return hsbuf_append_json_str(sb, v->sval);
        case J_ARR:
            if (hsbuf_append_len(sb, "[", 1) != 0) return -1;
            for (i = 0; i < v->count; i++) {
                if (i > 0 && hsbuf_append_len(sb, ",", 1) != 0) return -1;
                if (jdump_rec(v->items[i], sb) != 0) return -1;
            }
            return hsbuf_append_len(sb, "]", 1);
        case J_OBJ:
            if (hsbuf_append_len(sb, "{", 1) != 0) return -1;
            for (i = 0; i < v->count; i++) {
                if (i > 0 && hsbuf_append_len(sb, ",", 1) != 0) return -1;
                if (hsbuf_append_json_str(sb, v->pairs[i].key) != 0 ||
                    hsbuf_append_len(sb, ":", 1) != 0 ||
                    jdump_rec(v->pairs[i].val, sb) != 0) return -1;
            }
            return hsbuf_append_len(sb, "}", 1);
    }
    return -1;
}

static char *jdump(const jval *v) {
    hsbuf sb = {0};
    if (jdump_rec(v, &sb) != 0) { hsbuf_free(&sb); return NULL; }
    return sb.data;
}

/* ---- Internal DuckDB codec_con helpers ---- */

static char *hybrid_run_single_varchar_sql(ducknng_runtime *rt, uint64_t conn_id,
    const char *sql, char **errmsg) {
    duckdb_result res;
    ducknng_codec_scope scope;
    duckdb_connection ccon;
    char *out = NULL;
    if (!rt || !ducknng_runtime_codec_connection(rt)) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: internal codec connection unavailable");
        return NULL;
    }
    memset(&scope, 0, sizeof(scope));
    if (ducknng_runtime_codec_enter(rt, conn_id,
            "ducknng: recursive codec_con call is not allowed", &scope, errmsg) != 0) {
        return NULL;
    }
    ccon = ducknng_runtime_codec_connection(rt);
    if (duckdb_query(ccon, sql, &res) == DuckDBError) {
        const char *err = duckdb_result_error(&res);
        /* Try loading json extension once if missing. */
        if (err && strstr(err, "json_serialize_sql") != NULL) {
            duckdb_destroy_result(&res);
            (void)duckdb_query(ccon, "LOAD json", &res);
            duckdb_destroy_result(&res);
            if (duckdb_query(ccon, sql, &res) == DuckDBError) {
                err = duckdb_result_error(&res);
                if (errmsg) *errmsg = ducknng_strdup(err ? err : "ducknng: SQL execution failed");
                duckdb_destroy_result(&res);
                ducknng_runtime_codec_leave(rt, &scope);
                return NULL;
            }
        } else {
            if (errmsg) *errmsg = ducknng_strdup(err ? err : "ducknng: SQL execution failed");
            duckdb_destroy_result(&res);
            ducknng_runtime_codec_leave(rt, &scope);
            return NULL;
        }
    }
    if (duckdb_row_count(&res) > 0) {
        char *val = duckdb_value_varchar(&res, 0, 0);
        if (val) {
            out = ducknng_strdup(val);
            duckdb_free(val);
        }
    }
    duckdb_destroy_result(&res);
    ducknng_runtime_codec_leave(rt, &scope);
    return out;
}

static char *hybrid_serialize_sql(ducknng_runtime *rt, uint64_t conn_id,
    const char *sql, char **errmsg) {
    hsbuf q = {0};
    char *json;
    if (hsbuf_append(&q, "SELECT json_serialize_sql(") != 0 ||
        hsbuf_append_sql_str(&q, sql) != 0 ||
        hsbuf_append(&q, ") AS j") != 0) {
        hsbuf_free(&q);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
        return NULL;
    }
    json = hybrid_run_single_varchar_sql(rt, conn_id, q.data, errmsg);
    hsbuf_free(&q);
    return json;
}

static char *hybrid_deserialize_sql(ducknng_runtime *rt, uint64_t conn_id,
    const char *ast_json, char **errmsg) {
    hsbuf q = {0};
    char *sql;
    if (hsbuf_append(&q, "SELECT json_deserialize_sql(") != 0 ||
        hsbuf_append_sql_str(&q, ast_json) != 0 ||
        hsbuf_append(&q, ") AS s") != 0) {
        hsbuf_free(&q);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
        return NULL;
    }
    sql = hybrid_run_single_varchar_sql(rt, conn_id, q.data, errmsg);
    hsbuf_free(&q);
    return sql;
}

/* Emit a DuckDB literal BLOB constant '\xHH\xHH...'::BLOB for Arrow IPC schema descriptors. */
static int hsbuf_append_sql_blob_literal(hsbuf *b, const uint8_t *data, size_t len) {
    static const char hx[] = "0123456789abcdef";
    size_t i;
    char esc[4];
    if (hsbuf_append(b, "'") != 0) return -1;
    esc[0] = '\\';
    esc[1] = 'x';
    for (i = 0; i < len; i++) {
        esc[2] = hx[(data[i] >> 4) & 0x0F];
        esc[3] = hx[data[i] & 0x0F];
        if (hsbuf_append_len(b, esc, 4) != 0) return -1;
    }
    return hsbuf_append(b, "'::BLOB");
}

/* Build a live DuckDB TABLE_FUNCTION AST node for ducknng_query_rpc(url, frag_sql, tls_id [, schema := ...])
 * with preserved alias and column_name_alias, generated by the live DuckDB parser itself! */
static jval *hybrid_make_rpc_table_node(ducknng_sql_context *ctx, uint64_t connection_id,
    int resolve_schema, const char *url, const char *frag_sql, uint64_t tls_id,
    const char *alias, const jval *col_aliases, char **errmsg) {
    hsbuf q = {0};
    char tls_buf[32];
    char *json;
    uint8_t *schema_ipc = NULL;
    size_t schema_ipc_len = 0;
    jval *root, *stmts, *node, *from_tbl, *cloned = NULL;

    if (resolve_schema) {
        if (ducknng_sql_prepare_remote_schema(ctx, connection_id, url, frag_sql, tls_id,
                &schema_ipc, &schema_ipc_len, errmsg) != 0) {
            return NULL;
        }
    }

    snprintf(tls_buf, sizeof(tls_buf), "%llu", (unsigned long long)tls_id);
    if (hsbuf_append(&q, "SELECT * FROM ducknng_query_rpc(") != 0 ||
        hsbuf_append_sql_str(&q, url) != 0 ||
        hsbuf_append(&q, ", ") != 0 ||
        hsbuf_append_sql_str(&q, frag_sql) != 0 ||
        hsbuf_append(&q, ", ") != 0 ||
        hsbuf_append(&q, tls_buf) != 0) {
        if (schema_ipc) duckdb_free(schema_ipc);
        hsbuf_free(&q);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory building rpc node");
        return NULL;
    }
    if (schema_ipc && schema_ipc_len > 0) {
        if (hsbuf_append(&q, ", schema := ") != 0 ||
            hsbuf_append_sql_blob_literal(&q, schema_ipc, schema_ipc_len) != 0) {
            duckdb_free(schema_ipc);
            hsbuf_free(&q);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory encoding rpc schema");
            return NULL;
        }
    }
    if (schema_ipc) duckdb_free(schema_ipc);
    if (hsbuf_append(&q, ")") != 0) {
        hsbuf_free(&q);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory building rpc node");
        return NULL;
    }
    if (alias && alias[0]) {
        if (hsbuf_append(&q, " AS ") != 0 || hsbuf_append_sql_ident(&q, alias) != 0) {
            hsbuf_free(&q); return NULL;
        }
        if (col_aliases && col_aliases->type == J_ARR && col_aliases->count > 0) {
            size_t i;
            hsbuf_append(&q, "(");
            for (i = 0; i < col_aliases->count; i++) {
                if (i > 0) hsbuf_append(&q, ", ");
                hsbuf_append_sql_ident(&q, col_aliases->items[i]->sval);
            }
            hsbuf_append(&q, ")");
        }
    }
    json = hybrid_serialize_sql(ctx->rt, connection_id, q.data, errmsg);
    hsbuf_free(&q);
    if (!json) return NULL;
    root = jparse(json);
    duckdb_free(json);
    if (!root) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: failed parsing generated rpc AST");
        return NULL;
    }
    stmts = jval_obj_get(root, "statements");
    if (stmts && stmts->type == J_ARR && stmts->count == 1) {
        node = jval_obj_get(stmts->items[0], "node");
        from_tbl = jval_obj_get(node, "from_table");
        if (from_tbl) cloned = jval_clone(from_tbl);
    }
    jval_free(root);
    return cloned;
}

/* ---- Locality classification & predicate pushdown ---- */

typedef struct hybrid_ctx {
    ducknng_sql_context *ctx;
    ducknng_runtime *rt;
    uint64_t connection_id;
    int resolve_schema;
    ducknng_remote_schema *schemas;
    size_t schema_count;
    int64_t remote_fragments;
    int64_t pushed_predicates;
    char **endpoints;
    size_t endpoint_count;
} hybrid_ctx;

static void hybrid_record_endpoint(hybrid_ctx *hc, const char *url) {
    size_t i;
    char **grown;
    if (!url || !url[0]) return;
    for (i = 0; i < hc->endpoint_count; i++) {
        if (strcmp(hc->endpoints[i], url) == 0) return;
    }
    grown = (char **)duckdb_malloc(sizeof(char *) * (hc->endpoint_count + 1));
    if (!grown) return;
    if (hc->endpoints && hc->endpoint_count > 0) {
        memcpy(grown, hc->endpoints, sizeof(char *) * hc->endpoint_count);
        duckdb_free(hc->endpoints);
    }
    hc->endpoints = grown;
    hc->endpoints[hc->endpoint_count++] = ducknng_strdup(url);
}

static const ducknng_remote_schema *hybrid_find_schema(const hybrid_ctx *hc,
    const char *schema_name, const char *catalog_name) {
    size_t i;
    const char *target = (schema_name && schema_name[0]) ? schema_name :
                         (catalog_name && catalog_name[0]) ? catalog_name : NULL;
    if (!target) return NULL;
    for (i = 0; i < hc->schema_count; i++) {
        if (ducknng_ascii_ieq(hc->schemas[i].schema_name, target)) {
            return &hc->schemas[i];
        }
    }
    return NULL;
}

typedef enum loc_kind {
    LOC_NONE = 0,
    LOC_LOCAL,
    LOC_REMOTE,
    LOC_MIXED
} loc_kind;

typedef struct loc_res {
    loc_kind kind;
    const ducknng_remote_schema *ep;
} loc_res;

static loc_res loc_merge(loc_res a, loc_res b) {
    if (a.kind == LOC_NONE) return b;
    if (b.kind == LOC_NONE) return a;
    if (a.kind == LOC_MIXED || b.kind == LOC_MIXED) { loc_res m = {LOC_MIXED, NULL}; return m; }
    if (a.kind == LOC_LOCAL && b.kind == LOC_LOCAL) return a;
    if (a.kind == LOC_REMOTE && b.kind == LOC_REMOTE &&
        strcmp(a.ep->url, b.ep->url) == 0 && a.ep->tls_config_id == b.ep->tls_config_id) {
        return a;
    }
    { loc_res m = {LOC_MIXED, NULL}; return m; }
}

static loc_res hybrid_classify_node(const hybrid_ctx *hc, const jval *node);

static loc_res hybrid_classify_expr(const hybrid_ctx *hc, const jval *expr) {
    loc_res r = {LOC_NONE, NULL};
    size_t i;
    if (!expr) return r;
    if (expr->type == J_OBJ) {
        const char *cls = jval_obj_get_str(expr, "class");
        if (cls && strcmp(cls, "SUBQUERY") == 0) {
            const jval *sq = jval_obj_get(expr, "subquery");
            r = loc_merge(r, hybrid_classify_node(hc, sq ? jval_obj_get(sq, "node") : NULL));
            r = loc_merge(r, hybrid_classify_expr(hc, jval_obj_get(expr, "child")));
            return r;
        }
        for (i = 0; i < expr->count; i++) {
            r = loc_merge(r, hybrid_classify_expr(hc, expr->pairs[i].val));
        }
    } else if (expr->type == J_ARR) {
        for (i = 0; i < expr->count; i++) {
            r = loc_merge(r, hybrid_classify_expr(hc, expr->items[i]));
        }
    }
    return r;
}

static loc_res hybrid_classify_tableref(const hybrid_ctx *hc, const jval *tr) {
    const char *t;
    loc_res none = {LOC_NONE, NULL};
    if (!tr || tr->type != J_OBJ) return none;
    t = jval_obj_get_str(tr, "type");
    if (!t) return none;
    if (strcmp(t, "BASE_TABLE") == 0) {
        const ducknng_remote_schema *ep = hybrid_find_schema(hc,
            jval_obj_get_str(tr, "schema_name"), jval_obj_get_str(tr, "catalog_name"));
        if (ep) { loc_res r = {LOC_REMOTE, ep}; return r; }
        { loc_res l = {LOC_LOCAL, NULL}; return l; }
    }
    if (strcmp(t, "JOIN") == 0) {
        loc_res r = loc_merge(hybrid_classify_tableref(hc, jval_obj_get(tr, "left")),
                              hybrid_classify_tableref(hc, jval_obj_get(tr, "right")));
        r = loc_merge(r, hybrid_classify_expr(hc, jval_obj_get(tr, "condition")));
        return r;
    }
    if (strcmp(t, "SUBQUERY") == 0) {
        const jval *sq = jval_obj_get(tr, "subquery");
        return hybrid_classify_node(hc, sq ? jval_obj_get(sq, "node") : NULL);
    }
    if (strcmp(t, "EMPTY_FROM") == 0) return none;
    { loc_res l = {LOC_LOCAL, NULL}; return l; }
}

static loc_res hybrid_classify_cte_map(const hybrid_ctx *hc, const jval *node) {
    loc_res r = {LOC_NONE, NULL};
    const jval *cte_map = jval_obj_get(node, "cte_map");
    const jval *map = cte_map ? jval_obj_get(cte_map, "map") : NULL;
    if (map && map->type == J_ARR) {
        size_t i;
        for (i = 0; i < map->count; i++) {
            const jval *val = jval_obj_get(map->items[i], "value");
            const jval *q = val ? jval_obj_get(val, "query") : NULL;
            r = loc_merge(r, hybrid_classify_node(hc, q ? jval_obj_get(q, "node") : NULL));
        }
    }
    return r;
}

static loc_res hybrid_classify_node(const hybrid_ctx *hc, const jval *node) {
    const char *t;
    loc_res r = {LOC_NONE, NULL};
    if (!node || node->type != J_OBJ) return r;
    t = jval_obj_get_str(node, "type");
    if (!t) return r;
    if (strcmp(t, "SELECT_NODE") == 0) {
        r = hybrid_classify_tableref(hc, jval_obj_get(node, "from_table"));
        r = loc_merge(r, hybrid_classify_cte_map(hc, node));
        r = loc_merge(r, hybrid_classify_expr(hc, jval_obj_get(node, "select_list")));
        r = loc_merge(r, hybrid_classify_expr(hc, jval_obj_get(node, "where_clause")));
        r = loc_merge(r, hybrid_classify_expr(hc, jval_obj_get(node, "having")));
        r = loc_merge(r, hybrid_classify_expr(hc, jval_obj_get(node, "qualify")));
        return r;
    }
    if (strcmp(t, "SET_OPERATION_NODE") == 0) {
        const jval *children = jval_obj_get(node, "children");
        r = hybrid_classify_cte_map(hc, node);
        if (children && children->type == J_ARR) {
            size_t i;
            for (i = 0; i < children->count; i++) {
                r = loc_merge(r, hybrid_classify_node(hc, children->items[i]));
            }
        } else {
            r = loc_merge(r, hybrid_classify_node(hc, jval_obj_get(node, "left")));
            r = loc_merge(r, hybrid_classify_node(hc, jval_obj_get(node, "right")));
        }
        return r;
    }
    { loc_res l = {LOC_LOCAL, NULL}; return l; }
}

/* Strip local remote-schema prefix from BASE_TABLE nodes before shipping to remote server. */
static void hybrid_strip_remote_prefixes(const hybrid_ctx *hc, jval *v) {
    size_t i;
    if (!v) return;
    if (v->type == J_OBJ) {
        const char *t = jval_obj_get_str(v, "type");
        if (t && strcmp(t, "BASE_TABLE") == 0) {
            const ducknng_remote_schema *ep = hybrid_find_schema(hc,
                jval_obj_get_str(v, "schema_name"), jval_obj_get_str(v, "catalog_name"));
            if (ep) {
                const char *rs = (ep->remote_schema && ep->remote_schema[0]) ? ep->remote_schema : "";
                const char *tbl = jval_obj_get_str(v, "table_name");
                jval *qn = jval_obj_get(v, "qualified_name");
                jval_obj_set(v, "schema_name", jval_str(rs));
                jval_obj_set(v, "catalog_name", jval_str(""));
                if (qn && qn->type == J_OBJ) {
                    jval *path = jval_new(J_ARR);
                    if (rs[0]) jval_arr_push(path, jval_str(rs));
                    jval_arr_push(path, jval_str(tbl ? tbl : ""));
                    jval_obj_set(qn, "path", path);
                }
            }
        }
        for (i = 0; i < v->count; i++) hybrid_strip_remote_prefixes(hc, v->pairs[i].val);
    } else if (v->type == J_ARR) {
        for (i = 0; i < v->count; i++) hybrid_strip_remote_prefixes(hc, v->items[i]);
    }
}

/* Deserialize a single query node (SELECT_NODE / SET_OPERATION_NODE) into SQL. */
static char *hybrid_node_to_sql(ducknng_runtime *rt, uint64_t conn_id, jval *node, char **errmsg) {
    jval *wrap = jval_new(J_OBJ);
    jval *stmts = jval_new(J_ARR);
    jval *stmt = jval_new(J_OBJ);
    jval *err_f = jval_new(J_BOOL);
    jval *npm = jval_new(J_ARR);
    char *ast_json, *sql;

    jval_obj_set(stmt, "node", jval_clone(node));
    jval_obj_set(stmt, "named_param_map", npm);
    jval_arr_push(stmts, stmt);
    jval_obj_set(wrap, "error", err_f);
    jval_obj_set(wrap, "statements", stmts);
    ast_json = jdump(wrap);
    jval_free(wrap);
    if (!ast_json) return NULL;
    sql = hybrid_deserialize_sql(rt, conn_id, ast_json, errmsg);
    duckdb_free(ast_json);
    return sql;
}

/* Predicate pushdown helpers: collect conjunctive AND terms and check single-alias ownership. */
static void hybrid_collect_and_terms(const jval *expr, jval ***terms, size_t *count) {
    const char *cls, *typ;
    if (!expr || expr->type != J_OBJ) return;
    cls = jval_obj_get_str(expr, "class");
    typ = jval_obj_get_str(expr, "type");
    if (cls && typ && strcmp(cls, "CONJUNCTION") == 0 && strcmp(typ, "CONJUNCTION_AND") == 0) {
        const jval *ch = jval_obj_get(expr, "children");
        if (ch && ch->type == J_ARR) {
            size_t i;
            for (i = 0; i < ch->count; i++) hybrid_collect_and_terms(ch->items[i], terms, count);
            return;
        }
    }
    {
        jval **grown = (jval **)duckdb_malloc(sizeof(jval *) * (*count + 1));
        if (!grown) return;
        if (*terms && *count > 0) { memcpy(grown, *terms, sizeof(jval *) * (*count)); duckdb_free(*terms); }
        *terms = grown;
        (*terms)[(*count)++] = jval_clone(expr);
    }
}

static int hybrid_is_pure_pushdown_func(const char *fn) {
    static const char *const allowed[] = {
        "+", "-", "*", "/", "%", "||", "~~", "~~*", "!~~", "!~~*",
        "lower", "upper", "length", "substr", "substring", "trim", "ltrim", "rtrim",
        "abs", "round", "floor", "ceil", "coalesce", "nullif",
        "startswith", "endswith", "contains", "date_part", "extract", "year", "month", "day"
    };
    size_t i;
    if (!fn || !fn[0]) return 0;
    for (i = 0; i < sizeof(allowed) / sizeof(allowed[0]); i++) {
        if (ducknng_ascii_ieq(fn, allowed[i])) return 1;
    }
    return 0;
}

/* Returns 1 if expression is pure and references ONLY qualified columns of `alias`
 * (and has no subqueries, volatile functions, or unqualified columns). */
static int hybrid_expr_only_alias(const jval *expr, const char *alias, int *saw_col) {
    size_t i;
    if (!expr) return 1;
    if (expr->type == J_OBJ) {
        const char *cls = jval_obj_get_str(expr, "class");
        if (cls) {
            if (strcmp(cls, "SUBQUERY") == 0 || strcmp(cls, "WINDOW") == 0 ||
                strcmp(cls, "LAMBDA") == 0 || strcmp(cls, "PARAMETER") == 0) {
                return 0;
            }
            if (strcmp(cls, "FUNCTION") == 0) {
                const char *fn = jval_obj_get_str(expr, "function_name");
                const char *sch = jval_obj_get_str(expr, "schema");
                if ((sch && sch[0]) || !hybrid_is_pure_pushdown_func(fn)) return 0;
            }
            if (strcmp(cls, "COLUMN_REF") == 0) {
                const jval *cols = jval_obj_get(expr, "column_names");
                if (!cols || cols->type != J_ARR || cols->count < 2) return 0;
                if (!ducknng_ascii_ieq(cols->items[0]->sval, alias)) return 0;
                *saw_col = 1;
                return 1;
            }
        }
        for (i = 0; i < expr->count; i++) {
            if (!hybrid_expr_only_alias(expr->pairs[i].val, alias, saw_col)) return 0;
        }
    } else if (expr->type == J_ARR) {
        for (i = 0; i < expr->count; i++) {
            if (!hybrid_expr_only_alias(expr->items[i], alias, saw_col)) return 0;
        }
    }
    return 1;
}

static size_t hybrid_count_alias_in_tableref(const jval *tr, const char *target_alias) {
    const char *t;
    if (!tr || tr->type != J_OBJ || !target_alias || !target_alias[0]) return 0;
    t = jval_obj_get_str(tr, "type");
    if (!t) return 0;
    if (strcmp(t, "JOIN") == 0) {
        return hybrid_count_alias_in_tableref(jval_obj_get(tr, "left"), target_alias) +
               hybrid_count_alias_in_tableref(jval_obj_get(tr, "right"), target_alias);
    }
    {
        const char *alias = jval_obj_get_str(tr, "alias");
        const char *tbl = jval_obj_get_str(tr, "table_name");
        const char *eff = (alias && alias[0]) ? alias : tbl;
        if (eff && ducknng_ascii_ieq(eff, target_alias)) return 1;
    }
    return 0;
}

static int hybrid_rewrite_node(hybrid_ctx *hc, jval *node, char **errmsg);

static int hybrid_rewrite_expr(hybrid_ctx *hc, jval *expr, char **errmsg) {
    size_t i;
    if (!expr) return 0;
    if (expr->type == J_OBJ) {
        const char *cls = jval_obj_get_str(expr, "class");
        if (cls && strcmp(cls, "SUBQUERY") == 0) {
            jval *sq = jval_obj_get(expr, "subquery");
            jval *qn = sq ? jval_obj_get(sq, "node") : NULL;
            if (qn && hybrid_rewrite_node(hc, qn, errmsg) != 0) return -1;
            if (hybrid_rewrite_expr(hc, jval_obj_get(expr, "child"), errmsg) != 0) return -1;
            return 0;
        }
        for (i = 0; i < expr->count; i++) {
            if (hybrid_rewrite_expr(hc, expr->pairs[i].val, errmsg) != 0) return -1;
        }
    } else if (expr->type == J_ARR) {
        for (i = 0; i < expr->count; i++) {
            if (hybrid_rewrite_expr(hc, expr->items[i], errmsg) != 0) return -1;
        }
    }
    return 0;
}

static jval *hybrid_combine_and(jval **terms, size_t n) {
    jval *conj, *ch;
    size_t i;
    if (n == 0) return jval_new(J_NULL);
    if (n == 1) return jval_clone(terms[0]);
    conj = jval_new(J_OBJ);
    ch = jval_new(J_ARR);
    jval_obj_set(conj, "class", jval_str("CONJUNCTION"));
    jval_obj_set(conj, "type", jval_str("CONJUNCTION_AND"));
    jval_obj_set(conj, "alias", jval_str(""));
    for (i = 0; i < n; i++) jval_arr_push(ch, jval_clone(terms[i]));
    jval_obj_set(conj, "children", ch);
    return conj;
}

static int hybrid_rewrite_tableref(hybrid_ctx *hc, const jval *root_from, jval **tr_slot,
    jval **where_terms, int *term_consumed, size_t nterms, int allow_pushdown, char **errmsg);

static int hybrid_rewrite_node(hybrid_ctx *hc, jval *node, char **errmsg) {
    const char *t;
    if (!node || node->type != J_OBJ) return 0;
    t = jval_obj_get_str(node, "type");
    if (!t) return 0;

    if (strcmp(t, "SELECT_NODE") == 0) {
        jval *cte_map = jval_obj_get(node, "cte_map");
        jval *map = cte_map ? jval_obj_get(cte_map, "map") : NULL;
        jval *from_tbl = jval_obj_get(node, "from_table");
        jval *where_cl = jval_obj_get(node, "where_clause");
        jval **terms = NULL;
        int *consumed = NULL;
        size_t nterms = 0, i;

        /* Rewrite CTE definitions first. */
        if (map && map->type == J_ARR) {
            for (i = 0; i < map->count; i++) {
                jval *val = jval_obj_get(map->items[i], "value");
                jval *q = val ? jval_obj_get(val, "query") : NULL;
                jval *qn = q ? jval_obj_get(q, "node") : NULL;
                if (qn && hybrid_rewrite_node(hc, qn, errmsg) != 0) return -1;
            }
        }
        /* Check if entire SELECT_NODE is purely on ONE remote endpoint (with no local CTE refs). */
        {
            loc_res whole = hybrid_classify_node(hc, node);
            if (whole.kind == LOC_REMOTE && (!map || map->count == 0)) {
                jval *ship = jval_clone(node);
                char *frag_sql;
                jval *rpc_tbl, *sel_star, *star_list;
                hybrid_strip_remote_prefixes(hc, ship);
                frag_sql = hybrid_node_to_sql(hc->rt, hc->connection_id, ship, errmsg);
                jval_free(ship);
                if (!frag_sql) return -1;
                rpc_tbl = hybrid_make_rpc_table_node(hc->ctx, hc->connection_id, hc->resolve_schema,
                    whole.ep->url, frag_sql, whole.ep->tls_config_id, NULL, NULL, errmsg);
                duckdb_free(frag_sql);
                if (!rpc_tbl) return -1;
                hc->remote_fragments++;
                hybrid_record_endpoint(hc, whole.ep->url);
                /* Replace outer SELECT with `SELECT * FROM ducknng_query_rpc(...)` */
                sel_star = jval_new(J_OBJ);
                jval_obj_set(sel_star, "class", jval_str("STAR"));
                jval_obj_set(sel_star, "type", jval_str("STAR"));
                jval_obj_set(sel_star, "alias", jval_str(""));
                jval_obj_set(sel_star, "relation_name", jval_str(""));
                jval_obj_set(sel_star, "exclude_list", jval_new(J_ARR));
                jval_obj_set(sel_star, "replace_list", jval_new(J_ARR));
                jval_obj_set(sel_star, "columns", jval_new(J_BOOL));
                jval_obj_set(sel_star, "expr", jval_new(J_NULL));
                jval_obj_set(sel_star, "qualified_exclude_list", jval_new(J_ARR));
                jval_obj_set(sel_star, "rename_list", jval_new(J_ARR));
                star_list = jval_new(J_ARR);
                jval_arr_push(star_list, sel_star);
                jval_obj_set(node, "select_list", star_list);
                jval_obj_set(node, "from_table", rpc_tbl);
                jval_obj_set(node, "where_clause", jval_new(J_NULL));
                jval_obj_set(node, "group_expressions", jval_new(J_ARR));
                jval_obj_set(node, "group_sets", jval_new(J_ARR));
                jval_obj_set(node, "having", jval_new(J_NULL));
                jval_obj_set(node, "qualify", jval_new(J_NULL));
                jval_obj_set(node, "sample", jval_new(J_NULL));
                jval_obj_set(node, "modifiers", jval_new(J_ARR));
                return 0;
            }
        }

        if (where_cl && where_cl->type == J_OBJ) {
            hybrid_collect_and_terms(where_cl, &terms, &nterms);
            if (nterms > 0) {
                consumed = (int *)duckdb_malloc(sizeof(int) * nterms);
                if (consumed) memset(consumed, 0, sizeof(int) * nterms);
            }
        }
        if (from_tbl) {
            jval *tr_copy = jval_clone(from_tbl);
            if (hybrid_rewrite_tableref(hc, from_tbl, &tr_copy, terms, consumed, nterms, 1, errmsg) != 0) {
                jval_free(tr_copy);
                for (i = 0; i < nterms; i++) jval_free(terms[i]);
                if (terms) duckdb_free(terms);
                if (consumed) duckdb_free(consumed);
                return -1;
            }
            jval_obj_set(node, "from_table", tr_copy);
        }
        if (nterms > 0 && consumed) {
            jval **rem = (jval **)duckdb_malloc(sizeof(jval *) * nterms);
            size_t nrem = 0;
            int any_pushed = 0;
            for (i = 0; i < nterms; i++) {
                if (consumed[i]) any_pushed = 1;
                else if (rem) rem[nrem++] = terms[i];
            }
            if (any_pushed && rem) {
                jval_obj_set(node, "where_clause", hybrid_combine_and(rem, nrem));
            }
            if (rem) duckdb_free(rem);
        }
        for (i = 0; i < nterms; i++) jval_free(terms[i]);
        if (terms) duckdb_free(terms);
        if (consumed) duckdb_free(consumed);
        /* Rewrite any subqueries inside expressions (WHERE, SELECT, HAVING, QUALIFY). */
        if (hybrid_rewrite_expr(hc, jval_obj_get(node, "where_clause"), errmsg) != 0 ||
            hybrid_rewrite_expr(hc, jval_obj_get(node, "select_list"), errmsg) != 0 ||
            hybrid_rewrite_expr(hc, jval_obj_get(node, "having"), errmsg) != 0 ||
            hybrid_rewrite_expr(hc, jval_obj_get(node, "qualify"), errmsg) != 0) {
            return -1;
        }
        return 0;
    }

    if (strcmp(t, "SET_OPERATION_NODE") == 0) {
        jval *cte_map = jval_obj_get(node, "cte_map");
        jval *map = cte_map ? jval_obj_get(cte_map, "map") : NULL;
        jval *children = jval_obj_get(node, "children");
        if (map && map->type == J_ARR) {
            size_t i;
            for (i = 0; i < map->count; i++) {
                jval *val = jval_obj_get(map->items[i], "value");
                jval *q = val ? jval_obj_get(val, "query") : NULL;
                jval *qn = q ? jval_obj_get(q, "node") : NULL;
                if (qn && hybrid_rewrite_node(hc, qn, errmsg) != 0) return -1;
            }
        }
        if (children && children->type == J_ARR) {
            size_t i;
            for (i = 0; i < children->count; i++) {
                if (hybrid_rewrite_node(hc, children->items[i], errmsg) != 0) return -1;
            }
        } else {
            jval *l = jval_obj_get(node, "left");
            jval *r = jval_obj_get(node, "right");
            if (l && hybrid_rewrite_node(hc, l, errmsg) != 0) return -1;
            if (r && hybrid_rewrite_node(hc, r, errmsg) != 0) return -1;
        }
    }
    return 0;
}

static int hybrid_rewrite_tableref(hybrid_ctx *hc, const jval *root_from, jval **tr_slot,
    jval **where_terms, int *term_consumed, size_t nterms, int allow_pushdown, char **errmsg) {
    jval *tr = *tr_slot;
    const char *t;
    if (!tr || tr->type != J_OBJ) return 0;
    t = jval_obj_get_str(tr, "type");
    if (!t) return 0;

    if (strcmp(t, "BASE_TABLE") == 0) {
        const ducknng_remote_schema *ep = hybrid_find_schema(hc,
            jval_obj_get_str(tr, "schema_name"), jval_obj_get_str(tr, "catalog_name"));
        const char *alias = jval_obj_get_str(tr, "alias");
        const char *tbl = jval_obj_get_str(tr, "table_name");
        const char *eff_alias = (alias && alias[0]) ? alias : tbl;
        const jval *col_aliases = jval_obj_get(tr, "column_name_alias");
        int has_col_aliases = (col_aliases && col_aliases->type == J_ARR && col_aliases->count > 0);
        const char *rs;
        hsbuf frag = {0};
        jval **pushed = NULL;
        size_t *pushed_idx = NULL;
        size_t npushed = 0, i;
        jval *rpc_node;

        if (!ep) return 0;
        rs = (ep->remote_schema && ep->remote_schema[0]) ? ep->remote_schema : "";
        if (allow_pushdown && !has_col_aliases && where_terms && term_consumed &&
            eff_alias && eff_alias[0] &&
            hybrid_count_alias_in_tableref(root_from, eff_alias) == 1) {
            pushed = (jval **)duckdb_malloc(sizeof(jval *) * nterms);
            pushed_idx = (size_t *)duckdb_malloc(sizeof(size_t) * nterms);
            if (pushed && pushed_idx) {
                for (i = 0; i < nterms; i++) {
                    int saw = 0;
                    if (term_consumed[i]) continue;
                    if (hybrid_expr_only_alias(where_terms[i], eff_alias, &saw) && saw) {
                        pushed[npushed] = where_terms[i];
                        pushed_idx[npushed] = i;
                        npushed++;
                    }
                }
            }
        }
        hsbuf_append(&frag, "SELECT * FROM ");
        if (rs[0]) { hsbuf_append_sql_ident(&frag, rs); hsbuf_append(&frag, "."); }
        hsbuf_append_sql_ident(&frag, tbl ? tbl : "");
        if (eff_alias && eff_alias[0]) {
            hsbuf_append(&frag, " AS ");
            hsbuf_append_sql_ident(&frag, eff_alias);
        }
        if (npushed > 0 && pushed && pushed_idx) {
            /* Serialize a tiny SELECT_NODE with the pushed WHERE clause via DuckDB itself! */
            char *base_json = hybrid_serialize_sql(hc->rt, hc->connection_id, frag.data, errmsg);
            if (base_json) {
                jval *broot = jparse(base_json);
                duckdb_free(base_json);
                if (broot) {
                    jval *stmts = jval_obj_get(broot, "statements");
                    jval *bnode = (stmts && stmts->count == 1) ? jval_obj_get(stmts->items[0], "node") : NULL;
                    if (bnode) {
                        char *pushed_sql;
                        jval_obj_set(bnode, "where_clause", hybrid_combine_and(pushed, npushed));
                        pushed_sql = hybrid_node_to_sql(hc->rt, hc->connection_id, bnode, errmsg);
                        if (pushed_sql) {
                            hsbuf_free(&frag);
                            hsbuf_append(&frag, pushed_sql);
                            duckdb_free(pushed_sql);
                            /* Only mark consumed AFTER fragment SQL is actually produced. */
                            for (i = 0; i < npushed; i++) {
                                term_consumed[pushed_idx[i]] = 1;
                                hc->pushed_predicates++;
                            }
                        }
                    }
                    jval_free(broot);
                }
            }
        }
        if (pushed) duckdb_free(pushed);
        if (pushed_idx) duckdb_free(pushed_idx);
        rpc_node = hybrid_make_rpc_table_node(hc->ctx, hc->connection_id, hc->resolve_schema,
            ep->url, frag.data, ep->tls_config_id, eff_alias, col_aliases, errmsg);
        hsbuf_free(&frag);
        if (!rpc_node) return -1;
        jval_free(*tr_slot);
        *tr_slot = rpc_node;
        hc->remote_fragments++;
        hybrid_record_endpoint(hc, ep->url);
        return 0;
    }

    if (strcmp(t, "SUBQUERY") == 0) {
        loc_res loc = hybrid_classify_tableref(hc, tr);
        jval *sq = jval_obj_get(tr, "subquery");
        jval *sq_node = sq ? jval_obj_get(sq, "node") : NULL;
        if (loc.kind == LOC_REMOTE && sq_node) {
            jval *ship = jval_clone(sq_node);
            char *frag_sql;
            jval *rpc_node;
            hybrid_strip_remote_prefixes(hc, ship);
            frag_sql = hybrid_node_to_sql(hc->rt, hc->connection_id, ship, errmsg);
            jval_free(ship);
            if (!frag_sql) return -1;
            rpc_node = hybrid_make_rpc_table_node(hc->ctx, hc->connection_id, hc->resolve_schema,
                loc.ep->url, frag_sql, loc.ep->tls_config_id,
                jval_obj_get_str(tr, "alias"), jval_obj_get(tr, "column_name_alias"), errmsg);
            duckdb_free(frag_sql);
            if (!rpc_node) return -1;
            jval_free(*tr_slot);
            *tr_slot = rpc_node;
            hc->remote_fragments++;
            hybrid_record_endpoint(hc, loc.ep->url);
            return 0;
        }
        if (sq_node) return hybrid_rewrite_node(hc, sq_node, errmsg);
        return 0;
    }

    if (strcmp(t, "JOIN") == 0) {
        /* Preserve aliases & outer-join pushdown safety; whole-SELECT/SUBQUERY collapse
         * already handles purely same-endpoint joins cleanly without losing aliases. */
        const char *jt = jval_obj_get_str(tr, "join_type");
        int push_left = allow_pushdown && (!jt || strcmp(jt, "INNER") == 0 || strcmp(jt, "LEFT") == 0);
        int push_right = allow_pushdown && (!jt || strcmp(jt, "INNER") == 0 || strcmp(jt, "RIGHT") == 0);
        jval *left = jval_clone(jval_obj_get(tr, "left"));
        jval *right = jval_clone(jval_obj_get(tr, "right"));
        if (left && hybrid_rewrite_tableref(hc, root_from, &left, where_terms, term_consumed, nterms, push_left, errmsg) != 0) {
            jval_free(left); jval_free(right); return -1;
        }
        if (right && hybrid_rewrite_tableref(hc, root_from, &right, where_terms, term_consumed, nterms, push_right, errmsg) != 0) {
            jval_free(left); jval_free(right); return -1;
        }
        if (left) jval_obj_set(tr, "left", left);
        if (right) jval_obj_set(tr, "right", right);
        if (hybrid_rewrite_expr(hc, jval_obj_get(tr, "condition"), errmsg) != 0) return -1;
    }
    return 0;
}

static int hybrid_run_rewrite(ducknng_sql_context *ctx, uint64_t connection_id,
    int resolve_schema, const char *sql, char **out_rewritten, int64_t *out_frags,
    int64_t *out_pushed, char **out_endpoints_json, char **errmsg) {
    ducknng_runtime *rt = ctx->rt;
    char *ast_json;
    jval *root, *stmts, *node;
    hybrid_ctx hc;
    size_t i;

    *out_rewritten = NULL;
    *out_frags = 0;
    *out_pushed = 0;
    *out_endpoints_json = NULL;

    ast_json = hybrid_serialize_sql(rt, connection_id, sql, errmsg);
    if (!ast_json) return -1;
    root = jparse(ast_json);
    duckdb_free(ast_json);
    if (!root) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: failed parsing DuckDB SQL AST JSON");
        return -1;
    }
    {
        jval *err_v = jval_obj_get(root, "error");
        if (err_v && err_v->type == J_BOOL && err_v->bval) {
            const char *em = jval_obj_get_str(root, "error_message");
            if (errmsg) *errmsg = ducknng_strdup(em ? em : "ducknng: SQL parse error");
            jval_free(root);
            return -1;
        }
    }
    stmts = jval_obj_get(root, "statements");
    if (!stmts || stmts->type != J_ARR || stmts->count != 1) {
        /* Fail-static on multi-statement SQL: return original unchanged. */
        jval_free(root);
        *out_rewritten = ducknng_strdup(sql);
        *out_endpoints_json = ducknng_strdup("[]");
        return 0;
    }
    node = jval_obj_get(stmts->items[0], "node");
    memset(&hc, 0, sizeof(hc));
    hc.ctx = ctx;
    hc.rt = rt;
    hc.connection_id = connection_id;
    hc.resolve_schema = resolve_schema;
    if (ducknng_runtime_remote_schemas_snapshot(rt, &hc.schemas, &hc.schema_count, errmsg) != 0) {
        jval_free(root);
        return -1;
    }

    if (hybrid_rewrite_node(&hc, node, errmsg) != 0) {
        for (i = 0; i < hc.endpoint_count; i++) duckdb_free(hc.endpoints[i]);
        if (hc.endpoints) duckdb_free(hc.endpoints);
        ducknng_runtime_remote_schemas_snapshot_free(hc.schemas, hc.schema_count);
        jval_free(root);
        return -1;
    }

    if (hc.remote_fragments == 0) {
        *out_rewritten = ducknng_strdup(sql);
        *out_endpoints_json = ducknng_strdup("[]");
    } else {
        char *new_ast = jdump(root);
        hsbuf epj = {0};
        if (!new_ast) {
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory dumping rewritten AST");
        } else {
            *out_rewritten = hybrid_deserialize_sql(rt, connection_id, new_ast, errmsg);
            duckdb_free(new_ast);
        }
        if (*out_rewritten) {
            hsbuf_append(&epj, "[");
            for (i = 0; i < hc.endpoint_count; i++) {
                if (i > 0) hsbuf_append(&epj, ",");
                hsbuf_append_json_str(&epj, hc.endpoints[i]);
            }
            hsbuf_append(&epj, "]");
            *out_endpoints_json = epj.data;
        }
    }
    *out_frags = hc.remote_fragments;
    *out_pushed = hc.pushed_predicates;
    for (i = 0; i < hc.endpoint_count; i++) duckdb_free(hc.endpoints[i]);
    if (hc.endpoints) duckdb_free(hc.endpoints);
    ducknng_runtime_remote_schemas_snapshot_free(hc.schemas, hc.schema_count);
    jval_free(root);
    return (*out_rewritten != NULL) ? 0 : -1;
}

/* ---- DuckDB Scales-Style Fleet Splitter: ducknng_scale_split(sql, pool_name [, files_json]) ---- */

static int scale_expand_glob(ducknng_runtime *rt, uint64_t conn_id, const char *pattern,
    char ***out_files, size_t *out_count, char **errmsg) {
    hsbuf q = {0};
    duckdb_result res;
    ducknng_codec_scope scope;
    duckdb_connection ccon;
    idx_t nrows, i;
    char **files = NULL;
    *out_files = NULL;
    *out_count = 0;
    if (!rt || !ducknng_runtime_codec_connection(rt)) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: internal codec connection unavailable");
        return -1;
    }
    hsbuf_append(&q, "SELECT file FROM glob(");
    hsbuf_append_sql_str(&q, pattern);
    hsbuf_append(&q, ") ORDER BY file");
    memset(&scope, 0, sizeof(scope));
    if (ducknng_runtime_codec_enter(rt, conn_id,
            "ducknng: recursive codec_con call is not allowed", &scope, errmsg) != 0) {
        hsbuf_free(&q);
        return -1;
    }
    ccon = ducknng_runtime_codec_connection(rt);
    if (duckdb_query(ccon, q.data, &res) == DuckDBError) {
        const char *e = duckdb_result_error(&res);
        if (errmsg) *errmsg = ducknng_strdup(e ? e : "ducknng: glob expansion failed");
        duckdb_destroy_result(&res);
        ducknng_runtime_codec_leave(rt, &scope);
        hsbuf_free(&q);
        return -1;
    }
    hsbuf_free(&q);
    nrows = duckdb_row_count(&res);
    if (nrows > 0) {
        files = (char **)duckdb_malloc(sizeof(char *) * (size_t)nrows);
        if (!files) {
            duckdb_destroy_result(&res);
            ducknng_runtime_codec_leave(rt, &scope);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
            return -1;
        }
        for (i = 0; i < nrows; i++) {
            char *v = duckdb_value_varchar(&res, 0, i);
            files[i] = ducknng_strdup(v ? v : "");
            if (v) duckdb_free(v);
        }
    }
    duckdb_destroy_result(&res);
    ducknng_runtime_codec_leave(rt, &scope);
    *out_files = files;
    *out_count = (size_t)nrows;
    return 0;
}

static int scale_parse_files_json(const char *json, char ***out_files, size_t *out_count, char **errmsg) {
    jval *arr = jparse(json);
    size_t i;
    char **files;
    *out_files = NULL;
    *out_count = 0;
    if (!arr || arr->type != J_ARR) {
        if (arr) jval_free(arr);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: files_json must be a JSON array of strings");
        return -1;
    }
    if (arr->count == 0) { jval_free(arr); return 0; }
    files = (char **)duckdb_malloc(sizeof(char *) * arr->count);
    if (!files) { jval_free(arr); return -1; }
    for (i = 0; i < arr->count; i++) {
        if (arr->items[i]->type != J_STR) {
            size_t j;
            for (j = 0; j < i; j++) duckdb_free(files[j]);
            duckdb_free(files);
            jval_free(arr);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: files_json elements must be strings");
            return -1;
        }
        files[i] = ducknng_strdup(arr->items[i]->sval);
    }
    *out_files = files;
    *out_count = arr->count;
    jval_free(arr);
    return 0;
}

/* Helper to build DuckDB AST list expression for a shard of file paths: ['f1', 'f2', ...] */
static jval *scale_make_file_list_expr(ducknng_runtime *rt, uint64_t conn_id,
    char **files, size_t nfiles, char **errmsg) {
    hsbuf q = {0};
    size_t i;
    char *json;
    jval *root, *expr = NULL;
    hsbuf_append(&q, "SELECT [");
    for (i = 0; i < nfiles; i++) {
        if (i > 0) hsbuf_append(&q, ", ");
        hsbuf_append_sql_str(&q, files[i]);
    }
    hsbuf_append(&q, "]");
    json = hybrid_serialize_sql(rt, conn_id, q.data, errmsg);
    hsbuf_free(&q);
    if (!json) return NULL;
    root = jparse(json);
    duckdb_free(json);
    if (root) {
        jval *stmts = jval_obj_get(root, "statements");
        jval *node = (stmts && stmts->count == 1) ? jval_obj_get(stmts->items[0], "node") : NULL;
        jval *sl = node ? jval_obj_get(node, "select_list") : NULL;
        if (sl && sl->type == J_ARR && sl->count == 1) expr = jval_clone(sl->items[0]);
        jval_free(root);
    }
    return expr;
}

/* Helper to deserialize a single expression AST node via SELECT <expr>. */
static char *scale_expr_to_sql(ducknng_runtime *rt, uint64_t conn_id,
    const jval *expr, char **errmsg) {
    char *tmpl = hybrid_serialize_sql(rt, conn_id, "SELECT 1", errmsg);
    jval *root, *node, *sl;
    char *sql, *res = NULL;
    if (!tmpl) return NULL;
    root = jparse(tmpl);
    duckdb_free(tmpl);
    if (!root) return NULL;
    node = jval_obj_get(jval_obj_get(root, "statements")->items[0], "node");
    sl = jval_new(J_ARR);
    jval_arr_push(sl, jval_clone(expr));
    jval_obj_set(node, "select_list", sl);
    sql = hybrid_node_to_sql(rt, conn_id, node, errmsg);
    jval_free(root);
    if (!sql) return NULL;
    if (ducknng_ascii_istarts_with(sql, "SELECT ")) {
        res = ducknng_strdup(sql + 7);
    } else {
        res = ducknng_strdup(sql);
    }
    duckdb_free(sql);
    return res;
}

static int scale_is_decomposable_agg(const char *fname) {
    return fname && (ducknng_ascii_ieq(fname, "sum") || ducknng_ascii_ieq(fname, "count") ||
        ducknng_ascii_ieq(fname, "count_star") || ducknng_ascii_ieq(fname, "min") ||
        ducknng_ascii_ieq(fname, "max") || ducknng_ascii_ieq(fname, "avg"));
}

static int scale_is_nondecomposable_agg(const char *fname) {
    static const char *const nondecomp[] = {
        "median", "quantile", "quantile_cont", "quantile_disc", "approx_count_distinct",
        "approx_quantile", "string_agg", "group_concat", "list", "array_agg", "histogram",
        "stddev", "stddev_samp", "stddev_pop", "variance", "var_samp", "var_pop",
        "covar_samp", "covar_pop", "corr", "mode", "first", "last", "any_value",
        "arg_min", "arg_max", "bit_and", "bit_or", "bit_xor", "bool_and", "bool_or",
        "product", "skewness", "kurtosis", "entropy", "mad", "reservoir_quantile"
    };
    size_t i;
    if (!fname || !fname[0]) return 0;
    for (i = 0; i < sizeof(nondecomp) / sizeof(nondecomp[0]); i++) {
        if (ducknng_ascii_ieq(fname, nondecomp[i])) return 1;
    }
    return 0;
}

/* Walk an expression tree to detect window functions, nested aggregates, FILTER, DISTINCT, etc. */
static int scale_check_expr_tree(const jval *expr, int depth, int *has_window,
    int *has_nested_agg, int *has_unsupported_agg) {
    size_t i;
    if (!expr) return 0;
    if (expr->type == J_OBJ) {
        const char *cls = jval_obj_get_str(expr, "class");
        if (cls && strcmp(cls, "WINDOW") == 0) { *has_window = 1; return 0; }
        if (cls && strcmp(cls, "FUNCTION") == 0) {
            const char *fname = jval_obj_get_str(expr, "function_name");
            jval *dist = jval_obj_get(expr, "distinct");
            jval *flt = jval_obj_get(expr, "filter");
            jval *ord = jval_obj_get(expr, "order_bys");
            int is_decomp = scale_is_decomposable_agg(fname);
            int is_nondecomp = scale_is_nondecomposable_agg(fname);
            if (is_nondecomp) { *has_unsupported_agg = 1; }
            if (is_decomp) {
                if (depth > 0) *has_nested_agg = 1;
                if ((dist && dist->type == J_BOOL && dist->bval) ||
                    (flt && flt->type != J_NULL) ||
                    (ord && ord->type == J_OBJ && jval_obj_get(ord, "orders") &&
                     jval_obj_get(ord, "orders")->type == J_ARR &&
                     jval_obj_get(ord, "orders")->count > 0)) {
                    *has_unsupported_agg = 1;
                }
            }
        }
        for (i = 0; i < expr->count; i++) {
            scale_check_expr_tree(expr->pairs[i].val, depth + 1, has_window, has_nested_agg, has_unsupported_agg);
        }
    } else if (expr->type == J_ARR) {
        for (i = 0; i < expr->count; i++) {
            scale_check_expr_tree(expr->items[i], depth, has_window, has_nested_agg, has_unsupported_agg);
        }
    }
    return 0;
}

static jval *scale_parse_select_list_ast(ducknng_runtime *rt, uint64_t conn_id,
    const char *sel_csv, char **errmsg) {
    hsbuf q = {0};
    char *json;
    jval *root, *sl = NULL;
    hsbuf_append(&q, "SELECT ");
    hsbuf_append(&q, sel_csv);
    json = hybrid_serialize_sql(rt, conn_id, q.data, errmsg);
    hsbuf_free(&q);
    if (!json) return NULL;
    root = jparse(json);
    duckdb_free(json);
    if (root) {
        jval *stmts = jval_obj_get(root, "statements");
        jval *node = (stmts && stmts->count == 1) ? jval_obj_get(stmts->items[0], "node") : NULL;
        jval *src_sl = node ? jval_obj_get(node, "select_list") : NULL;
        if (src_sl && src_sl->type == J_ARR) sl = jval_clone(src_sl);
        jval_free(root);
    }
    return sl;
}

static uint64_t hybrid_scalar_conn_id(duckdb_function_info info) {
    ducknng_sql_connection_bind_data *bd =
        (ducknng_sql_connection_bind_data *)duckdb_scalar_function_get_bind_data(info);
    return (bd && bd->has_connection_id) ? bd->connection_id : 0;
}

static void ducknng_scale_split_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    uint64_t conn_id = hybrid_scalar_conn_id(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    duckdb_vector rew_vec = duckdb_struct_vector_get_child(output, 0);
    duckdb_vector frags_vec = duckdb_struct_vector_get_child(output, 1);
    int64_t *wused_out = (int64_t *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 2));
    duckdb_vector stage_vec = duckdb_struct_vector_get_child(output, 3);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *sql = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *pool = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        char *files_json = (ncols >= 3 && !arg_is_null(duckdb_data_chunk_get_vector(input, 2), row))
            ? arg_varchar_dup(duckdb_data_chunk_get_vector(input, 2), row) : NULL;
        int resolve_schema = (ncols >= 4 && !arg_is_null(duckdb_data_chunk_get_vector(input, 3), row))
            ? (arg_bool(duckdb_data_chunk_get_vector(input, 3), row, true) ? 1 : 0) : 1;
        ducknng_worker_entry *workers = NULL;
        size_t nworkers = 0;
        char **files = NULL;
        size_t nfiles = 0;
        char *ast_json = NULL, *errmsg = NULL;
        jval *root = NULL, *node = NULL, *from_tbl = NULL, *fn = NULL, *args = NULL;
        size_t i, shards;
        int is_agg = 0;
        int all_decomposable = 1;

        if (!sql || !sql[0] || !pool || !pool[0]) {
            if (sql) duckdb_free(sql);
            if (pool) duckdb_free(pool);
            if (files_json) duckdb_free(files_json);
            duckdb_scalar_function_set_error(info, "ducknng: scale_split requires sql and pool_name");
            return;
        }
        if (ducknng_runtime_workers_snapshot(ctx->rt, pool, &workers, &nworkers, &errmsg) != 0 || nworkers == 0) {
            if (workers) ducknng_runtime_workers_snapshot_free(workers, nworkers);
            duckdb_free(sql); duckdb_free(pool); if (files_json) duckdb_free(files_json);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: no workers registered in pool");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        ast_json = hybrid_serialize_sql(ctx->rt, conn_id, sql, &errmsg);
        if (!ast_json || !(root = jparse(ast_json))) {
            if (ast_json) duckdb_free(ast_json);
            ducknng_runtime_workers_snapshot_free(workers, nworkers);
            duckdb_free(sql); duckdb_free(pool); if (files_json) duckdb_free(files_json);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: failed parsing SQL for scale_split");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_free(ast_json);
        {
            jval *stmts = jval_obj_get(root, "statements");
            node = (stmts && stmts->type == J_ARR && stmts->count == 1) ? jval_obj_get(stmts->items[0], "node") : NULL;
            from_tbl = (node && strcmp(jval_obj_get_str(node, "type") ? jval_obj_get_str(node, "type") : "", "SELECT_NODE") == 0)
                ? jval_obj_get(node, "from_table") : NULL;
            fn = (from_tbl && strcmp(jval_obj_get_str(from_tbl, "type") ? jval_obj_get_str(from_tbl, "type") : "", "TABLE_FUNCTION") == 0)
                ? jval_obj_get(from_tbl, "function") : NULL;
            args = fn ? jval_obj_get(fn, "arguments") : NULL;
        }
        if (!fn || !args || args->type != J_ARR || args->count < 1) {
            jval_free(root);
            ducknng_runtime_workers_snapshot_free(workers, nworkers);
            duckdb_free(sql); duckdb_free(pool); if (files_json) duckdb_free(files_json);
            duckdb_scalar_function_set_error(info,
                "ducknng: scale_split requires a SELECT over a file table function (read_parquet/read_csv/read_ndjson)");
            return;
        }

        if (files_json && files_json[0]) {
            if (scale_parse_files_json(files_json, &files, &nfiles, &errmsg) != 0) {
                jval_free(root); ducknng_runtime_workers_snapshot_free(workers, nworkers);
                duckdb_free(sql); duckdb_free(pool); duckdb_free(files_json);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: invalid files_json");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
        } else {
            jval *arg0 = jval_obj_get(args->items[0], "expression");
            jval *lit = arg0 ? jval_obj_get(arg0, "literal") : NULL;
            const char *pat = lit ? jval_obj_get_str(lit, "text") : NULL;
            if (!pat || !pat[0] || scale_expand_glob(ctx->rt, conn_id, pat, &files, &nfiles, &errmsg) != 0) {
                jval_free(root); ducknng_runtime_workers_snapshot_free(workers, nworkers);
                duckdb_free(sql); duckdb_free(pool); if (files_json) duckdb_free(files_json);
                duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: could not expand file glob");
                if (errmsg) duckdb_free(errmsg);
                return;
            }
        }
        if (nfiles == 0) {
            jval_free(root); ducknng_runtime_workers_snapshot_free(workers, nworkers);
            duckdb_free(sql); duckdb_free(pool); if (files_json) duckdb_free(files_json);
            duckdb_scalar_function_set_error(info, "ducknng: scale_split matched zero input files");
            return;
        }

        /* Validate query shape and detect decomposable two-stage aggregates vs unsupported constructs. */
        {
            jval *sl = jval_obj_get(node, "select_list");
            jval *ge = jval_obj_get(node, "group_expressions");
            jval *gs = jval_obj_get(node, "group_sets");
            jval *mods = jval_obj_get(node, "modifiers");
            const char *reject_msg = NULL;
            if (jval_obj_get(node, "having") && jval_obj_get(node, "having")->type != J_NULL) {
                reject_msg = "ducknng: scale_split does not support HAVING";
            } else if (jval_obj_get(node, "qualify") && jval_obj_get(node, "qualify")->type != J_NULL) {
                reject_msg = "ducknng: scale_split does not support QUALIFY";
            } else if (gs && gs->type == J_ARR && gs->count > 1) {
                reject_msg = "ducknng: scale_split does not support GROUPING SETS/ROLLUP/CUBE";
            }
            if (!reject_msg && mods && mods->type == J_ARR) {
                for (i = 0; i < mods->count; i++) {
                    const char *mt = jval_obj_get_str(mods->items[i], "type");
                    if (mt && (strcmp(mt, "DISTINCT_MODIFIER") == 0 || strcmp(mt, "DISTINCT_ON_MODIFIER") == 0)) {
                        reject_msg = "ducknng: scale_split does not support DISTINCT";
                        break;
                    }
                }
            }
            if (ge && ge->type == J_ARR && ge->count > 0) is_agg = 1;
            if (!reject_msg && sl && sl->type == J_ARR) {
                for (i = 0; i < sl->count; i++) {
                    int has_win = 0, has_nested = 0, has_unsup = 0;
                    const char *cls = jval_obj_get_str(sl->items[i], "class");
                    scale_check_expr_tree(sl->items[i], 0, &has_win, &has_nested, &has_unsup);
                    if (has_win) { reject_msg = "ducknng: scale_split does not support window functions"; break; }
                    if (has_nested) { reject_msg = "ducknng: scale_split requires top-level aggregates"; break; }
                    if (has_unsup) { reject_msg = "ducknng: scale_split does not support DISTINCT/FILTER/non-decomposable aggregates"; break; }
                    if (cls && strcmp(cls, "FUNCTION") == 0) {
                        const char *fname = jval_obj_get_str(sl->items[i], "function_name");
                        if (scale_is_decomposable_agg(fname)) is_agg = 1;
                    }
                }
            }
            if (reject_msg) {
                for (i = 0; i < nfiles; i++) duckdb_free(files[i]);
                duckdb_free(files); jval_free(root);
                ducknng_runtime_workers_snapshot_free(workers, nworkers);
                duckdb_free(sql); duckdb_free(pool); if (files_json) duckdb_free(files_json);
                duckdb_scalar_function_set_error(info, reject_msg);
                return;
            }
        }

        shards = (nfiles < nworkers) ? nfiles : nworkers;

        {
            hsbuf union_sql = {0}, frags_json = {0}, final_sql = {0};
            hsbuf partial_sel = {0}, final_sel = {0}, final_grp = {0};
            jval *partial_sl_ast = NULL;
            int two_stage = (is_agg && all_decomposable);
            size_t s;

            if (two_stage) {
                jval *sl = jval_obj_get(node, "select_list");
                jval *ge = jval_obj_get(node, "group_expressions");
                size_t pcol = 0;
                char **seen_grp_sql = NULL;
                size_t n_seen_grp = 0;
                if (sl && sl->count > 0) seen_grp_sql = (char **)duckdb_malloc(sizeof(char *) * sl->count);
                for (i = 0; i < sl->count; i++) {
                    jval *item = sl->items[i];
                    const char *cls = jval_obj_get_str(item, "class");
                    const char *alias = jval_obj_get_str(item, "alias");
                    if (i > 0) hsbuf_append(&final_sel, ", ");
                    if (cls && strcmp(cls, "FUNCTION") == 0) {
                        const char *fname = jval_obj_get_str(item, "function_name");
                        jval *fargs = jval_obj_get(item, "children");
                        if (!fargs) fargs = jval_obj_get(item, "arguments");
                        if (fname && ducknng_ascii_ieq(fname, "avg") && fargs && fargs->count >= 1) {
                            jval *arg_expr = jval_obj_get(fargs->items[0], "expression");
                            char *esql = scale_expr_to_sql(ctx->rt, conn_id, arg_expr ? arg_expr : fargs->items[0], &errmsg);
                            char sum_c[32], cnt_c[32];
                            snprintf(sum_c, sizeof(sum_c), "__p%zu_s", pcol);
                            snprintf(cnt_c, sizeof(cnt_c), "__p%zu_c", pcol);
                            pcol++;
                            if (partial_sel.len > 0) hsbuf_append(&partial_sel, ", ");
                            hsbuf_append(&partial_sel, "SUM("); hsbuf_append(&partial_sel, esql ? esql : "0");
                            hsbuf_append(&partial_sel, ") AS "); hsbuf_append(&partial_sel, sum_c);
                            hsbuf_append(&partial_sel, ", COUNT("); hsbuf_append(&partial_sel, esql ? esql : "0");
                            hsbuf_append(&partial_sel, ") AS "); hsbuf_append(&partial_sel, cnt_c);
                            hsbuf_append(&final_sel, "CAST(SUM("); hsbuf_append(&final_sel, sum_c);
                            hsbuf_append(&final_sel, ") AS DOUBLE) / NULLIF(SUM("); hsbuf_append(&final_sel, cnt_c);
                            hsbuf_append(&final_sel, "), 0)");
                            if (alias && alias[0]) { hsbuf_append(&final_sel, " AS "); hsbuf_append_sql_ident(&final_sel, alias); }
                            if (esql) duckdb_free(esql);
                            continue;
                        }
                        if (scale_is_decomposable_agg(fname)) {
                            char *esql = scale_expr_to_sql(ctx->rt, conn_id, item, &errmsg);
                            int is_cnt = (ducknng_ascii_ieq(fname, "count") || ducknng_ascii_ieq(fname, "count_star"));
                            const char *merge_fn = is_cnt ? "SUM" : fname;
                            char gen_alias[32];
                            const char *col_alias = (alias && alias[0]) ? alias : gen_alias;
                            snprintf(gen_alias, sizeof(gen_alias), "__p%zu", pcol++);
                            if (partial_sel.len > 0) hsbuf_append(&partial_sel, ", ");
                            hsbuf_append(&partial_sel, esql ? esql : "0");
                            if (!alias || !alias[0]) {
                                hsbuf_append(&partial_sel, " AS "); hsbuf_append(&partial_sel, gen_alias);
                            }
                            if (is_cnt) hsbuf_append(&final_sel, "CAST(");
                            hsbuf_append(&final_sel, merge_fn); hsbuf_append(&final_sel, "(");
                            hsbuf_append_sql_ident(&final_sel, col_alias); hsbuf_append(&final_sel, ")");
                            if (is_cnt) hsbuf_append(&final_sel, " AS BIGINT)");
                            if (alias && alias[0]) { hsbuf_append(&final_sel, " AS "); hsbuf_append_sql_ident(&final_sel, alias); }
                            if (esql) duckdb_free(esql);
                            continue;
                        }
                    }
                    /* Group key column pass-through (preserve natural column name without fixed truncation) */
                    {
                        char *esql = scale_expr_to_sql(ctx->rt, conn_id, item, &errmsg);
                        char gen_g[32];
                        const char *gcol = NULL;
                        int need_alias = 0;
                        if (alias && alias[0]) {
                            gcol = alias;
                        } else if (cls && strcmp(cls, "COLUMN_REF") == 0) {
                            jval *cns = jval_obj_get(item, "column_names");
                            const char *last_c = (cns && cns->type == J_ARR && cns->count > 0)
                                ? cns->items[cns->count - 1]->sval : NULL;
                            if (last_c && last_c[0]) {
                                gcol = last_c;
                            } else {
                                snprintf(gen_g, sizeof(gen_g), "__g%zu", pcol++);
                                gcol = gen_g;
                                need_alias = 1;
                            }
                        } else {
                            snprintf(gen_g, sizeof(gen_g), "__g%zu", pcol++);
                            gcol = gen_g;
                            need_alias = 1;
                        }
                        if (partial_sel.len > 0) hsbuf_append(&partial_sel, ", ");
                        hsbuf_append(&partial_sel, esql ? esql : "NULL");
                        if (need_alias) { hsbuf_append(&partial_sel, " AS "); hsbuf_append_sql_ident(&partial_sel, gcol); }
                        hsbuf_append_sql_ident(&final_sel, gcol);
                        if (final_grp.len > 0) hsbuf_append(&final_grp, ", ");
                        hsbuf_append_sql_ident(&final_grp, gcol);
                        if (seen_grp_sql && esql) seen_grp_sql[n_seen_grp++] = ducknng_strdup(esql);
                        if (esql) duckdb_free(esql);
                    }
                }
                /* Include any GROUP BY expressions that were omitted from SELECT list. */
                if (ge && ge->type == J_ARR) {
                    size_t g_i;
                    for (g_i = 0; g_i < ge->count; g_i++) {
                        char *gsql = scale_expr_to_sql(ctx->rt, conn_id, ge->items[g_i], &errmsg);
                        int already = 0;
                        size_t k;
                        if (gsql) {
                            for (k = 0; k < n_seen_grp; k++) {
                                if (seen_grp_sql[k] && ducknng_ascii_ieq(seen_grp_sql[k], gsql)) {
                                    already = 1;
                                    break;
                                }
                            }
                            if (!already) {
                                char hidden_g[32];
                                snprintf(hidden_g, sizeof(hidden_g), "__ge%zu", pcol++);
                                if (partial_sel.len > 0) hsbuf_append(&partial_sel, ", ");
                                hsbuf_append(&partial_sel, gsql);
                                hsbuf_append(&partial_sel, " AS ");
                                hsbuf_append_sql_ident(&partial_sel, hidden_g);
                                if (final_grp.len > 0) hsbuf_append(&final_grp, ", ");
                                hsbuf_append_sql_ident(&final_grp, hidden_g);
                            }
                            duckdb_free(gsql);
                        }
                    }
                }
                if (seen_grp_sql) {
                    size_t k;
                    for (k = 0; k < n_seen_grp; k++) if (seen_grp_sql[k]) duckdb_free(seen_grp_sql[k]);
                    duckdb_free(seen_grp_sql);
                }
                partial_sl_ast = scale_parse_select_list_ast(ctx->rt, conn_id, partial_sel.data, &errmsg);
                if (!partial_sl_ast) {
                    hsbuf_free(&partial_sel); hsbuf_free(&final_sel); hsbuf_free(&final_grp);
                    for (i = 0; i < nfiles; i++) duckdb_free(files[i]);
                    duckdb_free(files); jval_free(root);
                    ducknng_runtime_workers_snapshot_free(workers, nworkers);
                    duckdb_free(sql); duckdb_free(pool); if (files_json) duckdb_free(files_json);
                    duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: failed building partial select AST");
                    if (errmsg) duckdb_free(errmsg);
                    return;
                }
            }

            hsbuf_append(&frags_json, "[");
            {
                uint8_t *shared_schema_ipc = NULL;
                size_t shared_schema_len = 0;
                int shard_failed = 0;
                for (s = 0; s < shards; s++) {
                    /* Round-robin files belonging to shard s */
                    char **sfiles = (char **)duckdb_malloc(sizeof(char *) * nfiles);
                    size_t sn = 0;
                    jval *shard_node;
                    jval *flist_expr;
                    char *shard_sql = NULL;
                    char tls_buf[32];

                    if (!sfiles) {
                        if (!errmsg) errmsg = ducknng_strdup("ducknng: out of memory allocating shard file list");
                        shard_failed = 1;
                        break;
                    }
                    shard_node = jval_clone(node);
                    for (i = s; i < nfiles; i += shards) sfiles[sn++] = files[i];
                    flist_expr = scale_make_file_list_expr(ctx->rt, conn_id, sfiles, sn, &errmsg);
                    duckdb_free(sfiles);
                    if (!flist_expr) {
                        jval_free(shard_node);
                        shard_failed = 1;
                        break;
                    }

                    /* Replace file argument with shard file list, drop outer ORDER/LIMIT on shard */
                    {
                        jval *s_from = jval_obj_get(shard_node, "from_table");
                        jval *s_fn = jval_obj_get(s_from, "function");
                        jval *s_args = jval_obj_get(s_fn, "arguments");
                        jval_obj_set(s_args->items[0], "expression", flist_expr);
                        jval_obj_set(shard_node, "modifiers", jval_new(J_ARR));
                        if (two_stage && partial_sl_ast) {
                            jval_obj_set(shard_node, "select_list", jval_clone(partial_sl_ast));
                        }
                    }

                    shard_sql = hybrid_node_to_sql(ctx->rt, conn_id, shard_node, &errmsg);
                    jval_free(shard_node);
                    if (!shard_sql) {
                        shard_failed = 1;
                        break;
                    }

                    /* Resolve Arrow IPC schema once on shard 0 and reuse across all workers! */
                    if (resolve_schema && !shared_schema_ipc) {
                        if (ducknng_sql_prepare_remote_schema(ctx, conn_id, workers[s].url, shard_sql,
                                workers[s].tls_config_id, &shared_schema_ipc, &shared_schema_len,
                                &errmsg) != 0) {
                            duckdb_free(shard_sql);
                            shard_failed = 1;
                            break;
                        }
                    }

                    snprintf(tls_buf, sizeof(tls_buf), "%llu", (unsigned long long)workers[s].tls_config_id);
                    if (s > 0) {
                        hsbuf_append(&union_sql, " UNION ALL ");
                        hsbuf_append(&frags_json, ",");
                    }
                    hsbuf_append(&union_sql, "SELECT * FROM ducknng_query_rpc(");
                    hsbuf_append_sql_str(&union_sql, workers[s].url);
                    hsbuf_append(&union_sql, ", ");
                    hsbuf_append_sql_str(&union_sql, shard_sql);
                    hsbuf_append(&union_sql, ", ");
                    hsbuf_append(&union_sql, tls_buf);
                    if (shared_schema_ipc && shared_schema_len > 0) {
                        hsbuf_append(&union_sql, ", schema := ");
                        hsbuf_append_sql_blob_literal(&union_sql, shared_schema_ipc, shared_schema_len);
                    }
                    hsbuf_append(&union_sql, ")");

                    hsbuf_append(&frags_json, "{\"worker_url\":");
                    hsbuf_append_json_str(&frags_json, workers[s].url);
                    hsbuf_append(&frags_json, ",\"tls_config_id\":");
                    hsbuf_append(&frags_json, tls_buf);
                    hsbuf_append(&frags_json, ",\"sql\":");
                    hsbuf_append_json_str(&frags_json, shard_sql);
                    hsbuf_append(&frags_json, "}");
                    duckdb_free(shard_sql);
                }
                if (shared_schema_ipc) duckdb_free(shared_schema_ipc);
                if (partial_sl_ast) jval_free(partial_sl_ast);
                if (shard_failed) {
                    hsbuf_free(&union_sql); hsbuf_free(&frags_json); hsbuf_free(&final_sql);
                    hsbuf_free(&partial_sel); hsbuf_free(&final_sel); hsbuf_free(&final_grp);
                    for (i = 0; i < nfiles; i++) duckdb_free(files[i]);
                    duckdb_free(files); jval_free(root);
                    ducknng_runtime_workers_snapshot_free(workers, nworkers);
                    duckdb_free(sql); duckdb_free(pool); if (files_json) duckdb_free(files_json);
                    duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: scale_split shard build failed");
                    if (errmsg) duckdb_free(errmsg);
                    return;
                }
            }
            hsbuf_append(&frags_json, "]");

            if (two_stage) {
                hsbuf_append(&final_sql, "SELECT ");
                hsbuf_append(&final_sql, final_sel.data);
                hsbuf_append(&final_sql, " FROM (");
                hsbuf_append(&final_sql, union_sql.data);
                hsbuf_append(&final_sql, ") AS __shards");
                if (final_grp.len > 0) {
                    hsbuf_append(&final_sql, " GROUP BY ");
                    hsbuf_append(&final_sql, final_grp.data);
                }
            } else {
                hsbuf_append(&final_sql, union_sql.data);
            }

            /* Preserve outer ORDER BY / LIMIT / OFFSET modifiers via AST (never fragile strstr). */
            {
                jval *mods = jval_obj_get(node, "modifiers");
                if (mods && mods->type == J_ARR && mods->count > 0) {
                    hsbuf wrap_q = {0};
                    char *wjson;
                    if (!two_stage) {
                        hsbuf_append(&wrap_q, "SELECT * FROM (");
                        hsbuf_append(&wrap_q, final_sql.data);
                        hsbuf_append(&wrap_q, ") AS __shards");
                    } else {
                        hsbuf_append(&wrap_q, final_sql.data);
                    }
                    wjson = hybrid_serialize_sql(ctx->rt, conn_id, wrap_q.data, &errmsg);
                    hsbuf_free(&wrap_q);
                    if (wjson) {
                        jval *wroot = jparse(wjson);
                        duckdb_free(wjson);
                        if (wroot) {
                            jval *wstmts = jval_obj_get(wroot, "statements");
                            jval *wnode = (wstmts && wstmts->count == 1) ? jval_obj_get(wstmts->items[0], "node") : NULL;
                            if (wnode) {
                                char *mod_sql;
                                jval_obj_set(wnode, "modifiers", jval_clone(mods));
                                mod_sql = hybrid_node_to_sql(ctx->rt, conn_id, wnode, &errmsg);
                                if (mod_sql) {
                                    hsbuf_free(&final_sql);
                                    hsbuf_append(&final_sql, mod_sql);
                                    duckdb_free(mod_sql);
                                }
                            }
                            jval_free(wroot);
                        }
                    }
                }
            }

            duckdb_vector_assign_string_element(rew_vec, row, final_sql.data ? final_sql.data : "");
            duckdb_vector_assign_string_element(frags_vec, row, frags_json.data ? frags_json.data : "[]");
            wused_out[row] = (int64_t)shards;
            duckdb_vector_assign_string_element(stage_vec, row,
                two_stage ? "two_stage_aggregate" : "parallel_scan");

            hsbuf_free(&union_sql);
            hsbuf_free(&frags_json);
            hsbuf_free(&final_sql);
            hsbuf_free(&partial_sel);
            hsbuf_free(&final_sel);
            hsbuf_free(&final_grp);
        }

        for (i = 0; i < nfiles; i++) duckdb_free(files[i]);
        duckdb_free(files);
        jval_free(root);
        ducknng_runtime_workers_snapshot_free(workers, nworkers);
        duckdb_free(sql);
        duckdb_free(pool);
        if (files_json) duckdb_free(files_json);
    }
}

/* ---- Registry & Hybrid SQL Entrypoints ---- */

static void ducknng_register_remote_schema_scalar(duckdb_function_info info,
    duckdb_data_chunk input, duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    bool *out = (bool *)duckdb_vector_get_data(output);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *schema = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *url = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        uint64_t tls_id = (ncols >= 3 && !arg_is_null(duckdb_data_chunk_get_vector(input, 2), row))
            ? arg_u64(duckdb_data_chunk_get_vector(input, 2), row, 0) : 0;
        char *rschema = (ncols >= 4 && !arg_is_null(duckdb_data_chunk_get_vector(input, 3), row))
            ? arg_varchar_dup(duckdb_data_chunk_get_vector(input, 3), row) : NULL;
        char *errmsg = NULL;
        if (!schema || !schema[0] || !url || !url[0] ||
            ducknng_runtime_register_remote_schema(ctx->rt, schema, url, tls_id, rschema, &errmsg) != 0) {
            if (schema) duckdb_free(schema);
            if (url) duckdb_free(url);
            if (rschema) duckdb_free(rschema);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: register_remote_schema failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_free(schema);
        duckdb_free(url);
        if (rschema) duckdb_free(rschema);
        out[row] = true;
    }
}

static void ducknng_unregister_remote_schema_scalar(duckdb_function_info info,
    duckdb_data_chunk input, duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;
    bool *out = (bool *)duckdb_vector_get_data(output);
    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *schema = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        out[row] = (schema && schema[0] && ducknng_runtime_unregister_remote_schema(ctx->rt, schema)) ? true : false;
        if (schema) duckdb_free(schema);
    }
}

typedef struct hybrid_list_bind_data {
    uint64_t connection_id;
} hybrid_list_bind_data;

static void destroy_hybrid_list_bind(void *ptr) {
    if (ptr) duckdb_free(ptr);
}

typedef struct rschema_scan_data {
    ducknng_remote_schema *rows;
    size_t count;
    size_t offset;
} rschema_scan_data;

static void destroy_rschema_scan(void *ptr) {
    rschema_scan_data *d = (rschema_scan_data *)ptr;
    if (!d) return;
    ducknng_runtime_remote_schemas_snapshot_free(d->rows, d->count);
    duckdb_free(d);
}

static void ducknng_list_remote_schemas_bind(duckdb_bind_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_bind_get_extra_info(info);
    uint64_t cid = 0;
    hybrid_list_bind_data *bd;
    duckdb_logical_type t_str = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    duckdb_logical_type t_u64 = duckdb_create_logical_type(DUCKDB_TYPE_UBIGINT);
    if (ducknng_reject_table_inside_authorizer(info, ctx, &cid)) {
        duckdb_destroy_logical_type(&t_str); duckdb_destroy_logical_type(&t_u64); return;
    }
    bd = (hybrid_list_bind_data *)duckdb_malloc(sizeof(*bd));
    if (!bd) {
        duckdb_destroy_logical_type(&t_str); duckdb_destroy_logical_type(&t_u64);
        duckdb_bind_set_error(info, "ducknng: out of memory");
        return;
    }
    bd->connection_id = cid;
    duckdb_bind_add_result_column(info, "schema_name", t_str);
    duckdb_bind_add_result_column(info, "url", t_str);
    duckdb_bind_add_result_column(info, "tls_config_id", t_u64);
    duckdb_bind_add_result_column(info, "remote_schema", t_str);
    duckdb_destroy_logical_type(&t_str);
    duckdb_destroy_logical_type(&t_u64);
    duckdb_bind_set_bind_data(info, bd, destroy_hybrid_list_bind);
}

static void ducknng_list_remote_schemas_init(duckdb_init_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_init_get_extra_info(info);
    hybrid_list_bind_data *bd = (hybrid_list_bind_data *)duckdb_init_get_bind_data(info);
    rschema_scan_data *d;
    char *errmsg = NULL;
    if (bd && ducknng_reject_init_inside_authorizer(info, ctx, bd->connection_id)) return;
    d = (rschema_scan_data *)duckdb_malloc(sizeof(*d));
    if (!d) { duckdb_init_set_error(info, "ducknng: out of memory"); return; }
    memset(d, 0, sizeof(*d));
    if (ducknng_runtime_remote_schemas_snapshot(ctx->rt, &d->rows, &d->count, &errmsg) != 0) {
        duckdb_free(d);
        duckdb_init_set_error(info, errmsg ? errmsg : "ducknng: snapshot failed");
        if (errmsg) duckdb_free(errmsg);
        return;
    }
    duckdb_init_set_max_threads(info, 1);
    duckdb_init_set_init_data(info, d, destroy_rschema_scan);
}

static void ducknng_list_remote_schemas_scan(duckdb_function_info info, duckdb_data_chunk output) {
    rschema_scan_data *d = (rschema_scan_data *)duckdb_function_get_init_data(info);
    idx_t cap = duckdb_vector_size();
    idx_t n = 0;
    uint64_t *tls = (uint64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 2));
    while (d->offset < d->count && n < cap) {
        ducknng_remote_schema *r = &d->rows[d->offset++];
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 0), n, r->schema_name ? r->schema_name : "");
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 1), n, r->url ? r->url : "");
        tls[n] = r->tls_config_id;
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 3), n, r->remote_schema ? r->remote_schema : "");
        n++;
    }
    duckdb_data_chunk_set_size(output, n);
}

static void ducknng_register_worker_scalar(duckdb_function_info info,
    duckdb_data_chunk input, duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    bool *out = (bool *)duckdb_vector_get_data(output);
    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *pool = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *url = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        uint64_t tls_id = (ncols >= 3 && !arg_is_null(duckdb_data_chunk_get_vector(input, 2), row))
            ? arg_u64(duckdb_data_chunk_get_vector(input, 2), row, 0) : 0;
        char *errmsg = NULL;
        if (!pool || !pool[0] || !url || !url[0] ||
            ducknng_runtime_register_worker(ctx->rt, pool, url, tls_id, &errmsg) != 0) {
            if (pool) duckdb_free(pool);
            if (url) duckdb_free(url);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: register_worker failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_free(pool);
        duckdb_free(url);
        out[row] = true;
    }
}

static void ducknng_unregister_worker_scalar(duckdb_function_info info,
    duckdb_data_chunk input, duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t row;
    bool *out = (bool *)duckdb_vector_get_data(output);
    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *pool = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *url = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        out[row] = (pool && pool[0] && url && url[0] &&
            ducknng_runtime_unregister_worker(ctx->rt, pool, url)) ? true : false;
        if (pool) duckdb_free(pool);
        if (url) duckdb_free(url);
    }
}

typedef struct worker_scan_data {
    ducknng_worker_entry *rows;
    size_t count;
    size_t offset;
} worker_scan_data;

static void destroy_worker_scan(void *ptr) {
    worker_scan_data *d = (worker_scan_data *)ptr;
    if (!d) return;
    ducknng_runtime_workers_snapshot_free(d->rows, d->count);
    duckdb_free(d);
}

static void ducknng_list_workers_bind(duckdb_bind_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_bind_get_extra_info(info);
    uint64_t cid = 0;
    hybrid_list_bind_data *bd;
    duckdb_logical_type t_str = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    duckdb_logical_type t_u64 = duckdb_create_logical_type(DUCKDB_TYPE_UBIGINT);
    if (ducknng_reject_table_inside_authorizer(info, ctx, &cid)) {
        duckdb_destroy_logical_type(&t_str); duckdb_destroy_logical_type(&t_u64); return;
    }
    bd = (hybrid_list_bind_data *)duckdb_malloc(sizeof(*bd));
    if (!bd) {
        duckdb_destroy_logical_type(&t_str); duckdb_destroy_logical_type(&t_u64);
        duckdb_bind_set_error(info, "ducknng: out of memory");
        return;
    }
    bd->connection_id = cid;
    duckdb_bind_add_result_column(info, "pool_name", t_str);
    duckdb_bind_add_result_column(info, "url", t_str);
    duckdb_bind_add_result_column(info, "tls_config_id", t_u64);
    duckdb_destroy_logical_type(&t_str);
    duckdb_destroy_logical_type(&t_u64);
    duckdb_bind_set_bind_data(info, bd, destroy_hybrid_list_bind);
}

static void ducknng_list_workers_init(duckdb_init_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_init_get_extra_info(info);
    hybrid_list_bind_data *bd = (hybrid_list_bind_data *)duckdb_init_get_bind_data(info);
    worker_scan_data *d;
    char *errmsg = NULL;
    if (bd && ducknng_reject_init_inside_authorizer(info, ctx, bd->connection_id)) return;
    d = (worker_scan_data *)duckdb_malloc(sizeof(*d));
    if (!d) { duckdb_init_set_error(info, "ducknng: out of memory"); return; }
    memset(d, 0, sizeof(*d));
    if (ducknng_runtime_workers_snapshot(ctx->rt, NULL, &d->rows, &d->count, &errmsg) != 0) {
        duckdb_free(d);
        duckdb_init_set_error(info, errmsg ? errmsg : "ducknng: snapshot failed");
        if (errmsg) duckdb_free(errmsg);
        return;
    }
    duckdb_init_set_max_threads(info, 1);
    duckdb_init_set_init_data(info, d, destroy_worker_scan);
}

static void ducknng_list_workers_scan(duckdb_function_info info, duckdb_data_chunk output) {
    worker_scan_data *d = (worker_scan_data *)duckdb_function_get_init_data(info);
    idx_t cap = duckdb_vector_size();
    idx_t n = 0;
    uint64_t *tls = (uint64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 2));
    while (d->offset < d->count && n < cap) {
        ducknng_worker_entry *w = &d->rows[d->offset++];
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 0), n, w->pool_name ? w->pool_name : "");
        duckdb_vector_assign_string_element(duckdb_data_chunk_get_vector(output, 1), n, w->url ? w->url : "");
        tls[n] = w->tls_config_id;
        n++;
    }
    duckdb_data_chunk_set_size(output, n);
}

static void ducknng_hybrid_rewrite_scalar(duckdb_function_info info,
    duckdb_data_chunk input, duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    uint64_t conn_id = hybrid_scalar_conn_id(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *sql = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        int resolve_schema = (ncols >= 2 && !arg_is_null(duckdb_data_chunk_get_vector(input, 1), row))
            ? (arg_bool(duckdb_data_chunk_get_vector(input, 1), row, true) ? 1 : 0) : 1;
        char *rew = NULL, *eps = NULL, *errmsg = NULL;
        int64_t frags = 0, pushed = 0;
        if (!sql || !sql[0]) {
            if (sql) duckdb_free(sql);
            duckdb_scalar_function_set_error(info, "ducknng: hybrid_rewrite requires nonempty SQL");
            return;
        }
        if (hybrid_run_rewrite(ctx, conn_id, resolve_schema, sql, &rew, &frags, &pushed, &eps, &errmsg) != 0) {
            duckdb_free(sql);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: hybrid_rewrite failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        duckdb_vector_assign_string_element(output, row, rew);
        duckdb_free(sql);
        duckdb_free(rew);
        if (eps) duckdb_free(eps);
    }
}

static void ducknng_hybrid_plan_scalar(duckdb_function_info info,
    duckdb_data_chunk input, duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    uint64_t conn_id = hybrid_scalar_conn_id(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    idx_t ncols = duckdb_data_chunk_get_column_count(input);
    idx_t row;
    duckdb_vector hash_vec = duckdb_struct_vector_get_child(output, 0);
    duckdb_vector rew_vec = duckdb_struct_vector_get_child(output, 1);
    int64_t *frags_out = (int64_t *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 2));
    int64_t *pushed_out = (int64_t *)duckdb_vector_get_data(duckdb_struct_vector_get_child(output, 3));
    duckdb_vector eps_vec = duckdb_struct_vector_get_child(output, 4);

    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *sql = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        int resolve_schema = (ncols >= 2 && !arg_is_null(duckdb_data_chunk_get_vector(input, 1), row))
            ? (arg_bool(duckdb_data_chunk_get_vector(input, 1), row, true) ? 1 : 0) : 1;
        char *rew = NULL, *eps = NULL, *errmsg = NULL;
        int64_t frags = 0, pushed = 0;
        unsigned char digest[32];
        char hex[65];
        static const char hx[] = "0123456789abcdef";
        int k;

        if (!sql || !sql[0]) {
            if (sql) duckdb_free(sql);
            duckdb_scalar_function_set_error(info, "ducknng: hybrid_plan requires nonempty SQL");
            return;
        }
        if (hybrid_run_rewrite(ctx, conn_id, resolve_schema, sql, &rew, &frags, &pushed, &eps, &errmsg) != 0) {
            duckdb_free(sql);
            duckdb_scalar_function_set_error(info, errmsg ? errmsg : "ducknng: hybrid_plan failed");
            if (errmsg) duckdb_free(errmsg);
            return;
        }
        {
            mbedtls_sha256_context sc;
            mbedtls_sha256_init(&sc);
            mbedtls_sha256_starts(&sc, 0);
            mbedtls_sha256_update(&sc, (const unsigned char *)sql, strlen(sql));
            mbedtls_sha256_finish(&sc, digest);
            mbedtls_sha256_free(&sc);
            for (k = 0; k < 32; k++) {
                hex[k * 2] = hx[(digest[k] >> 4) & 0x0F];
                hex[k * 2 + 1] = hx[digest[k] & 0x0F];
            }
            hex[64] = '\0';
        }
        duckdb_vector_assign_string_element_len(hash_vec, row, hex, 64);
        duckdb_vector_assign_string_element(rew_vec, row, rew);
        frags_out[row] = frags;
        pushed_out[row] = pushed;
        duckdb_vector_assign_string_element(eps_vec, row, eps ? eps : "[]");
        duckdb_free(sql);
        duckdb_free(rew);
        if (eps) duckdb_free(eps);
    }
}

static int register_hybrid_scalar_set(duckdb_connection con, const char *name,
    duckdb_scalar_function_t fn, ducknng_sql_context *ctx,
    idx_t min_p, idx_t max_p, duckdb_logical_type *params, duckdb_logical_type ret_type) {
    duckdb_scalar_function_set set = duckdb_create_scalar_function_set(name);
    idx_t n, j;
    int ok = (set != NULL);
    for (n = min_p; n <= max_p && ok; n++) {
        duckdb_scalar_function f = duckdb_create_scalar_function();
        if (!f) { ok = 0; break; }
        duckdb_scalar_function_set_name(f, name);
        for (j = 0; j < n; j++) duckdb_scalar_function_add_parameter(f, params[j]);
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
    if (set) duckdb_destroy_scalar_function_set(&set);
    return ok;
}

int ducknng_register_sql_hybrid(duckdb_connection con, ducknng_sql_context *ctx) {
    duckdb_logical_type t_str = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    duckdb_logical_type t_u64 = duckdb_create_logical_type(DUCKDB_TYPE_UBIGINT);
    duckdb_logical_type t_i64 = duckdb_create_logical_type(DUCKDB_TYPE_BIGINT);
    duckdb_logical_type t_bool = duckdb_create_logical_type(DUCKDB_TYPE_BOOLEAN);
    int ok = 1;

    {
        duckdb_logical_type p[4] = {t_str, t_str, t_u64, t_str};
        if (ok) ok = register_hybrid_scalar_set(con, "ducknng_register_remote_schema",
            ducknng_register_remote_schema_scalar, ctx, 2, 4, p, t_bool);
    }
    {
        duckdb_type p[1] = {DUCKDB_TYPE_VARCHAR};
        if (ok) ok = DUCKNNG_REGISTER_VOLATILE_SCALAR(con, "ducknng_unregister_remote_schema", 1,
            ducknng_unregister_remote_schema_scalar, ctx, p, DUCKDB_TYPE_BOOLEAN);
    }
    if (ok) ok = DUCKNNG_REGISTER_TABLE(con, "ducknng_list_remote_schemas", ctx, 0, NULL,
        ducknng_list_remote_schemas_bind, ducknng_list_remote_schemas_init, ducknng_list_remote_schemas_scan);

    {
        duckdb_logical_type p[3] = {t_str, t_str, t_u64};
        if (ok) ok = register_hybrid_scalar_set(con, "ducknng_register_worker",
            ducknng_register_worker_scalar, ctx, 2, 3, p, t_bool);
    }
    {
        duckdb_type p[2] = {DUCKDB_TYPE_VARCHAR, DUCKDB_TYPE_VARCHAR};
        if (ok) ok = DUCKNNG_REGISTER_VOLATILE_SCALAR(con, "ducknng_unregister_worker", 2,
            ducknng_unregister_worker_scalar, ctx, p, DUCKDB_TYPE_BOOLEAN);
    }
    if (ok) ok = DUCKNNG_REGISTER_TABLE(con, "ducknng_list_workers", ctx, 0, NULL,
        ducknng_list_workers_bind, ducknng_list_workers_init, ducknng_list_workers_scan);

    {
        duckdb_logical_type p[2] = {t_str, t_bool};
        if (ok) ok = register_hybrid_scalar_set(con, "ducknng_hybrid_rewrite",
            ducknng_hybrid_rewrite_scalar, ctx, 1, 2, p, t_str);
    }
    {
        duckdb_logical_type m[5] = {t_str, t_str, t_i64, t_i64, t_str};
        const char *nm[5] = {"sql_hash", "rewritten_sql", "remote_fragments", "pushed_predicates", "endpoints"};
        duckdb_logical_type st = duckdb_create_struct_type(m, nm, 5);
        duckdb_logical_type p[2] = {t_str, t_bool};
        if (ok) ok = register_hybrid_scalar_set(con, "ducknng_hybrid_plan",
            ducknng_hybrid_plan_scalar, ctx, 1, 2, p, st);
        duckdb_destroy_logical_type(&st);
    }
    {
        duckdb_logical_type m[4] = {t_str, t_str, t_i64, t_str};
        const char *nm[4] = {"rewritten_sql", "fragments_json", "workers_used", "stage"};
        duckdb_logical_type st = duckdb_create_struct_type(m, nm, 4);
        duckdb_logical_type p[4] = {t_str, t_str, t_str, t_bool};
        if (ok) ok = register_hybrid_scalar_set(con, "ducknng_scale_split",
            ducknng_scale_split_scalar, ctx, 2, 4, p, st);
        duckdb_destroy_logical_type(&st);
    }

    duckdb_destroy_logical_type(&t_str);
    duckdb_destroy_logical_type(&t_u64);
    duckdb_destroy_logical_type(&t_i64);
    duckdb_destroy_logical_type(&t_bool);
    return ok;
}
