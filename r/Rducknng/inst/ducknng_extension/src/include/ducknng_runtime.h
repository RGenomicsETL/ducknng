#pragma once
#include "duckdb_extension.h"
#include "ducknng_service.h"
#include "ducknng_thread.h"
#include "ducknng_http_client_stream.h"
#include "ducknng_registry.h"
#include <stddef.h>
#include <stdint.h>
#include <stdatomic.h>
#include <nng/supplemental/http/http.h>

/* ---------------------------------------------------------------------------
 * DuckDB log entry ring buffer
 * --------------------------------------------------------------------------- */
#define DUCKNNG_LOG_RING_CAP 512

typedef struct ducknng_log_entry {
    duckdb_timestamp ts;
    char *level;
    char *log_type;
    char *message;
} ducknng_log_entry;

typedef struct ducknng_log_ring {
    ducknng_log_entry entries[DUCKNNG_LOG_RING_CAP];
    size_t head;   /* index of oldest entry */
    size_t count;  /* number of valid entries (0..DUCKNNG_LOG_RING_CAP) */
    ducknng_mutex mu;
    int mu_initialized;
} ducknng_log_ring;

typedef struct ducknng_socket_pipe_event {
    uint64_t seq;
    uint64_t ts_ms;
    uint64_t pipe_id;
    int added;
} ducknng_socket_pipe_event;

typedef struct ducknng_client_socket {
    uint64_t socket_id;
    char *protocol;
    char *url;
    char *listen_url;
    nng_socket sock;
    nng_ctx ctx;
    nng_listener listener;
    int open;
    int connected;
    int has_ctx;
    int has_listener;
    int send_timeout_ms;
    int recv_timeout_ms;
    ducknng_mutex mu;
    ducknng_cond cv;
    uint32_t refcount;
    int closing;
    int mu_initialized;
    int cv_initialized;
    uint8_t *pending_request;
    size_t pending_request_len;
    uint8_t *pending_reply;
    size_t pending_reply_len;
    int monitor_enabled;
    ducknng_socket_pipe_event *mon_events;
    size_t mon_start;
    size_t mon_count;
    size_t mon_cap;
    uint64_t mon_next_seq;
    uint64_t mon_dropped;
} ducknng_client_socket;

typedef struct ducknng_tls_config {
    uint64_t tls_config_id;
    char *source;
    ducknng_tls_opts opts;
} ducknng_tls_config;

enum ducknng_client_aio_phase {
    DUCKNNG_CLIENT_AIO_PHASE_SEND = 1,
    DUCKNNG_CLIENT_AIO_PHASE_RECV = 2,
    DUCKNNG_CLIENT_AIO_PHASE_HTTP = 3
};

enum ducknng_client_aio_kind {
    DUCKNNG_CLIENT_AIO_KIND_REQUEST = 1,
    DUCKNNG_CLIENT_AIO_KIND_SEND = 2,
    DUCKNNG_CLIENT_AIO_KIND_RECV = 3,
    DUCKNNG_CLIENT_AIO_KIND_NCURL = 4,
    DUCKNNG_CLIENT_AIO_KIND_NCURL_STREAM_OPEN = 5,
    DUCKNNG_CLIENT_AIO_KIND_NCURL_STREAM_RECV = 6
};

enum ducknng_client_aio_state {
    DUCKNNG_CLIENT_AIO_PENDING = 0,
    DUCKNNG_CLIENT_AIO_READY = 1,
    DUCKNNG_CLIENT_AIO_ERROR = 2,
    DUCKNNG_CLIENT_AIO_CANCELLED = 3,
    DUCKNNG_CLIENT_AIO_COLLECTED = 4
};

typedef struct ducknng_client_aio {
    struct ducknng_runtime *rt;
    uint64_t aio_id;
    uint64_t socket_id;
    ducknng_client_socket *socket_ref;
    nng_socket sock;
    nng_ctx ctx;
    nng_aio *aio;
    nng_msg *reply_msg;
    nng_url *http_url;
    nng_http_client *http_client;
    nng_http_req *http_req;
    nng_http_res *http_res;
    uint16_t http_status;
    char *http_headers_json;
    uint8_t *http_body;
    size_t http_body_len;
    size_t http_body_capacity;
    char *http_body_text;
    uint64_t http_stream_id;
    ducknng_http_client_stream *http_stream_ref;
    int http_end_of_stream;
    int http_stream_claimed;
    int owns_socket;
    int open;
    int has_ctx;
    int kind;
    int phase;
    int state;
    int timeout_ms;
    int send_done;
    int recv_done;
    int send_result;
    int recv_result;
    uint64_t started_ms;
    uint64_t finished_ms;
    /* non-zero: pending browser fetch op in the wasm bridge's JS op table */
    uint64_t wasm_op_id;
    char *error;
} ducknng_client_aio;

typedef struct ducknng_user_codec {
    char *content_type; /* lower-cased, trimmed */
    char *function_name; /* DuckDB scalar function name */
} ducknng_user_codec;

typedef struct ducknng_obj_store {
    char *name;
    int is_s3;
    char *root_uri;   /* local directory path or original s3:// URI */
    char *bucket;
    char *prefix;
    char *endpoint;
    char *region;
    char *access_key; /* secret: never exposed by introspection */
    char *secret_key; /* secret: never exposed by introspection */
    char *session_token; /* secret: never exposed by introspection */
    int path_style;
    uint64_t tls_config_id;
    int timeout_ms;
} ducknng_obj_store;

typedef struct ducknng_remote_schema {
    char *schema_name;
    char *url;
    uint64_t tls_config_id;
    char *remote_schema;
} ducknng_remote_schema;

typedef struct ducknng_worker_entry {
    char *pool_name;
    char *url;
    uint64_t tls_config_id;
} ducknng_worker_entry;

typedef struct ducknng_http_profile {
    char *profile_id;
    char *scheme;
    char *host;
    uint16_t port;
    int has_port;
    char *path_prefix;
    char *method;
    int tls_required;
    char *auth_header_name;
    char *auth_header_value; /* secret: never exposed by introspection */
    char *allow_subjects_json; /* JSON array of strings; NULL = no subject restriction */
    uint64_t version;
    uint64_t created_ms;
    uint64_t updated_ms;
    uint64_t expires_at_ms;
} ducknng_http_profile;

typedef struct ducknng_http_profile_info {
    char *profile_id;
    char *scheme;
    char *host;
    uint16_t port;
    int has_port;
    char *path_prefix;
    char *method;
    int tls_required;
    char *auth_header_names_json;
    char *allow_subjects_json;
    uint64_t version;
    uint64_t created_ms;
    uint64_t updated_ms;
    uint64_t expires_at_ms;
} ducknng_http_profile_info;

/* Effective execution subject supplied by the host or service layer while it
 * runs SQL on behalf of a caller. All strings are borrowed: the setter caller
 * owns the storage and must clear the context before releasing it. This is a
 * host/internal C surface only; it must never be reachable from SQL, or a
 * query could mint its own subject and defeat profile admission. */
typedef struct ducknng_execution_subject {
    const char *peer_identity; /* verified transport identity when available */
    const char *subject;       /* effective capability/accounting subject */
    const char *principal;     /* mapped application principal when available */
    const char *claims_json;   /* optional context; not interpreted by profile admission */
    uint64_t pipe_id;          /* NNG pipe that delivered the request; 0 when there is none */
} ducknng_execution_subject;

/* Kind of ducknng scope currently executing SQL on one DuckDB connection.
 * The kinds are mutually exclusive: an authorizer or HTTP route scope is a
 * request scope that also carries its borrowed callback context. */
typedef enum ducknng_connection_scope {
    DUCKNNG_CONNECTION_SCOPE_NONE = 0,
    DUCKNNG_CONNECTION_SCOPE_REQUEST = 1,
    DUCKNNG_CONNECTION_SCOPE_SESSION = 2,
    DUCKNNG_CONNECTION_SCOPE_AUTHORIZER = 3,
    DUCKNNG_CONNECTION_SCOPE_HTTP_ROUTE = 4
} ducknng_connection_scope;

/* Execution context bound to the DuckDB connection that runs a scope's SQL.
 * DuckDB runs bind, init, and scan on different threads, so the connection id,
 * not thread-local state, is the carrier that reaches every pipeline thread.
 * At most one record exists per connection id; installing a second one fails.
 * A record with no subject strings is a present anonymous scope, distinct
 * from no record at all. has_subject records whether the scope runs on behalf
 * of a dispatched caller (an anonymous one included); authorizer callbacks,
 * which run before the caller's subject is decided, and timer hooks have
 * none. A pipe_close hook installs the closed pipe as its subject. Records
 * live in rt->context_bindings under rt->mu.
 *
 * The four strings are owned copies. auth_ctx and http_ctx are borrowed: the
 * scope that installs them runs exactly one synchronous duckdb_query() and
 * removes the record only after that call returns and its result is
 * materialized, so the pointed-to contexts outlive every reader of the
 * record. A scope that ever keeps a pending or streaming result past its
 * leave call must own these contexts instead of borrowing them. */
typedef struct ducknng_connection_context {
    uint64_t connection_id;
    ducknng_connection_scope scope;
    int has_subject;
    char *peer_identity;
    char *principal;
    char *subject;
    char *claims_json;
    uint64_t pipe_id;
    const ducknng_authorizer_context *auth_ctx;   /* AUTHORIZER only */
    const ducknng_http_request_context *http_ctx; /* HTTP_ROUTE only */
} ducknng_connection_context;

/* Value copy of one record taken under rt->mu. The pointers borrow the
 * record's storage and stay valid only while the caller is executing SQL on
 * that connection inside the installing scope; callers copy what they keep. */
typedef struct ducknng_connection_context_view {
    ducknng_connection_scope scope;
    int has_subject;
    const char *peer_identity;
    const char *principal;
    const char *subject;
    const char *claims_json;
    uint64_t pipe_id;
    const ducknng_authorizer_context *auth_ctx;
    const ducknng_http_request_context *http_ctx;
} ducknng_connection_context_view;

typedef struct ducknng_runtime {
    duckdb_connection init_con;
    duckdb_connection codec_con;   /* dedicated connection for body codec SQL */
    ducknng_mutex mu;
    ducknng_mutex init_con_mu;
    ducknng_mutex codec_con_mu;    /* serializes codec_con queries */
    ducknng_mutex execution_pool_mu;
    ducknng_cond execution_pool_cv;
    ducknng_cond aio_cv;
    int execution_pool_cv_initialized;
    int aio_cv_initialized;
    int init_con_mu_initialized;
    int codec_con_mu_initialized;  /* 1 after codec_con_mu is ready */
    int execution_pool_mu_initialized;
    duckdb_connection *execution_pool;
    int *execution_pool_busy;
    size_t execution_pool_count;
    size_t execution_pool_capacity;
    size_t execution_pool_max;
    ducknng_service **services;
    size_t service_count;
    size_t service_cap;
    ducknng_client_socket **client_sockets;
    size_t client_socket_count;
    size_t client_socket_cap;
    ducknng_client_aio **client_aios;
    size_t client_aio_count;
    size_t client_aio_cap;
    ducknng_http_client_stream **http_client_streams;
    size_t http_client_stream_count;
    size_t http_client_stream_cap;
    ducknng_tls_config **tls_configs;
    size_t tls_config_count;
    size_t tls_config_cap;
    ducknng_user_codec *user_codecs;
    size_t user_codec_count;
    size_t user_codec_cap;
    ducknng_http_profile *http_profiles;
    size_t http_profile_count;
    size_t http_profile_cap;
    ducknng_obj_store *obj_stores;
    size_t obj_store_count;
    size_t obj_store_cap;
    ducknng_remote_schema *remote_schemas;
    size_t remote_schema_count;
    size_t remote_schema_cap;
    ducknng_worker_entry *workers;
    size_t worker_count;
    size_t worker_cap;
    ducknng_connection_context *context_bindings;
    size_t context_binding_count;
    size_t context_binding_cap;
    uint64_t next_service_id;
    uint64_t next_client_socket_id;
    uint64_t next_client_aio_id;
    uint64_t next_http_client_stream_id;
    uint64_t next_tls_config_id;
    uint64_t next_http_profile_version;
    int shutting_down;
    int log_capture_enabled; /* 1 when the log storage was registered at load */
    atomic_uintptr_t current_request_service_ptr;
    ducknng_method_registry registry;
    /* SQL-defined method entries, retained until runtime destroy so dispatch
     * snapshots of replaced or unregistered methods stay valid. */
    struct ducknng_sql_method *sql_methods;
    ducknng_log_ring log_ring;
} ducknng_runtime;

/* User codec helpers. Registry is keyed by lower-cased trimmed content_type.
 * register: upserts (content_type -> function_name); returns 1 on success.
 * unregister: removes; returns 1 if an entry was removed.
 * find: returns a strdup-ed function_name (caller frees) or NULL. */
int ducknng_runtime_register_user_codec(ducknng_runtime *rt, const char *content_type,
    const char *function_name, char **errmsg);
int ducknng_runtime_unregister_user_codec(ducknng_runtime *rt, const char *content_type);
char *ducknng_runtime_find_user_codec(ducknng_runtime *rt, const char *content_type);

int ducknng_runtime_upsert_http_profile(ducknng_runtime *rt, const char *profile_id,
    const char *scheme, const char *host, int32_t port, int has_port,
    const char *path_prefix, const char *method, int tls_required,
    const char *auth_header_name, const char *auth_header_value,
    uint64_t expires_at_ms, const char *allow_subjects_json, char **errmsg);
int ducknng_runtime_drop_http_profile(ducknng_runtime *rt, const char *profile_id);
int ducknng_runtime_http_profiles_snapshot(ducknng_runtime *rt,
    ducknng_http_profile_info **out_profiles, size_t *out_count, char **errmsg);
void ducknng_runtime_http_profiles_snapshot_free(ducknng_http_profile_info *profiles, size_t count);
void ducknng_http_profile_info_reset(ducknng_http_profile_info *info);
void ducknng_runtime_http_profiles_reset(ducknng_runtime *rt);
/* has_connection_id/connection_id identify the DuckDB connection executing
 * the calling query, when known; subject-restricted profiles are admitted
 * against the current thread's execution subject or the subject bound to that
 * connection. */
int ducknng_runtime_resolve_http_profile_headers(ducknng_runtime *rt,
    const char *profile_id, const char *url, const char *method,
    const char *headers_json, int has_connection_id, uint64_t connection_id,
    char **out_headers_json, char **errmsg);

void ducknng_obj_store_reset(ducknng_obj_store *st);
int ducknng_runtime_register_obj_store(ducknng_runtime *rt, const char *name,
    const char *root_uri, const char *options_json, char **errmsg);
int ducknng_runtime_unregister_obj_store(ducknng_runtime *rt, const char *name);
int ducknng_runtime_copy_obj_store(ducknng_runtime *rt, const char *name,
    ducknng_obj_store *out, char **errmsg);
int ducknng_runtime_obj_stores_snapshot(ducknng_runtime *rt,
    ducknng_obj_store **out_stores, size_t *out_count, char **errmsg);
void ducknng_runtime_obj_stores_snapshot_free(ducknng_obj_store *stores, size_t count);
int ducknng_runtime_copy_tls_opts(ducknng_runtime *rt, uint64_t tls_config_id,
    ducknng_tls_opts *out_opts, char **errmsg);

int ducknng_runtime_register_remote_schema(ducknng_runtime *rt, const char *schema_name,
    const char *url, uint64_t tls_config_id, const char *remote_schema, char **errmsg);
int ducknng_runtime_unregister_remote_schema(ducknng_runtime *rt, const char *schema_name);
int ducknng_runtime_remote_schemas_snapshot(ducknng_runtime *rt,
    ducknng_remote_schema **out_rows, size_t *out_count, char **errmsg);
void ducknng_runtime_remote_schemas_snapshot_free(ducknng_remote_schema *rows, size_t count);

int ducknng_runtime_register_worker(ducknng_runtime *rt, const char *pool_name,
    const char *url, uint64_t tls_config_id, char **errmsg);
int ducknng_runtime_unregister_worker(ducknng_runtime *rt, const char *pool_name, const char *url);
int ducknng_runtime_workers_snapshot(ducknng_runtime *rt, const char *pool_filter,
    ducknng_worker_entry **out_rows, size_t *out_count, char **errmsg);
void ducknng_runtime_workers_snapshot_free(ducknng_worker_entry *rows, size_t count);

int ducknng_runtime_init(duckdb_connection connection, duckdb_extension_info info,
    struct duckdb_extension_access *access, ducknng_runtime **out_rt);
void ducknng_runtime_destroy(ducknng_runtime *rt);
ducknng_service *ducknng_runtime_find_service(ducknng_runtime *rt, const char *name);
int ducknng_runtime_add_service(ducknng_runtime *rt, ducknng_service *svc, char **errmsg);
ducknng_service *ducknng_runtime_remove_service(ducknng_runtime *rt, const char *name);
ducknng_client_socket *ducknng_runtime_find_client_socket(ducknng_runtime *rt, uint64_t socket_id);
ducknng_client_socket *ducknng_runtime_acquire_client_socket(ducknng_runtime *rt, uint64_t socket_id);
int ducknng_runtime_socket_monitor_enable(ducknng_runtime *rt, uint64_t socket_id, char **errmsg);
int ducknng_runtime_socket_monitor_snapshot(ducknng_runtime *rt, uint64_t socket_id,
    uint64_t after_seq, uint64_t max_events, ducknng_socket_pipe_event **out_events,
    size_t *out_count, uint64_t *out_dropped, char **errmsg);
int ducknng_runtime_socket_monitor_wait(ducknng_runtime *rt, uint64_t socket_id,
    uint64_t after_seq, uint64_t timeout_ms, uint64_t *out_seq, char **errmsg);
void ducknng_runtime_release_client_socket(ducknng_client_socket *sock);
void ducknng_client_socket_destroy(ducknng_client_socket *sock);
int ducknng_runtime_add_client_socket(ducknng_runtime *rt, ducknng_client_socket *sock, char **errmsg);
ducknng_client_socket *ducknng_runtime_remove_client_socket(ducknng_runtime *rt, uint64_t socket_id);
int ducknng_runtime_add_client_aio(ducknng_runtime *rt, ducknng_client_aio *aio, char **errmsg);
ducknng_client_aio *ducknng_runtime_remove_client_aio(ducknng_runtime *rt, uint64_t aio_id);
void ducknng_client_aio_destroy(ducknng_client_aio *aio);
int ducknng_runtime_add_http_client_stream(ducknng_runtime *rt,
    ducknng_http_client_stream *stream, char **errmsg);
ducknng_http_client_stream *ducknng_runtime_find_http_client_stream_locked(
    ducknng_runtime *rt, uint64_t stream_id);
ducknng_http_client_stream *ducknng_runtime_remove_http_client_stream(
    ducknng_runtime *rt, uint64_t stream_id);
void ducknng_runtime_release_http_client_stream(ducknng_runtime *rt,
    ducknng_http_client_stream *stream);
ducknng_tls_config *ducknng_runtime_find_tls_config(ducknng_runtime *rt, uint64_t tls_config_id);
int ducknng_runtime_add_tls_config(ducknng_runtime *rt, ducknng_tls_config *cfg, char **errmsg);
ducknng_tls_config *ducknng_runtime_remove_tls_config(ducknng_runtime *rt, uint64_t tls_config_id);
duckdb_connection ducknng_runtime_execution_connection(ducknng_runtime *rt);
const char *ducknng_runtime_execution_model(ducknng_runtime *rt);
uint64_t ducknng_runtime_execution_pool_max(ducknng_runtime *rt);
int ducknng_runtime_set_execution_pool_max(ducknng_runtime *rt, uint64_t requested,
    uint64_t *out_effective, char **errmsg);
void ducknng_runtime_execution_lane_lock(ducknng_runtime *rt);
void ducknng_runtime_execution_lane_unlock(ducknng_runtime *rt);
void ducknng_runtime_init_con_lock(ducknng_runtime *rt);
void ducknng_runtime_init_con_unlock(ducknng_runtime *rt);
duckdb_connection ducknng_runtime_codec_connection(ducknng_runtime *rt);
void ducknng_runtime_codec_connection_lock(ducknng_runtime *rt);
void ducknng_runtime_codec_connection_unlock(ducknng_runtime *rt);
/* One synchronous use of codec_con on behalf of the SQL connection
 * parent_connection_id. Enter fails without blocking when the parent is
 * codec_con itself (codec_con_mu is not recursive); otherwise it locks
 * codec_con_mu and, when the parent has an execution-context record, installs
 * a copy for codec_con so codec SQL keeps the caller's scope and identity. A
 * parent without a record yields no codec record. On success the scope owns
 * the mutex until leave, which removes the record before unlocking. The
 * parent's borrowed auth and HTTP pointers stay valid because the parent is
 * blocked in its own synchronous query for the whole codec window. */
typedef struct ducknng_codec_scope {
    uint64_t codec_connection_id;
    int context_installed;
} ducknng_codec_scope;
int ducknng_runtime_codec_enter(ducknng_runtime *rt, uint64_t parent_connection_id,
    const char *recursion_error, ducknng_codec_scope *scope, char **errmsg);
void ducknng_runtime_codec_leave(ducknng_runtime *rt, ducknng_codec_scope *scope);
void ducknng_runtime_current_request_service_set(ducknng_runtime *rt, ducknng_service *svc);
ducknng_service *ducknng_runtime_current_request_service_get(ducknng_runtime *rt);
ducknng_service *ducknng_runtime_current_thread_request_service_get(ducknng_runtime *rt);
void ducknng_runtime_current_http_request_context_set(ducknng_runtime *rt,
    const ducknng_http_request_context *request_ctx);
const ducknng_http_request_context *ducknng_runtime_current_thread_http_request_context_get(
    ducknng_runtime *rt);
void ducknng_runtime_current_authorizer_context_set(ducknng_runtime *rt,
    const ducknng_authorizer_context *auth_ctx);
const ducknng_authorizer_context *ducknng_runtime_current_thread_authorizer_context_get(ducknng_runtime *rt);
void ducknng_runtime_current_execution_subject_set(ducknng_runtime *rt,
    const ducknng_execution_subject *subject_ctx);
const ducknng_execution_subject *ducknng_runtime_current_thread_execution_subject_get(
    ducknng_runtime *rt);
/* Installs the complete record for connection_id. subject is NULL for a scope
 * without a dispatched caller. auth_ctx is required for AUTHORIZER and http_ctx for
 * HTTP_ROUTE; both must be NULL otherwise. Fails without modifying the map
 * on invalid arguments, allocation failure, or an existing record. */
int ducknng_runtime_connection_context_install(ducknng_runtime *rt,
    uint64_t connection_id, ducknng_connection_scope scope,
    const ducknng_execution_subject *subject,
    const ducknng_authorizer_context *auth_ctx,
    const ducknng_http_request_context *http_ctx, char **errmsg);
void ducknng_runtime_connection_context_remove(ducknng_runtime *rt,
    uint64_t connection_id);
/* Returns NONE when no record is installed for connection_id. */
ducknng_connection_scope ducknng_runtime_connection_scope_get(ducknng_runtime *rt,
    uint64_t connection_id);
/* Returns 1 and fills *out when a record exists, 0 when none exists. */
int ducknng_runtime_connection_context_view_get(ducknng_runtime *rt,
    uint64_t connection_id, ducknng_connection_context_view *out);
/* Returns a duckdb-allocated copy of the subject bound to connection_id, or
 * NULL when no record is installed or the record is anonymous. Caller frees
 * with duckdb_free. */
char *ducknng_runtime_execution_subject_for_connection_dup(ducknng_runtime *rt,
    uint64_t connection_id);

/* Log ring helpers */
void ducknng_log_ring_init(ducknng_log_ring *ring);
void ducknng_log_ring_destroy(ducknng_log_ring *ring);
void ducknng_log_ring_append(ducknng_log_ring *ring, const duckdb_timestamp *ts,
    const char *level, const char *log_type, const char *message);
/* DuckDB log storage write callback (duckdb_logger_write_log_entry_t-compatible).
 * extra_data must be a ducknng_runtime *. */
void ducknng_log_write_entry(void *extra_data, duckdb_timestamp *timestamp,
    const char *level, const char *log_type, const char *log_message);
/* Snapshot: caller provides arrays of at least DUCKNNG_LOG_RING_CAP entries.
 * Returns the number of entries written. Caller must free each non-NULL
 * level/log_type/message string with duckdb_free. */
size_t ducknng_log_ring_snapshot(ducknng_log_ring *ring,
    duckdb_timestamp *out_ts, char **out_level, char **out_log_type, char **out_message);
