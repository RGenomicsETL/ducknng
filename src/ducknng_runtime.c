#include "ducknng_runtime.h"
#include "ducknng_sql_method.h"
#include "ducknng_wasm_fetch_bridge.h"
#include "ducknng_manifest.h"
#include "ducknng_nng_compat.h"
#include "ducknng_util.h"
#include <mbedtls/platform_util.h>
#include <limits.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

DUCKDB_EXTENSION_EXTERN

static void ducknng_connection_context_reset(ducknng_connection_context *rec);

/* The database handle DuckDB passes to the extension entry point is valid only
 * while the entry point runs, so every connection the runtime will ever use
 * is opened there. The pool cannot grow afterwards. */
#define DUCKNNG_EXECUTION_POOL_SIZE 64

static _Thread_local ducknng_runtime *g_thread_request_runtime = NULL;
static _Thread_local ducknng_service *g_thread_request_service = NULL;
static _Thread_local ducknng_runtime *g_thread_http_request_runtime = NULL;
static _Thread_local const ducknng_http_request_context *g_thread_http_request_context = NULL;
static _Thread_local ducknng_runtime *g_thread_authorizer_runtime = NULL;
static _Thread_local const ducknng_authorizer_context *g_thread_authorizer_context = NULL;
static _Thread_local ducknng_runtime *g_thread_execution_subject_runtime = NULL;
static _Thread_local const ducknng_execution_subject *g_thread_execution_subject = NULL;

/* DuckDB runs the entry point once for each database that loads the
 * extension, so each call creates the runtime of one database. */
int ducknng_runtime_init(duckdb_connection connection, duckdb_extension_info info,
    struct duckdb_extension_access *access, ducknng_runtime **out_rt) {
    duckdb_database *db_ptr = NULL;
    duckdb_database db = NULL;
    ducknng_runtime *rt = NULL;
    duckdb_log_storage log_storage;
    char *errmsg = NULL;
    if (!access || !info || !out_rt) return 0;
    db_ptr = access->get_database(info);
    if (!db_ptr || !*db_ptr) {
        access->set_error(info, "ducknng: missing database handle");
        return 0;
    }
    db = *db_ptr;
    rt = (ducknng_runtime *)duckdb_malloc(sizeof(*rt));
    if (!rt) {
        access->set_error(info, "ducknng: out of memory");
        return 0;
    }
    memset(rt, 0, sizeof(*rt));
    rt->init_con = connection;
    rt->next_service_id = 1;
    rt->next_client_socket_id = 1;
    rt->next_client_aio_id = 1;
    rt->next_http_client_stream_id = 1;
    rt->next_tls_config_id = 1;
    rt->next_http_profile_version = 1;
    atomic_store_explicit(&rt->current_request_service_ptr, (uintptr_t)0, memory_order_release);
    if (ducknng_mutex_init(&rt->mu) != 0) {
        duckdb_free(rt);
        access->set_error(info, "ducknng: failed to initialize runtime mutex");
        return 0;
    }
    if (ducknng_mutex_init(&rt->init_con_mu) != 0) {
        ducknng_mutex_destroy(&rt->mu);
        duckdb_free(rt);
        access->set_error(info, "ducknng: failed to initialize runtime init connection mutex");
        return 0;
    }
    rt->init_con_mu_initialized = 1;
    if (ducknng_mutex_init(&rt->codec_con_mu) != 0) {
        ducknng_mutex_destroy(&rt->init_con_mu);
        ducknng_mutex_destroy(&rt->mu);
        duckdb_free(rt);
        access->set_error(info, "ducknng: failed to initialize runtime codec connection mutex");
        return 0;
    }
    rt->codec_con_mu_initialized = 1;
    if (duckdb_connect(db, &rt->codec_con) == DuckDBError || !rt->codec_con) {
        ducknng_mutex_destroy(&rt->codec_con_mu);
        ducknng_mutex_destroy(&rt->init_con_mu);
        ducknng_mutex_destroy(&rt->mu);
        duckdb_free(rt);
        access->set_error(info, "ducknng: failed to open codec connection");
        return 0;
    }
    if (ducknng_mutex_init(&rt->execution_pool_mu) != 0) {
        ducknng_mutex_destroy(&rt->init_con_mu);
        ducknng_mutex_destroy(&rt->mu);
        duckdb_free(rt);
        access->set_error(info, "ducknng: failed to initialize runtime execution pool mutex");
        return 0;
    }
    rt->execution_pool_mu_initialized = 1;
    if (ducknng_cond_init(&rt->execution_pool_cv) == 0) rt->execution_pool_cv_initialized = 1;
    rt->execution_pool_capacity = DUCKNNG_EXECUTION_POOL_SIZE;
    rt->execution_pool = (duckdb_connection *)duckdb_malloc(sizeof(*rt->execution_pool) * rt->execution_pool_capacity);
    rt->execution_pool_busy = (int *)duckdb_malloc(sizeof(*rt->execution_pool_busy) * rt->execution_pool_capacity);
    if (rt->execution_pool && rt->execution_pool_busy) {
        size_t pi;
        memset(rt->execution_pool, 0, sizeof(*rt->execution_pool) * rt->execution_pool_capacity);
        memset(rt->execution_pool_busy, 0, sizeof(*rt->execution_pool_busy) * rt->execution_pool_capacity);
        for (pi = 0; pi < rt->execution_pool_capacity; pi++) {
            duckdb_connection pool_con = NULL;
            if (duckdb_connect(db, &pool_con) == DuckDBError || !pool_con) break;
            rt->execution_pool[rt->execution_pool_count++] = pool_con;
        }
    }
    rt->execution_pool_capacity = rt->execution_pool_count;
    rt->execution_pool_max = rt->execution_pool_count;
    if (ducknng_cond_init(&rt->aio_cv) == 0) rt->aio_cv_initialized = 1;
    ducknng_log_ring_init(&rt->log_ring);
    ducknng_method_registry_init(&rt->registry);
    if (!ducknng_register_builtin_methods(rt, &errmsg)) {
        ducknng_method_registry_destroy(&rt->registry);
        if (rt->execution_pool) {
            size_t pi;
            for (pi = 0; pi < rt->execution_pool_count; pi++) {
                if (rt->execution_pool[pi]) duckdb_disconnect(&rt->execution_pool[pi]);
            }
            duckdb_free(rt->execution_pool);
        }
        if (rt->execution_pool_busy) duckdb_free(rt->execution_pool_busy);
        if (rt->aio_cv_initialized) ducknng_cond_destroy(&rt->aio_cv);
        if (rt->execution_pool_cv_initialized) ducknng_cond_destroy(&rt->execution_pool_cv);
        if (rt->execution_pool_mu_initialized) ducknng_mutex_destroy(&rt->execution_pool_mu);
        if (rt->codec_con) duckdb_disconnect(&rt->codec_con);
        if (rt->codec_con_mu_initialized) ducknng_mutex_destroy(&rt->codec_con_mu);
        if (rt->init_con_mu_initialized) ducknng_mutex_destroy(&rt->init_con_mu);
        ducknng_mutex_destroy(&rt->mu);
        duckdb_free(rt);
        access->set_error(info, errmsg ? errmsg : "ducknng: failed to register builtin methods");
        if (errmsg) duckdb_free(errmsg);
        return 0;
    }
    /* The log storage is registered here for the same reason the pool is opened
     * here. On failure DuckDB keeps no reference and the ring stays unused. */
    log_storage = duckdb_create_log_storage();
    if (log_storage) {
        duckdb_log_storage_set_name(log_storage, "ducknng");
        duckdb_log_storage_set_extra_data(log_storage, rt, NULL);
        duckdb_log_storage_set_write_log_entry(log_storage,
            (duckdb_logger_write_log_entry_t)ducknng_log_write_entry);
        if (duckdb_register_log_storage(db, log_storage) == DuckDBSuccess) rt->log_capture_enabled = 1;
        else duckdb_destroy_log_storage(&log_storage);
    }
    *out_rt = rt;
    return 1;
}

void ducknng_runtime_release_client_socket(ducknng_client_socket *sock) {
    if (!sock || !sock->mu_initialized) return;
    ducknng_mutex_lock(&sock->mu);
    if (sock->refcount > 0) sock->refcount--;
    if (sock->closing && sock->refcount == 0 && sock->cv_initialized) {
        ducknng_cond_broadcast(&sock->cv);
    }
    ducknng_mutex_unlock(&sock->mu);
}

static void ducknng_client_socket_pipe_cb(nng_pipe pipe, nng_pipe_ev ev, void *arg) {
    ducknng_client_socket *cs = (ducknng_client_socket *)arg;
    int added;
    size_t idx;
    if (!cs) return;
    if (ev == NNG_PIPE_EV_ADD_POST) added = 1;
    else if (ev == NNG_PIPE_EV_REM_POST) added = 0;
    else return;
    if (cs->mu_initialized) ducknng_mutex_lock(&cs->mu);
    if (cs->monitor_enabled) {
        if (!cs->mon_events) {
            cs->mon_cap = 256;
            cs->mon_events = (ducknng_socket_pipe_event *)duckdb_malloc(sizeof(*cs->mon_events) * cs->mon_cap);
            cs->mon_start = 0;
            cs->mon_count = 0;
        }
        if (cs->mon_events && cs->mon_cap > 0) {
            if (cs->mon_count < cs->mon_cap) {
                idx = (cs->mon_start + cs->mon_count) % cs->mon_cap;
                cs->mon_count++;
            } else {
                idx = cs->mon_start;
                cs->mon_start = (cs->mon_start + 1) % cs->mon_cap;
                cs->mon_dropped++;
            }
            cs->mon_events[idx].seq = ++cs->mon_next_seq;
            cs->mon_events[idx].ts_ms = ducknng_now_ms();
            cs->mon_events[idx].pipe_id = (uint64_t)nng_pipe_id(pipe);
            cs->mon_events[idx].added = added;
            if (cs->cv_initialized) ducknng_cond_broadcast(&cs->cv);
        }
    }
    if (cs->mu_initialized) ducknng_mutex_unlock(&cs->mu);
}

int ducknng_runtime_socket_monitor_enable(ducknng_runtime *rt, uint64_t socket_id, char **errmsg) {
    ducknng_client_socket *cs;
    int already;
    int rv = 0;
    if (!rt) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: missing runtime");
        return -1;
    }
    cs = ducknng_runtime_acquire_client_socket(rt, socket_id);
    if (!cs) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: socket not found");
        return -1;
    }
    ducknng_mutex_lock(&cs->mu);
    already = cs->monitor_enabled;
    cs->monitor_enabled = 1;
    ducknng_mutex_unlock(&cs->mu);
    if (!already) {
        rv = ducknng_socket_monitor_notify(cs->sock, ducknng_client_socket_pipe_cb, cs);
        if (rv != 0 && errmsg) *errmsg = ducknng_strdup(ducknng_nng_strerror(rv));
    }
    ducknng_runtime_release_client_socket(cs);
    return rv == 0 ? 0 : -1;
}

int ducknng_runtime_socket_monitor_snapshot(ducknng_runtime *rt, uint64_t socket_id,
    uint64_t after_seq, uint64_t max_events, ducknng_socket_pipe_event **out_events,
    size_t *out_count, uint64_t *out_dropped, char **errmsg) {
    ducknng_client_socket *cs;
    ducknng_socket_pipe_event *out = NULL;
    size_t n = 0;
    size_t cap_events = max_events > (uint64_t)SIZE_MAX ? SIZE_MAX : (size_t)max_events;
    size_t i;
    if (out_events) *out_events = NULL;
    if (out_count) *out_count = 0;
    if (out_dropped) *out_dropped = 0;
    if (!rt || !out_events || !out_count) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: socket monitor snapshot requires output pointers");
        return -1;
    }
    cs = ducknng_runtime_acquire_client_socket(rt, socket_id);
    if (!cs) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: socket not found");
        return -1;
    }
    ducknng_mutex_lock(&cs->mu);
    if (!cs->monitor_enabled) {
        ducknng_mutex_unlock(&cs->mu);
        ducknng_runtime_release_client_socket(cs);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: socket is not monitored; call ducknng_monitor_socket() first");
        return -1;
    }
    if (out_dropped) *out_dropped = cs->mon_dropped;
    if (cs->mon_count > 0) {
        out = (ducknng_socket_pipe_event *)duckdb_malloc(sizeof(*out) * cs->mon_count);
        if (!out) {
            ducknng_mutex_unlock(&cs->mu);
            ducknng_runtime_release_client_socket(cs);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory snapshotting socket monitor");
            return -1;
        }
        for (i = 0; i < cs->mon_count; i++) {
            ducknng_socket_pipe_event ev = cs->mon_events[(cs->mon_start + i) % cs->mon_cap];
            if (ev.seq <= after_seq) continue;
            if (max_events > 0 && n >= cap_events) break;
            out[n++] = ev;
        }
    }
    ducknng_mutex_unlock(&cs->mu);
    ducknng_runtime_release_client_socket(cs);
    *out_events = out;
    *out_count = n;
    return 0;
}

int ducknng_runtime_socket_monitor_wait(ducknng_runtime *rt, uint64_t socket_id,
    uint64_t after_seq, uint64_t timeout_ms, uint64_t *out_seq, char **errmsg) {
    ducknng_client_socket *cs;
    uint64_t deadline;
    if (out_seq) *out_seq = 0;
    if (!rt) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: missing runtime");
        return -1;
    }
    cs = ducknng_runtime_acquire_client_socket(rt, socket_id);
    if (!cs) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: socket not found");
        return -1;
    }
    ducknng_mutex_lock(&cs->mu);
    if (!cs->monitor_enabled) {
        ducknng_mutex_unlock(&cs->mu);
        ducknng_runtime_release_client_socket(cs);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: socket is not monitored; call ducknng_monitor_socket() first");
        return -1;
    }
    {
        uint64_t now = ducknng_now_ms();
        deadline = timeout_ms > UINT64_MAX - now ? UINT64_MAX : now + timeout_ms;
    }
    while (cs->mon_next_seq <= after_seq && !cs->closing && cs->cv_initialized) {
        uint64_t now = ducknng_now_ms();
        if (now >= deadline) break;
        if (ducknng_cond_timedwait_ms(&cs->cv, &cs->mu, deadline - now) < 0) break;
    }
    if (out_seq) *out_seq = cs->mon_next_seq;
    ducknng_mutex_unlock(&cs->mu);
    ducknng_runtime_release_client_socket(cs);
    return 0;
}

void ducknng_client_socket_destroy(ducknng_client_socket *sock) {
    if (!sock) return;
    if (sock->mu_initialized) {
        ducknng_mutex_lock(&sock->mu);
        sock->closing = 1;
        if (sock->cv_initialized) ducknng_cond_broadcast(&sock->cv);
        while (sock->refcount > 0 && sock->cv_initialized) {
            ducknng_cond_wait(&sock->cv, &sock->mu);
        }
        ducknng_mutex_unlock(&sock->mu);
    }
    if (sock->has_listener) ducknng_listener_close(sock->listener);
    if (sock->has_ctx) ducknng_ctx_close(sock->ctx);
    if (sock->open) ducknng_socket_close(sock->sock);
    if (sock->protocol) duckdb_free(sock->protocol);
    if (sock->url) duckdb_free(sock->url);
    if (sock->listen_url) duckdb_free(sock->listen_url);
    if (sock->pending_request) duckdb_free(sock->pending_request);
    if (sock->pending_reply) duckdb_free(sock->pending_reply);
    if (sock->mon_events) duckdb_free(sock->mon_events);
    if (sock->cv_initialized) ducknng_cond_destroy(&sock->cv);
    if (sock->mu_initialized) ducknng_mutex_destroy(&sock->mu);
    duckdb_free(sock);
}

void ducknng_client_aio_destroy(ducknng_client_aio *aio) {
    if (!aio) return;
    if (aio->wasm_op_id != 0) {
        ducknng_wasm_fetch_forget(aio->wasm_op_id);
        aio->wasm_op_id = 0;
    }
    if (aio->aio) {
        if (aio->state == DUCKNNG_CLIENT_AIO_PENDING) {
            ducknng_aio_cancel(aio->aio);
            ducknng_aio_wait(aio->aio);
        }
        if (ducknng_aio_get_msg(aio->aio)) {
            nng_msg_free(ducknng_aio_get_msg(aio->aio));
            ducknng_aio_set_msg(aio->aio, NULL);
        }
        ducknng_aio_free(aio->aio);
    }
    if (aio->reply_msg) nng_msg_free(aio->reply_msg);
    if (aio->http_res) nng_http_res_free(aio->http_res);
    if (aio->http_req) nng_http_req_free(aio->http_req);
    if (aio->http_client) nng_http_client_free(aio->http_client);
    if (aio->http_url) nng_url_free(aio->http_url);
    if (aio->http_headers_json) duckdb_free(aio->http_headers_json);
    if (aio->http_body) duckdb_free(aio->http_body);
    if (aio->http_body_text) duckdb_free(aio->http_body_text);
    if (aio->has_ctx) ducknng_ctx_close(aio->ctx);
    if (aio->owns_socket && aio->open) ducknng_socket_close(aio->sock);
    if (aio->socket_ref) ducknng_runtime_release_client_socket(aio->socket_ref);
    if (aio->http_stream_ref && aio->rt) {
        ducknng_runtime_release_http_client_stream(aio->rt,
            aio->http_stream_ref);
        aio->http_stream_ref = NULL;
    }
    if (aio->kind == DUCKNNG_CLIENT_AIO_KIND_NCURL_STREAM_OPEN &&
            !aio->http_stream_claimed && aio->http_stream_id != 0 && aio->rt) {
        ducknng_http_client_stream *stream =
            ducknng_runtime_remove_http_client_stream(aio->rt,
                aio->http_stream_id);
        if (stream)
            ducknng_runtime_release_http_client_stream(aio->rt, stream);
        aio->http_stream_id = 0;
    }
    if (aio->error) duckdb_free(aio->error);
    duckdb_free(aio);
}

void ducknng_runtime_destroy(ducknng_runtime *rt) {
    size_t i;
    if (!rt) return;
    if (rt->services) {
        for (i = 0; i < rt->service_count; i++) {
            ducknng_service *svc = rt->services[i];
            if (!svc) continue;
            ducknng_service_stop(svc, NULL);
            ducknng_service_destroy(svc);
        }
        duckdb_free(rt->services);
        rt->services = NULL;
        rt->service_count = 0;
        rt->service_cap = 0;
    }
    if (rt->client_aios) {
        for (i = 0; i < rt->client_aio_count; i++) {
            ducknng_client_aio_destroy(rt->client_aios[i]);
        }
        duckdb_free(rt->client_aios);
        rt->client_aios = NULL;
        rt->client_aio_count = 0;
        rt->client_aio_cap = 0;
    }
    if (rt->client_sockets) {
        for (i = 0; i < rt->client_socket_count; i++) {
            ducknng_client_socket *sock = rt->client_sockets[i];
            if (!sock) continue;
            ducknng_client_socket_destroy(sock);
        }
        duckdb_free(rt->client_sockets);
        rt->client_sockets = NULL;
        rt->client_socket_count = 0;
        rt->client_socket_cap = 0;
    }
    if (rt->http_client_streams) {
        for (i = 0; i < rt->http_client_stream_count; i++) {
            ducknng_http_client_stream_destroy(rt->http_client_streams[i]);
        }
        duckdb_free(rt->http_client_streams);
        rt->http_client_streams = NULL;
        rt->http_client_stream_count = 0;
        rt->http_client_stream_cap = 0;
    }
    if (rt->tls_configs) {
        for (i = 0; i < rt->tls_config_count; i++) {
            ducknng_tls_config *cfg = rt->tls_configs[i];
            if (!cfg) continue;
            if (cfg->source) duckdb_free(cfg->source);
            ducknng_tls_opts_reset(&cfg->opts);
            duckdb_free(cfg);
        }
        duckdb_free(rt->tls_configs);
        rt->tls_configs = NULL;
        rt->tls_config_count = 0;
        rt->tls_config_cap = 0;
    }
    if (rt->user_codecs) {
        for (i = 0; i < rt->user_codec_count; i++) {
            if (rt->user_codecs[i].content_type) duckdb_free(rt->user_codecs[i].content_type);
            if (rt->user_codecs[i].function_name) duckdb_free(rt->user_codecs[i].function_name);
        }
        duckdb_free(rt->user_codecs);
        rt->user_codecs = NULL;
        rt->user_codec_count = 0;
        rt->user_codec_cap = 0;
    }
    ducknng_runtime_http_profiles_reset(rt);
    if (rt->obj_stores) {
        for (i = 0; i < rt->obj_store_count; i++) ducknng_obj_store_reset(&rt->obj_stores[i]);
        duckdb_free(rt->obj_stores);
        rt->obj_stores = NULL;
        rt->obj_store_count = 0;
        rt->obj_store_cap = 0;
    }
    if (rt->remote_schemas) {
        ducknng_runtime_remote_schemas_snapshot_free(rt->remote_schemas, rt->remote_schema_count);
        rt->remote_schemas = NULL;
        rt->remote_schema_count = 0;
        rt->remote_schema_cap = 0;
    }
    if (rt->workers) {
        ducknng_runtime_workers_snapshot_free(rt->workers, rt->worker_count);
        rt->workers = NULL;
        rt->worker_count = 0;
        rt->worker_cap = 0;
    }
    if (rt->context_bindings) {
        for (i = 0; i < rt->context_binding_count; i++)
            ducknng_connection_context_reset(&rt->context_bindings[i]);
        duckdb_free(rt->context_bindings);
        rt->context_bindings = NULL;
        rt->context_binding_count = 0;
        rt->context_binding_cap = 0;
    }
    ducknng_method_registry_destroy(&rt->registry);
    ducknng_runtime_sql_methods_destroy(rt);
    ducknng_log_ring_destroy(&rt->log_ring);
    if (rt->execution_pool) {
        for (i = 0; i < rt->execution_pool_count; i++) {
            if (rt->execution_pool[i]) duckdb_disconnect(&rt->execution_pool[i]);
        }
        duckdb_free(rt->execution_pool);
        rt->execution_pool = NULL;
    }
    if (rt->execution_pool_busy) {
        duckdb_free(rt->execution_pool_busy);
        rt->execution_pool_busy = NULL;
    }
    if (rt->aio_cv_initialized) ducknng_cond_destroy(&rt->aio_cv);
    if (rt->execution_pool_cv_initialized) ducknng_cond_destroy(&rt->execution_pool_cv);
    if (rt->init_con) duckdb_disconnect(&rt->init_con);
    if (rt->codec_con) duckdb_disconnect(&rt->codec_con);
    if (rt->execution_pool_mu_initialized) ducknng_mutex_destroy(&rt->execution_pool_mu);
    if (rt->codec_con_mu_initialized) ducknng_mutex_destroy(&rt->codec_con_mu);
    if (rt->init_con_mu_initialized) ducknng_mutex_destroy(&rt->init_con_mu);
    ducknng_mutex_destroy(&rt->mu);
    duckdb_free(rt);
}

duckdb_connection ducknng_runtime_execution_connection(ducknng_runtime *rt) {
    return rt ? rt->init_con : NULL;
}

const char *ducknng_runtime_execution_model(ducknng_runtime *rt) {
    (void)rt;
    return DUCKNNG_EXECUTION_MODEL_SHARED_SERIALIZED_CONNECTION;
}

uint64_t ducknng_runtime_execution_pool_max(ducknng_runtime *rt) {
    uint64_t value;
    if (!rt || !rt->execution_pool_mu_initialized) return 0;
    ducknng_mutex_lock(&rt->execution_pool_mu);
    value = (uint64_t)rt->execution_pool_max;
    ducknng_mutex_unlock(&rt->execution_pool_mu);
    return value;
}

int ducknng_runtime_set_execution_pool_max(ducknng_runtime *rt, uint64_t requested,
    uint64_t *out_effective, char **errmsg) {
    size_t effective;
    if (out_effective) *out_effective = 0;
    if (!rt || !rt->execution_pool_mu_initialized) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: runtime execution pool is not available");
        return -1;
    }
    ducknng_mutex_lock(&rt->execution_pool_mu);
    if (requested < 1) effective = 1;
    else if (requested > (uint64_t)rt->execution_pool_capacity) effective = rt->execution_pool_capacity;
    else effective = (size_t)requested;
    rt->execution_pool_max = effective;
    if (rt->execution_pool_cv_initialized) ducknng_cond_broadcast(&rt->execution_pool_cv);
    ducknng_mutex_unlock(&rt->execution_pool_mu);
    if (out_effective) *out_effective = (uint64_t)effective;
    return 0;
}

void ducknng_runtime_execution_lane_lock(ducknng_runtime *rt) {
    if (!rt || !rt->init_con_mu_initialized) return;
    ducknng_mutex_lock(&rt->init_con_mu);
}

void ducknng_runtime_execution_lane_unlock(ducknng_runtime *rt) {
    if (!rt || !rt->init_con_mu_initialized) return;
    ducknng_runtime_current_request_service_set(rt, NULL);
    ducknng_mutex_unlock(&rt->init_con_mu);
}

void ducknng_runtime_init_con_lock(ducknng_runtime *rt) {
    ducknng_runtime_execution_lane_lock(rt);
}

void ducknng_runtime_init_con_unlock(ducknng_runtime *rt) {
    ducknng_runtime_execution_lane_unlock(rt);
}

duckdb_connection ducknng_runtime_codec_connection(ducknng_runtime *rt) {
    return rt ? rt->codec_con : NULL;
}

void ducknng_runtime_codec_connection_lock(ducknng_runtime *rt) {
    if (!rt || !rt->codec_con_mu_initialized) return;
    ducknng_mutex_lock(&rt->codec_con_mu);
}

void ducknng_runtime_codec_connection_unlock(ducknng_runtime *rt) {
    if (!rt || !rt->codec_con_mu_initialized) return;
    ducknng_mutex_unlock(&rt->codec_con_mu);
}

int ducknng_runtime_codec_enter(ducknng_runtime *rt, uint64_t parent_connection_id,
    const char *recursion_error, ducknng_codec_scope *scope, char **errmsg) {
    duckdb_client_context codec_ctx = NULL;
    ducknng_connection_context_view view;
    ducknng_execution_subject subject;
    memset(scope, 0, sizeof(*scope));
    if (!rt || !rt->codec_con) {
        if (errmsg && !*errmsg) *errmsg = ducknng_strdup(
            "ducknng: no local codec connection is available");
        return -1;
    }
    duckdb_connection_get_client_context(rt->codec_con, &codec_ctx);
    if (!codec_ctx) {
        if (errmsg && !*errmsg) *errmsg = ducknng_strdup(
            "ducknng: missing DuckDB client context for codec connection");
        return -1;
    }
    scope->codec_connection_id = (uint64_t)duckdb_client_context_get_connection_id(codec_ctx);
    duckdb_destroy_client_context(&codec_ctx);
    if (parent_connection_id == scope->codec_connection_id) {
        if (errmsg && !*errmsg) *errmsg = ducknng_strdup(recursion_error ? recursion_error :
            "ducknng: codec SQL cannot recursively use the codec connection");
        return -1;
    }
    ducknng_runtime_codec_connection_lock(rt);
    if (!ducknng_runtime_connection_context_view_get(rt, parent_connection_id, &view))
        return 0;
    subject.peer_identity = view.peer_identity;
    subject.principal = view.principal;
    subject.subject = view.subject;
    subject.claims_json = view.claims_json;
    subject.pipe_id = view.pipe_id;
    if (ducknng_runtime_connection_context_install(rt, scope->codec_connection_id,
            view.scope, view.has_subject ? &subject : NULL, view.auth_ctx,
            view.http_ctx, errmsg) != 0) {
        ducknng_runtime_codec_connection_unlock(rt);
        if (errmsg && !*errmsg) *errmsg = ducknng_strdup(
            "ducknng: failed to install codec execution context");
        return -1;
    }
    scope->context_installed = 1;
    return 0;
}

void ducknng_runtime_codec_leave(ducknng_runtime *rt, ducknng_codec_scope *scope) {
    if (scope->context_installed)
        ducknng_runtime_connection_context_remove(rt, scope->codec_connection_id);
    scope->context_installed = 0;
    ducknng_runtime_codec_connection_unlock(rt);
}

void ducknng_runtime_current_request_service_set(ducknng_runtime *rt, ducknng_service *svc) {
    if (!rt) return;
    atomic_store_explicit(&rt->current_request_service_ptr, (uintptr_t)svc, memory_order_release);
    if (svc) {
        g_thread_request_runtime = rt;
        g_thread_request_service = svc;
    } else if (g_thread_request_runtime == rt) {
        g_thread_request_runtime = NULL;
        g_thread_request_service = NULL;
    }
}

ducknng_service *ducknng_runtime_current_request_service_get(ducknng_runtime *rt) {
    if (!rt) return NULL;
    return (ducknng_service *)atomic_load_explicit(&rt->current_request_service_ptr, memory_order_acquire);
}

ducknng_service *ducknng_runtime_current_thread_request_service_get(ducknng_runtime *rt) {
    if (!rt || g_thread_request_runtime != rt) return NULL;
    return g_thread_request_service;
}

void ducknng_runtime_current_http_request_context_set(ducknng_runtime *rt,
    const ducknng_http_request_context *request_ctx) {
    if (!rt) return;
    if (request_ctx) {
        g_thread_http_request_runtime = rt;
        g_thread_http_request_context = request_ctx;
    } else if (g_thread_http_request_runtime == rt) {
        g_thread_http_request_runtime = NULL;
        g_thread_http_request_context = NULL;
    }
}

const ducknng_http_request_context *ducknng_runtime_current_thread_http_request_context_get(
    ducknng_runtime *rt) {
    if (!rt || g_thread_http_request_runtime != rt) return NULL;
    return g_thread_http_request_context;
}

void ducknng_runtime_current_authorizer_context_set(ducknng_runtime *rt,
    const ducknng_authorizer_context *auth_ctx) {
    if (!rt) return;
    if (auth_ctx) {
        g_thread_authorizer_runtime = rt;
        g_thread_authorizer_context = auth_ctx;
    } else if (g_thread_authorizer_runtime == rt) {
        g_thread_authorizer_runtime = NULL;
        g_thread_authorizer_context = NULL;
    }
}

const ducknng_authorizer_context *ducknng_runtime_current_thread_authorizer_context_get(ducknng_runtime *rt) {
    if (!rt || g_thread_authorizer_runtime != rt) return NULL;
    return g_thread_authorizer_context;
}

void ducknng_runtime_current_execution_subject_set(ducknng_runtime *rt,
    const ducknng_execution_subject *subject_ctx) {
    if (!rt) return;
    if (subject_ctx) {
        g_thread_execution_subject_runtime = rt;
        g_thread_execution_subject = subject_ctx;
    } else if (g_thread_execution_subject_runtime == rt) {
        g_thread_execution_subject_runtime = NULL;
        g_thread_execution_subject = NULL;
    }
}

const ducknng_execution_subject *ducknng_runtime_current_thread_execution_subject_get(
    ducknng_runtime *rt) {
    if (!rt || g_thread_execution_subject_runtime != rt) return NULL;
    return g_thread_execution_subject;
}

static void ducknng_connection_context_reset(ducknng_connection_context *rec) {
    if (!rec) return;
    if (rec->peer_identity) duckdb_free(rec->peer_identity);
    if (rec->principal) duckdb_free(rec->principal);
    if (rec->subject) duckdb_free(rec->subject);
    if (rec->claims_json) duckdb_free(rec->claims_json);
    memset(rec, 0, sizeof(*rec));
}

/* Copies a non-empty string; empty and NULL both become NULL. Returns -1 only
 * when a non-empty source could not be copied. */
static int ducknng_context_strdup(const char *src, char **out) {
    *out = NULL;
    if (!src || !src[0]) return 0;
    *out = ducknng_strdup(src);
    return *out ? 0 : -1;
}

/* Caller holds rt->mu; the returned pointer is invalid once it is released. */
static ducknng_connection_context *ducknng_connection_context_find_locked(
    ducknng_runtime *rt, uint64_t connection_id) {
    size_t i;
    for (i = 0; i < rt->context_binding_count; i++) {
        if (rt->context_bindings[i].connection_id == connection_id)
            return &rt->context_bindings[i];
    }
    return NULL;
}

int ducknng_runtime_connection_context_install(ducknng_runtime *rt,
    uint64_t connection_id, ducknng_connection_scope scope,
    const ducknng_execution_subject *subject,
    const ducknng_authorizer_context *auth_ctx,
    const ducknng_http_request_context *http_ctx, char **errmsg) {
    ducknng_connection_context rec;
    const char *err = NULL;

    if (errmsg) *errmsg = NULL;
    if (!rt) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: missing runtime for connection context");
        return -1;
    }
    switch (scope) {
    case DUCKNNG_CONNECTION_SCOPE_REQUEST:
    case DUCKNNG_CONNECTION_SCOPE_SESSION:
        if (auth_ctx || http_ctx) err = "ducknng: callback context on a plain connection scope";
        break;
    case DUCKNNG_CONNECTION_SCOPE_AUTHORIZER:
        if (!auth_ctx || http_ctx) err = "ducknng: authorizer scope requires only an authorizer context";
        break;
    case DUCKNNG_CONNECTION_SCOPE_HTTP_ROUTE:
        if (!http_ctx || auth_ctx) err = "ducknng: HTTP route scope requires only an HTTP request context";
        break;
    default:
        err = "ducknng: invalid connection scope";
        break;
    }
    if (err) {
        if (errmsg) *errmsg = ducknng_strdup(err);
        return -1;
    }

    memset(&rec, 0, sizeof(rec));
    rec.connection_id = connection_id;
    rec.scope = scope;
    rec.has_subject = subject != NULL;
    rec.pipe_id = subject ? subject->pipe_id : 0;
    rec.auth_ctx = auth_ctx;
    rec.http_ctx = http_ctx;
    if (subject && (ducknng_context_strdup(subject->peer_identity, &rec.peer_identity) != 0 ||
            ducknng_context_strdup(subject->principal, &rec.principal) != 0 ||
            ducknng_context_strdup(subject->subject, &rec.subject) != 0 ||
            ducknng_context_strdup(subject->claims_json, &rec.claims_json) != 0)) {
        ducknng_connection_context_reset(&rec);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory copying connection context");
        return -1;
    }

    ducknng_mutex_lock(&rt->mu);
    if (ducknng_connection_context_find_locked(rt, connection_id)) {
        err = "ducknng: connection already carries a ducknng execution context";
    } else if (rt->context_binding_count >= rt->context_binding_cap) {
        size_t cap = rt->context_binding_cap ? rt->context_binding_cap * 2 : 4;
        ducknng_connection_context *next = NULL;
        if (cap <= SIZE_MAX / sizeof(*next))
            next = (ducknng_connection_context *)duckdb_malloc(sizeof(*next) * cap);
        if (!next) {
            err = "ducknng: out of memory installing connection context";
        } else {
            memset(next, 0, sizeof(*next) * cap);
            if (rt->context_binding_count > 0)
                memcpy(next, rt->context_bindings, sizeof(*next) * rt->context_binding_count);
            if (rt->context_bindings) duckdb_free(rt->context_bindings);
            rt->context_bindings = next;
            rt->context_binding_cap = cap;
        }
    }
    if (!err) rt->context_bindings[rt->context_binding_count++] = rec;
    ducknng_mutex_unlock(&rt->mu);
    if (err) {
        ducknng_connection_context_reset(&rec);
        if (errmsg) *errmsg = ducknng_strdup(err);
        return -1;
    }
    return 0;
}

void ducknng_runtime_connection_context_remove(ducknng_runtime *rt,
    uint64_t connection_id) {
    ducknng_connection_context rec;
    ducknng_connection_context *at;
    size_t i;
    if (!rt) return;
    memset(&rec, 0, sizeof(rec));
    ducknng_mutex_lock(&rt->mu);
    at = ducknng_connection_context_find_locked(rt, connection_id);
    if (at) {
        rec = *at;
        for (i = (size_t)(at - rt->context_bindings); i + 1 < rt->context_binding_count; i++)
            rt->context_bindings[i] = rt->context_bindings[i + 1];
        rt->context_binding_count--;
        memset(&rt->context_bindings[rt->context_binding_count], 0,
            sizeof(rt->context_bindings[0]));
    }
    ducknng_mutex_unlock(&rt->mu);
    ducknng_connection_context_reset(&rec);
}

ducknng_connection_scope ducknng_runtime_connection_scope_get(ducknng_runtime *rt,
    uint64_t connection_id) {
    ducknng_connection_scope scope = DUCKNNG_CONNECTION_SCOPE_NONE;
    const ducknng_connection_context *at;
    if (!rt) return scope;
    ducknng_mutex_lock(&rt->mu);
    at = ducknng_connection_context_find_locked(rt, connection_id);
    if (at) scope = at->scope;
    ducknng_mutex_unlock(&rt->mu);
    return scope;
}

int ducknng_runtime_connection_context_view_get(ducknng_runtime *rt,
    uint64_t connection_id, ducknng_connection_context_view *out) {
    const ducknng_connection_context *rec;
    if (!out) return 0;
    memset(out, 0, sizeof(*out));
    if (!rt) return 0;
    ducknng_mutex_lock(&rt->mu);
    rec = ducknng_connection_context_find_locked(rt, connection_id);
    if (rec) {
        out->scope = rec->scope;
        out->has_subject = rec->has_subject;
        out->peer_identity = rec->peer_identity;
        out->principal = rec->principal;
        out->subject = rec->subject;
        out->claims_json = rec->claims_json;
        out->pipe_id = rec->pipe_id;
        out->auth_ctx = rec->auth_ctx;
        out->http_ctx = rec->http_ctx;
    }
    ducknng_mutex_unlock(&rt->mu);
    return rec != NULL;
}

char *ducknng_runtime_execution_subject_for_connection_dup(ducknng_runtime *rt,
    uint64_t connection_id) {
    const ducknng_connection_context *rec;
    char *out = NULL;
    if (!rt) return NULL;
    ducknng_mutex_lock(&rt->mu);
    rec = ducknng_connection_context_find_locked(rt, connection_id);
    if (rec && rec->subject) out = ducknng_strdup(rec->subject);
    ducknng_mutex_unlock(&rt->mu);
    return out;
}

ducknng_service *ducknng_runtime_find_service(ducknng_runtime *rt, const char *name) {
    size_t i;
    ducknng_service *svc = NULL;
    if (!rt || !name) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->service_count; i++) {
        if (rt->services[i] && rt->services[i]->name && strcmp(rt->services[i]->name, name) == 0) {
            svc = rt->services[i];
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return svc;
}

int ducknng_runtime_add_service(ducknng_runtime *rt, ducknng_service *svc, char **errmsg) {
    ducknng_service **new_services;
    size_t new_cap;
    size_t i;
    if (!rt || !svc) return -1;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->service_count; i++) {
        if (rt->services[i] && strcmp(rt->services[i]->name, svc->name) == 0) {
            ducknng_mutex_unlock(&rt->mu);
            if (errmsg) *errmsg = ducknng_strdup("service already exists");
            return -1;
        }
    }
    if (rt->service_count == rt->service_cap) {
        new_cap = rt->service_cap ? rt->service_cap * 2 : 4;
        new_services = (ducknng_service **)duckdb_malloc(sizeof(*new_services) * new_cap);
        if (!new_services) {
            ducknng_mutex_unlock(&rt->mu);
            if (errmsg) *errmsg = ducknng_strdup("out of memory");
            return -1;
        }
        memset(new_services, 0, sizeof(*new_services) * new_cap);
        if (rt->services && rt->service_count) memcpy(new_services, rt->services, sizeof(*new_services) * rt->service_count);
        if (rt->services) duckdb_free(rt->services);
        rt->services = new_services;
        rt->service_cap = new_cap;
    }
    svc->service_id = rt->next_service_id++;
    rt->services[rt->service_count++] = svc;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

ducknng_service *ducknng_runtime_remove_service(ducknng_runtime *rt, const char *name) {
    size_t i;
    ducknng_service *svc = NULL;
    if (!rt || !name) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->service_count; i++) {
        if (rt->services[i] && strcmp(rt->services[i]->name, name) == 0) {
            svc = rt->services[i];
            for (; i + 1 < rt->service_count; i++) rt->services[i] = rt->services[i + 1];
            rt->service_count--;
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return svc;
}

ducknng_client_socket *ducknng_runtime_find_client_socket(ducknng_runtime *rt, uint64_t socket_id) {
    size_t i;
    ducknng_client_socket *sock = NULL;
    if (!rt || socket_id == 0) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->client_socket_count; i++) {
        if (rt->client_sockets[i] && rt->client_sockets[i]->socket_id == socket_id) {
            sock = rt->client_sockets[i];
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return sock;
}

ducknng_client_socket *ducknng_runtime_acquire_client_socket(ducknng_runtime *rt, uint64_t socket_id) {
    size_t i;
    ducknng_client_socket *sock = NULL;
    if (!rt || socket_id == 0) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->client_socket_count; i++) {
        if (rt->client_sockets[i] && rt->client_sockets[i]->socket_id == socket_id) {
            sock = rt->client_sockets[i];
            break;
        }
    }
    if (sock && sock->mu_initialized) {
        ducknng_mutex_lock(&sock->mu);
        if (sock->closing) {
            ducknng_mutex_unlock(&sock->mu);
            sock = NULL;
        } else {
            sock->refcount++;
            ducknng_mutex_unlock(&sock->mu);
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return sock;
}

int ducknng_runtime_add_client_socket(ducknng_runtime *rt, ducknng_client_socket *sock, char **errmsg) {
    ducknng_client_socket **new_sockets;
    size_t new_cap;
    if (!rt || !sock) return -1;
    ducknng_mutex_lock(&rt->mu);
    if (rt->client_socket_count == rt->client_socket_cap) {
        new_cap = rt->client_socket_cap ? rt->client_socket_cap * 2 : 4;
        new_sockets = (ducknng_client_socket **)duckdb_malloc(sizeof(*new_sockets) * new_cap);
        if (!new_sockets) {
            ducknng_mutex_unlock(&rt->mu);
            if (errmsg) *errmsg = ducknng_strdup("out of memory");
            return -1;
        }
        memset(new_sockets, 0, sizeof(*new_sockets) * new_cap);
        if (rt->client_sockets && rt->client_socket_count) {
            memcpy(new_sockets, rt->client_sockets, sizeof(*new_sockets) * rt->client_socket_count);
        }
        if (rt->client_sockets) duckdb_free(rt->client_sockets);
        rt->client_sockets = new_sockets;
        rt->client_socket_cap = new_cap;
    }
    sock->socket_id = rt->next_client_socket_id++;
    rt->client_sockets[rt->client_socket_count++] = sock;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

ducknng_client_socket *ducknng_runtime_remove_client_socket(ducknng_runtime *rt, uint64_t socket_id) {
    size_t i;
    ducknng_client_socket *sock = NULL;
    if (!rt || socket_id == 0) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->client_socket_count; i++) {
        if (rt->client_sockets[i] && rt->client_sockets[i]->socket_id == socket_id) {
            sock = rt->client_sockets[i];
            for (; i + 1 < rt->client_socket_count; i++) rt->client_sockets[i] = rt->client_sockets[i + 1];
            rt->client_socket_count--;
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return sock;
}

int ducknng_runtime_add_client_aio(ducknng_runtime *rt, ducknng_client_aio *aio, char **errmsg) {
    ducknng_client_aio **new_aios;
    size_t new_cap;
    if (!rt || !aio) return -1;
    ducknng_mutex_lock(&rt->mu);
    if (rt->client_aio_count == rt->client_aio_cap) {
        new_cap = rt->client_aio_cap ? rt->client_aio_cap * 2 : 4;
        new_aios = (ducknng_client_aio **)duckdb_malloc(sizeof(*new_aios) * new_cap);
        if (!new_aios) {
            ducknng_mutex_unlock(&rt->mu);
            if (errmsg) *errmsg = ducknng_strdup("out of memory");
            return -1;
        }
        memset(new_aios, 0, sizeof(*new_aios) * new_cap);
        if (rt->client_aios && rt->client_aio_count) {
            memcpy(new_aios, rt->client_aios, sizeof(*new_aios) * rt->client_aio_count);
        }
        if (rt->client_aios) duckdb_free(rt->client_aios);
        rt->client_aios = new_aios;
        rt->client_aio_cap = new_cap;
    }
    aio->aio_id = rt->next_client_aio_id++;
    rt->client_aios[rt->client_aio_count++] = aio;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

ducknng_client_aio *ducknng_runtime_remove_client_aio(ducknng_runtime *rt, uint64_t aio_id) {
    size_t i;
    ducknng_client_aio *aio = NULL;
    if (!rt || aio_id == 0) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->client_aio_count; i++) {
        if (rt->client_aios[i] && rt->client_aios[i]->aio_id == aio_id) {
            aio = rt->client_aios[i];
            for (; i + 1 < rt->client_aio_count; i++) rt->client_aios[i] = rt->client_aios[i + 1];
            rt->client_aio_count--;
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return aio;
}

int ducknng_runtime_add_http_client_stream(ducknng_runtime *rt,
    ducknng_http_client_stream *stream, char **errmsg) {
    ducknng_http_client_stream **new_streams;
    size_t new_cap;
    if (!rt || !stream) return -1;
    ducknng_mutex_lock(&rt->mu);
    if (rt->http_client_stream_count == rt->http_client_stream_cap) {
        new_cap = rt->http_client_stream_cap ?
            rt->http_client_stream_cap * 2 : 4;
        new_streams = (ducknng_http_client_stream **)duckdb_malloc(
            sizeof(*new_streams) * new_cap);
        if (!new_streams) {
            ducknng_mutex_unlock(&rt->mu);
            if (errmsg) *errmsg = ducknng_strdup("out of memory");
            return -1;
        }
        memset(new_streams, 0, sizeof(*new_streams) * new_cap);
        if (rt->http_client_streams && rt->http_client_stream_count) {
            memcpy(new_streams, rt->http_client_streams,
                sizeof(*new_streams) * rt->http_client_stream_count);
        }
        if (rt->http_client_streams) duckdb_free(rt->http_client_streams);
        rt->http_client_streams = new_streams;
        rt->http_client_stream_cap = new_cap;
    }
    stream->stream_id = rt->next_http_client_stream_id++;
    stream->refcount = 1; /* runtime registry ownership */
    rt->http_client_streams[rt->http_client_stream_count++] = stream;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

ducknng_http_client_stream *ducknng_runtime_find_http_client_stream_locked(
    ducknng_runtime *rt, uint64_t stream_id) {
    size_t i;
    if (!rt || stream_id == 0) return NULL;
    for (i = 0; i < rt->http_client_stream_count; i++) {
        if (rt->http_client_streams[i] &&
                rt->http_client_streams[i]->stream_id == stream_id) {
            return rt->http_client_streams[i];
        }
    }
    return NULL;
}

ducknng_http_client_stream *ducknng_runtime_remove_http_client_stream(
    ducknng_runtime *rt, uint64_t stream_id) {
    ducknng_http_client_stream *stream = NULL;
    size_t i;
    if (!rt || stream_id == 0) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->http_client_stream_count; i++) {
        if (rt->http_client_streams[i] &&
                rt->http_client_streams[i]->stream_id == stream_id) {
            stream = rt->http_client_streams[i];
            for (; i + 1 < rt->http_client_stream_count; i++) {
                rt->http_client_streams[i] = rt->http_client_streams[i + 1];
            }
            rt->http_client_stream_count--;
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return stream;
}

void ducknng_runtime_release_http_client_stream(ducknng_runtime *rt,
    ducknng_http_client_stream *stream) {
    int destroy = 0;
    if (!rt || !stream) return;
    ducknng_mutex_lock(&rt->mu);
    if (stream->refcount > 0) stream->refcount--;
    if (stream->refcount == 0) destroy = 1;
    ducknng_mutex_unlock(&rt->mu);
    if (destroy) ducknng_http_client_stream_destroy(stream);
}

ducknng_tls_config *ducknng_runtime_find_tls_config(ducknng_runtime *rt, uint64_t tls_config_id) {
    size_t i;
    ducknng_tls_config *cfg = NULL;
    if (!rt || tls_config_id == 0) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->tls_config_count; i++) {
        if (rt->tls_configs[i] && rt->tls_configs[i]->tls_config_id == tls_config_id) {
            cfg = rt->tls_configs[i];
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return cfg;
}

int ducknng_runtime_add_tls_config(ducknng_runtime *rt, ducknng_tls_config *cfg, char **errmsg) {
    ducknng_tls_config **new_configs;
    size_t new_cap;
    if (!rt || !cfg) return -1;
    ducknng_mutex_lock(&rt->mu);
    if (rt->tls_config_count == rt->tls_config_cap) {
        new_cap = rt->tls_config_cap ? rt->tls_config_cap * 2 : 4;
        new_configs = (ducknng_tls_config **)duckdb_malloc(sizeof(*new_configs) * new_cap);
        if (!new_configs) {
            ducknng_mutex_unlock(&rt->mu);
            if (errmsg) *errmsg = ducknng_strdup("out of memory");
            return -1;
        }
        memset(new_configs, 0, sizeof(*new_configs) * new_cap);
        if (rt->tls_configs && rt->tls_config_count) {
            memcpy(new_configs, rt->tls_configs, sizeof(*new_configs) * rt->tls_config_count);
        }
        if (rt->tls_configs) duckdb_free(rt->tls_configs);
        rt->tls_configs = new_configs;
        rt->tls_config_cap = new_cap;
    }
    cfg->tls_config_id = rt->next_tls_config_id++;
    rt->tls_configs[rt->tls_config_count++] = cfg;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

ducknng_tls_config *ducknng_runtime_remove_tls_config(ducknng_runtime *rt, uint64_t tls_config_id) {
    size_t i;
    ducknng_tls_config *cfg = NULL;
    if (!rt || tls_config_id == 0) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->tls_config_count; i++) {
        if (rt->tls_configs[i] && rt->tls_configs[i]->tls_config_id == tls_config_id) {
            cfg = rt->tls_configs[i];
            for (; i + 1 < rt->tls_config_count; i++) rt->tls_configs[i] = rt->tls_configs[i + 1];
            rt->tls_config_count--;
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return cfg;
}

static char *ducknng_codec_normalize(const char *content_type) {
    /* Lower-case ASCII and trim trailing whitespace; codec keys are case-insensitive
     * and we don't strip parameters here so e.g. "text/plain" and "Text/Plain" share
     * one slot but "text/plain;charset=utf-8" remains a distinct key. */
    size_t len;
    size_t i;
    char *out;
    while (content_type && (*content_type == ' ' || *content_type == '\t')) content_type++;
    if (!content_type || !*content_type) return NULL;
    len = strlen(content_type);
    while (len > 0 && (content_type[len - 1] == ' ' || content_type[len - 1] == '\t')) len--;
    if (len == 0) return NULL;
    out = (char *)duckdb_malloc(len + 1);
    if (!out) return NULL;
    for (i = 0; i < len; i++) {
        unsigned char c = (unsigned char)content_type[i];
        out[i] = (c >= 'A' && c <= 'Z') ? (char)(c + 32) : (char)c;
    }
    out[len] = '\0';
    return out;
}

int ducknng_runtime_register_user_codec(ducknng_runtime *rt, const char *content_type,
    const char *function_name, char **errmsg) {
    char *key;
    char *fn_copy;
    size_t i;
    int ok = 0;
    if (!rt) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: runtime not initialized");
        return 0;
    }
    if (!function_name || !*function_name) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: codec function name must be a non-empty identifier");
        return 0;
    }
    key = ducknng_codec_normalize(content_type);
    if (!key) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: codec content_type must be a non-empty media type");
        return 0;
    }
    fn_copy = ducknng_strdup(function_name);
    if (!fn_copy) {
        duckdb_free(key);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory registering codec");
        return 0;
    }
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->user_codec_count; i++) {
        if (rt->user_codecs[i].content_type && strcmp(rt->user_codecs[i].content_type, key) == 0) {
            duckdb_free(rt->user_codecs[i].function_name);
            rt->user_codecs[i].function_name = fn_copy;
            duckdb_free(key);
            ok = 1;
            goto done;
        }
    }
    if (rt->user_codec_count == rt->user_codec_cap) {
        size_t new_cap = rt->user_codec_cap ? rt->user_codec_cap * 2 : 4;
        ducknng_user_codec *grown = (ducknng_user_codec *)duckdb_malloc(sizeof(*grown) * new_cap);
        if (!grown) {
            duckdb_free(key);
            duckdb_free(fn_copy);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory growing codec registry");
            goto done;
        }
        memset(grown, 0, sizeof(*grown) * new_cap);
        if (rt->user_codecs && rt->user_codec_count) {
            memcpy(grown, rt->user_codecs, sizeof(*grown) * rt->user_codec_count);
        }
        if (rt->user_codecs) duckdb_free(rt->user_codecs);
        rt->user_codecs = grown;
        rt->user_codec_cap = new_cap;
    }
    rt->user_codecs[rt->user_codec_count].content_type = key;
    rt->user_codecs[rt->user_codec_count].function_name = fn_copy;
    rt->user_codec_count++;
    ok = 1;
done:
    ducknng_mutex_unlock(&rt->mu);
    return ok;
}

int ducknng_runtime_unregister_user_codec(ducknng_runtime *rt, const char *content_type) {
    char *key;
    size_t i;
    int removed = 0;
    if (!rt) return 0;
    key = ducknng_codec_normalize(content_type);
    if (!key) return 0;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->user_codec_count; i++) {
        if (rt->user_codecs[i].content_type && strcmp(rt->user_codecs[i].content_type, key) == 0) {
            duckdb_free(rt->user_codecs[i].content_type);
            duckdb_free(rt->user_codecs[i].function_name);
            for (; i + 1 < rt->user_codec_count; i++) rt->user_codecs[i] = rt->user_codecs[i + 1];
            memset(&rt->user_codecs[rt->user_codec_count - 1], 0, sizeof(rt->user_codecs[0]));
            rt->user_codec_count--;
            removed = 1;
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    duckdb_free(key);
    return removed;
}

char *ducknng_runtime_find_user_codec(ducknng_runtime *rt, const char *content_type) {
    char *key;
    char *result = NULL;
    size_t i;
    if (!rt) return NULL;
    key = ducknng_codec_normalize(content_type);
    if (!key) return NULL;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->user_codec_count; i++) {
        if (rt->user_codecs[i].content_type && strcmp(rt->user_codecs[i].content_type, key) == 0) {
            result = ducknng_strdup(rt->user_codecs[i].function_name);
            break;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    duckdb_free(key);
    return result;
}

/* ---------------------------------------------------------------------------
 * DuckDB log entry ring buffer
 * --------------------------------------------------------------------------- */

void ducknng_log_ring_init(ducknng_log_ring *ring) {
    if (!ring) return;
    memset(ring, 0, sizeof(*ring));
    if (ducknng_mutex_init(&ring->mu) == 0) ring->mu_initialized = 1;
}

void ducknng_log_ring_destroy(ducknng_log_ring *ring) {
    size_t i;
    if (!ring) return;
    for (i = 0; i < DUCKNNG_LOG_RING_CAP; i++) {
        if (ring->entries[i].level) { duckdb_free(ring->entries[i].level); ring->entries[i].level = NULL; }
        if (ring->entries[i].log_type) { duckdb_free(ring->entries[i].log_type); ring->entries[i].log_type = NULL; }
        if (ring->entries[i].message) { duckdb_free(ring->entries[i].message); ring->entries[i].message = NULL; }
    }
    if (ring->mu_initialized) ducknng_mutex_destroy(&ring->mu);
}

void ducknng_log_ring_append(ducknng_log_ring *ring, const duckdb_timestamp *ts,
    const char *level, const char *log_type, const char *message) {
    size_t slot;
    ducknng_log_entry *e;
    if (!ring || !ring->mu_initialized) return;
    ducknng_mutex_lock(&ring->mu);
    if (ring->count < DUCKNNG_LOG_RING_CAP) {
        slot = (ring->head + ring->count) % DUCKNNG_LOG_RING_CAP;
        ring->count++;
    } else {
        /* overwrite oldest */
        slot = ring->head;
        ring->head = (ring->head + 1) % DUCKNNG_LOG_RING_CAP;
        e = &ring->entries[slot];
        if (e->level) { duckdb_free(e->level); e->level = NULL; }
        if (e->log_type) { duckdb_free(e->log_type); e->log_type = NULL; }
        if (e->message) { duckdb_free(e->message); e->message = NULL; }
    }
    e = &ring->entries[slot];
    if (ts) e->ts = *ts; else memset(&e->ts, 0, sizeof(e->ts));
    e->level = level ? ducknng_strdup(level) : NULL;
    e->log_type = log_type ? ducknng_strdup(log_type) : NULL;
    e->message = message ? ducknng_strdup(message) : NULL;
    ducknng_mutex_unlock(&ring->mu);
}

size_t ducknng_log_ring_snapshot(ducknng_log_ring *ring,
    duckdb_timestamp *out_ts, char **out_level, char **out_log_type, char **out_message) {
    size_t i, n;
    if (!ring || !ring->mu_initialized || !out_ts || !out_level || !out_log_type || !out_message) return 0;
    ducknng_mutex_lock(&ring->mu);
    n = ring->count;
    for (i = 0; i < n; i++) {
        size_t idx = (ring->head + i) % DUCKNNG_LOG_RING_CAP;
        ducknng_log_entry *e = &ring->entries[idx];
        out_ts[i] = e->ts;
        out_level[i] = e->level ? ducknng_strdup(e->level) : NULL;
        out_log_type[i] = e->log_type ? ducknng_strdup(e->log_type) : NULL;
        out_message[i] = e->message ? ducknng_strdup(e->message) : NULL;
    }
    ducknng_mutex_unlock(&ring->mu);
    return n;
}

/* DuckDB log storage write callback — wires the DuckDB logger into the ring.
 * Signature matches duckdb_logger_write_log_entry_t.
 * extra_data is a ducknng_runtime *. */
void ducknng_log_write_entry(void *extra_data, duckdb_timestamp *timestamp,
    const char *level, const char *log_type, const char *log_message) {
    ducknng_runtime *rt = (ducknng_runtime *)extra_data;
    if (!rt) return;
    ducknng_log_ring_append(&rt->log_ring, timestamp, level, log_type, log_message);
}

/* ---- Object store, remote schema, and worker fleet registries ---- */

static void ducknng_zeroize_free_str(char **p) {
    if (!p || !*p) return;
    mbedtls_platform_zeroize(*p, strlen(*p));
    duckdb_free(*p);
    *p = NULL;
}

static int ducknng_valid_s3_token(const char *s, int allow_dot) {
    const char *p;
    if (!s || !s[0]) return 0;
    for (p = s; *p; p++) {
        unsigned char c = (unsigned char)*p;
        if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
            (c >= '0' && c <= '9') || c == '-' || c == '_') continue;
        if (allow_dot && c == '.') continue;
        return 0;
    }
    return 1;
}

static int ducknng_url_has_userinfo(const char *url) {
    const char *scheme_end;
    const char *authority_end;
    const char *at;
    if (!url) return 0;
    scheme_end = strstr(url, "://");
    if (!scheme_end) return 0;
    scheme_end += 3;
    authority_end = strchr(scheme_end, '/');
    at = strchr(scheme_end, '@');
    return (at != NULL && (!authority_end || at < authority_end));
}

void ducknng_obj_store_reset(ducknng_obj_store *st) {
    if (!st) return;
    if (st->name) duckdb_free(st->name);
    if (st->root_uri) duckdb_free(st->root_uri);
    if (st->bucket) duckdb_free(st->bucket);
    if (st->prefix) duckdb_free(st->prefix);
    if (st->endpoint) duckdb_free(st->endpoint);
    if (st->region) duckdb_free(st->region);
    ducknng_zeroize_free_str(&st->access_key);
    ducknng_zeroize_free_str(&st->secret_key);
    ducknng_zeroize_free_str(&st->session_token);
    memset(st, 0, sizeof(*st));
}

static int ducknng_obj_store_copy_fields(const ducknng_obj_store *src, ducknng_obj_store *dst, int redact) {
    memset(dst, 0, sizeof(*dst));
    dst->is_s3 = src->is_s3;
    dst->path_style = src->path_style;
    dst->tls_config_id = src->tls_config_id;
    dst->timeout_ms = src->timeout_ms;
    if (src->name && !(dst->name = ducknng_strdup(src->name))) goto oom;
    if (src->root_uri && !(dst->root_uri = ducknng_strdup(src->root_uri))) goto oom;
    if (src->bucket && !(dst->bucket = ducknng_strdup(src->bucket))) goto oom;
    if (src->prefix && !(dst->prefix = ducknng_strdup(src->prefix))) goto oom;
    if (src->endpoint && !(dst->endpoint = ducknng_strdup(src->endpoint))) goto oom;
    if (src->region && !(dst->region = ducknng_strdup(src->region))) goto oom;
    if (!redact) {
        if (src->access_key && !(dst->access_key = ducknng_strdup(src->access_key))) goto oom;
        if (src->secret_key && !(dst->secret_key = ducknng_strdup(src->secret_key))) goto oom;
        if (src->session_token && !(dst->session_token = ducknng_strdup(src->session_token))) goto oom;
    }
    return 0;
oom:
    ducknng_obj_store_reset(dst);
    return -1;
}

static void json_skip_ws(const char **pp) {
    const char *p = *pp;
    while (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r') p++;
    *pp = p;
}

static char *json_parse_str_dup(const char **pp) {
    const char *p = *pp;
    size_t cap = 64, len = 0;
    char *out;
    if (*p != '"') return NULL;
    p++;
    out = (char *)duckdb_malloc(cap);
    if (!out) return NULL;
    while (*p && *p != '"') {
        char c = *p++;
        if (c == '\\') {
            if (!*p) { duckdb_free(out); return NULL; }
            c = *p++;
            if (c == 'n') c = '\n';
            else if (c == 'r') c = '\r';
            else if (c == 't') c = '\t';
        }
        if (len + 2 > cap) {
            size_t next = cap * 2;
            char *g = (char *)duckdb_malloc(next);
            if (!g) { duckdb_free(out); return NULL; }
            memcpy(g, out, len);
            duckdb_free(out);
            out = g;
            cap = next;
        }
        out[len++] = c;
    }
    if (*p != '"') { duckdb_free(out); return NULL; }
    p++;
    out[len] = '\0';
    *pp = p;
    return out;
}

static int json_skip_val(const char **pp, int depth) {
    const char *p;
    if (depth > 16) return -1;
    json_skip_ws(pp);
    p = *pp;
    if (*p == '"') {
        char *tmp = json_parse_str_dup(pp);
        if (!tmp) return -1;
        duckdb_free(tmp);
        return 0;
    }
    if (*p == '{' || *p == '[') {
        char close_c = (*p == '{') ? '}' : ']';
        p++;
        *pp = p;
        json_skip_ws(pp);
        if (**pp == close_c) { (*pp)++; return 0; }
        for (;;) {
            if (close_c == '}') {
                char *k = json_parse_str_dup(pp);
                if (!k) return -1;
                duckdb_free(k);
                json_skip_ws(pp);
                if (**pp != ':') return -1;
                (*pp)++;
            }
            if (json_skip_val(pp, depth + 1) != 0) return -1;
            json_skip_ws(pp);
            if (**pp == ',') { (*pp)++; json_skip_ws(pp); continue; }
            if (**pp == close_c) { (*pp)++; return 0; }
            return -1;
        }
    }
    while (*p && *p != ',' && *p != '}' && *p != ']' && *p != ' ' && *p != '\t' && *p != '\n' && *p != '\r') p++;
    if (p == *pp) return -1;
    *pp = p;
    return 0;
}

static const char *json_find_field(const char *json, const char *wanted) {
    const char *p = json;
    if (!json || !wanted) return NULL;
    json_skip_ws(&p);
    if (*p != '{') return NULL;
    p++;
    json_skip_ws(&p);
    if (*p == '}') return NULL;
    for (;;) {
        char *k = json_parse_str_dup(&p);
        int match;
        if (!k) return NULL;
        match = ducknng_ascii_ieq(k, wanted);
        duckdb_free(k);
        json_skip_ws(&p);
        if (*p != ':') return NULL;
        p++;
        json_skip_ws(&p);
        if (match) return p;
        if (json_skip_val(&p, 0) != 0) return NULL;
        json_skip_ws(&p);
        if (*p == ',') { p++; json_skip_ws(&p); continue; }
        return NULL;
    }
}

static char *json_get_str_opt(const char *json, const char *key) {
    const char *p = json_find_field(json, key);
    if (!p || *p != '"') return NULL;
    return json_parse_str_dup(&p);
}

static int json_get_bool_opt(const char *json, const char *key, int dflt) {
    const char *p = json_find_field(json, key);
    if (!p) return dflt;
    if (strncmp(p, "true", 4) == 0) return 1;
    if (strncmp(p, "false", 5) == 0) return 0;
    return dflt;
}

static uint64_t json_get_u64_opt(const char *json, const char *key, uint64_t dflt) {
    const char *p = json_find_field(json, key);
    if (!p) return dflt;
    if (*p >= '0' && *p <= '9') return (uint64_t)strtoull(p, NULL, 10);
    return dflt;
}

int ducknng_runtime_register_obj_store(ducknng_runtime *rt, const char *name,
    const char *root_uri, const char *options_json, char **errmsg) {
    ducknng_obj_store entry;
    size_t i;
    if (!rt || !name || !name[0] || !root_uri || !root_uri[0]) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: invalid object store arguments");
        return -1;
    }
    memset(&entry, 0, sizeof(entry));
    entry.name = ducknng_strdup(name);
    if (!entry.name) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
        return -1;
    }
    {
        uint64_t tmo = json_get_u64_opt(options_json, "timeout_ms", 60000);
        if (tmo == 0) tmo = 60000;
        if (tmo > (uint64_t)INT_MAX) tmo = (uint64_t)INT_MAX;
        entry.timeout_ms = (int)tmo;
    }
    entry.tls_config_id = json_get_u64_opt(options_json, "tls_config_id", 0);

    if (ducknng_ascii_istarts_with(root_uri, "s3://")) {
        const char *rest = root_uri + 5;
        const char *slash = strchr(rest, '/');
        char *ep = NULL, *reg = NULL;
        entry.is_s3 = 1;
        entry.root_uri = ducknng_strdup(root_uri);
        if (!entry.root_uri) goto obj_oom;
        if (!rest[0] || (slash && slash == rest)) {
            ducknng_obj_store_reset(&entry);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: s3:// URI requires a bucket name");
            return -1;
        }
        if (slash) {
            entry.bucket = (char *)duckdb_malloc((size_t)(slash - rest) + 1);
            if (!entry.bucket) goto obj_oom;
            memcpy(entry.bucket, rest, (size_t)(slash - rest));
            entry.bucket[slash - rest] = '\0';
            entry.prefix = ducknng_strdup(slash + 1);
            if (!entry.prefix) goto obj_oom;
            /* Trim trailing slash on prefix */
            {
                size_t pl = strlen(entry.prefix);
                while (pl > 0 && entry.prefix[pl - 1] == '/') entry.prefix[--pl] = '\0';
            }
        } else {
            entry.bucket = ducknng_strdup(rest);
            entry.prefix = ducknng_strdup("");
            if (!entry.bucket || !entry.prefix) goto obj_oom;
        }
        if (!ducknng_valid_s3_token(entry.bucket, 1)) {
            ducknng_obj_store_reset(&entry);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: invalid S3 bucket name");
            return -1;
        }
        if (options_json && options_json[0]) {
            reg = json_get_str_opt(options_json, "region");
            ep = json_get_str_opt(options_json, "endpoint");
            entry.access_key = json_get_str_opt(options_json, "access_key");
            if (!entry.access_key) entry.access_key = json_get_str_opt(options_json, "access_key_id");
            entry.secret_key = json_get_str_opt(options_json, "secret_key");
            if (!entry.secret_key) entry.secret_key = json_get_str_opt(options_json, "secret_access_key");
            entry.session_token = json_get_str_opt(options_json, "session_token");
        }
        entry.region = (reg && reg[0]) ? reg : ducknng_strdup("us-east-1");
        if (reg && !reg[0]) duckdb_free(reg);
        if (!entry.region) { if (ep) duckdb_free(ep); goto obj_oom; }
        if (!ducknng_valid_s3_token(entry.region, 0)) {
            if (ep) duckdb_free(ep);
            ducknng_obj_store_reset(&entry);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: invalid S3 region");
            return -1;
        }
        if (ep && ep[0]) {
            if (ducknng_url_has_userinfo(ep)) {
                duckdb_free(ep);
                ducknng_obj_store_reset(&entry);
                if (errmsg) *errmsg = ducknng_strdup("ducknng: S3 endpoint URL must not contain embedded userinfo");
                return -1;
            }
            entry.endpoint = ep;
            entry.path_style = json_get_bool_opt(options_json, "path_style", 1);
        } else {
            char def_ep[256];
            if (ep) duckdb_free(ep);
            snprintf(def_ep, sizeof(def_ep), "https://s3.%s.amazonaws.com", entry.region);
            entry.endpoint = ducknng_strdup(def_ep);
            if (!entry.endpoint) goto obj_oom;
            entry.path_style = json_get_bool_opt(options_json, "path_style", 0);
        }
    } else {
        const char *path = ducknng_ascii_istarts_with(root_uri, "file://") ? (root_uri + 7) : root_uri;
        entry.is_s3 = 0;
        entry.root_uri = ducknng_strdup(path);
        entry.endpoint = ducknng_strdup("");
        entry.region = ducknng_strdup("");
        if (!entry.root_uri || !entry.endpoint || !entry.region) goto obj_oom;
    }

    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->obj_store_count; i++) {
        if (strcmp(rt->obj_stores[i].name, name) == 0) {
            ducknng_obj_store_reset(&rt->obj_stores[i]);
            rt->obj_stores[i] = entry;
            ducknng_mutex_unlock(&rt->mu);
            return 0;
        }
    }
    if (rt->obj_store_count == rt->obj_store_cap) {
        size_t next = rt->obj_store_cap ? rt->obj_store_cap * 2 : 8;
        ducknng_obj_store *grown = (ducknng_obj_store *)duckdb_malloc(sizeof(*grown) * next);
        if (!grown) {
            ducknng_mutex_unlock(&rt->mu);
            ducknng_obj_store_reset(&entry);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory registering object store");
            return -1;
        }
        if (rt->obj_stores && rt->obj_store_count > 0) {
            memcpy(grown, rt->obj_stores, sizeof(*grown) * rt->obj_store_count);
            duckdb_free(rt->obj_stores);
        }
        rt->obj_stores = grown;
        rt->obj_store_cap = next;
    }
    rt->obj_stores[rt->obj_store_count++] = entry;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
obj_oom:
    ducknng_obj_store_reset(&entry);
    if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory registering object store");
    return -1;
}

int ducknng_runtime_unregister_obj_store(ducknng_runtime *rt, const char *name) {
    size_t i;
    if (!rt || !name || !name[0]) return 0;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->obj_store_count; i++) {
        if (strcmp(rt->obj_stores[i].name, name) == 0) {
            ducknng_obj_store_reset(&rt->obj_stores[i]);
            for (; i + 1 < rt->obj_store_count; i++) rt->obj_stores[i] = rt->obj_stores[i + 1];
            rt->obj_store_count--;
            ducknng_mutex_unlock(&rt->mu);
            return 1;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

int ducknng_runtime_copy_obj_store(ducknng_runtime *rt, const char *name,
    ducknng_obj_store *out, char **errmsg) {
    size_t i;
    if (!rt || !name || !out) return -1;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->obj_store_count; i++) {
        if (strcmp(rt->obj_stores[i].name, name) == 0) {
            if (ducknng_obj_store_copy_fields(&rt->obj_stores[i], out, 0) != 0) {
                ducknng_mutex_unlock(&rt->mu);
                if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory copying object store");
                return -1;
            }
            ducknng_mutex_unlock(&rt->mu);
            return 0;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    if (errmsg) *errmsg = ducknng_strdup("ducknng: object store not registered");
    return -1;
}

int ducknng_runtime_obj_stores_snapshot(ducknng_runtime *rt,
    ducknng_obj_store **out_stores, size_t *out_count, char **errmsg) {
    size_t i;
    ducknng_obj_store *copy = NULL;
    *out_stores = NULL;
    *out_count = 0;
    ducknng_mutex_lock(&rt->mu);
    if (rt->obj_store_count > 0) {
        copy = (ducknng_obj_store *)duckdb_malloc(sizeof(*copy) * rt->obj_store_count);
        if (!copy) {
            ducknng_mutex_unlock(&rt->mu);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
            return -1;
        }
        for (i = 0; i < rt->obj_store_count; i++) {
            if (ducknng_obj_store_copy_fields(&rt->obj_stores[i], &copy[i], 1) != 0) {
                ducknng_runtime_obj_stores_snapshot_free(copy, i);
                ducknng_mutex_unlock(&rt->mu);
                if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
                return -1;
            }
        }
    }
    *out_stores = copy;
    *out_count = rt->obj_store_count;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

void ducknng_runtime_obj_stores_snapshot_free(ducknng_obj_store *stores, size_t count) {
    size_t i;
    if (!stores) return;
    for (i = 0; i < count; i++) ducknng_obj_store_reset(&stores[i]);
    duckdb_free(stores);
}

int ducknng_runtime_copy_tls_opts(ducknng_runtime *rt, uint64_t tls_config_id,
    ducknng_tls_opts *out_opts, char **errmsg) {
    size_t i;
    if (!rt || !out_opts) return -1;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->tls_config_count; i++) {
        if (rt->tls_configs[i] && rt->tls_configs[i]->tls_config_id == tls_config_id) {
            int rc = ducknng_tls_opts_copy(out_opts, &rt->tls_configs[i]->opts);
            ducknng_mutex_unlock(&rt->mu);
            if (rc != 0 && errmsg) *errmsg = ducknng_strdup("ducknng: failed copying TLS options");
            return rc;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    if (errmsg) *errmsg = ducknng_strdup("ducknng: tls_config_id not found");
    return -1;
}

int ducknng_runtime_register_remote_schema(ducknng_runtime *rt, const char *schema_name,
    const char *url, uint64_t tls_config_id, const char *remote_schema, char **errmsg) {
    size_t i;
    ducknng_remote_schema entry;
    if (!rt || !schema_name || !schema_name[0] || !url || !url[0]) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: remote schema requires name and url");
        return -1;
    }
    entry.schema_name = ducknng_strdup(schema_name);
    entry.url = ducknng_strdup(url);
    entry.tls_config_id = tls_config_id;
    entry.remote_schema = ducknng_strdup(remote_schema ? remote_schema : "");
    if (!entry.schema_name || !entry.url || !entry.remote_schema) {
        if (entry.schema_name) duckdb_free(entry.schema_name);
        if (entry.url) duckdb_free(entry.url);
        if (entry.remote_schema) duckdb_free(entry.remote_schema);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
        return -1;
    }
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->remote_schema_count; i++) {
        if (ducknng_ascii_ieq(rt->remote_schemas[i].schema_name, schema_name)) {
            duckdb_free(rt->remote_schemas[i].schema_name);
            duckdb_free(rt->remote_schemas[i].url);
            duckdb_free(rt->remote_schemas[i].remote_schema);
            rt->remote_schemas[i] = entry;
            ducknng_mutex_unlock(&rt->mu);
            return 0;
        }
    }
    if (rt->remote_schema_count == rt->remote_schema_cap) {
        size_t next = rt->remote_schema_cap ? rt->remote_schema_cap * 2 : 8;
        ducknng_remote_schema *grown = (ducknng_remote_schema *)duckdb_malloc(sizeof(*grown) * next);
        if (!grown) {
            ducknng_mutex_unlock(&rt->mu);
            duckdb_free(entry.schema_name); duckdb_free(entry.url); duckdb_free(entry.remote_schema);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
            return -1;
        }
        if (rt->remote_schemas && rt->remote_schema_count > 0) {
            memcpy(grown, rt->remote_schemas, sizeof(*grown) * rt->remote_schema_count);
            duckdb_free(rt->remote_schemas);
        }
        rt->remote_schemas = grown;
        rt->remote_schema_cap = next;
    }
    rt->remote_schemas[rt->remote_schema_count++] = entry;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

int ducknng_runtime_unregister_remote_schema(ducknng_runtime *rt, const char *schema_name) {
    size_t i;
    if (!rt || !schema_name || !schema_name[0]) return 0;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->remote_schema_count; i++) {
        if (ducknng_ascii_ieq(rt->remote_schemas[i].schema_name, schema_name)) {
            duckdb_free(rt->remote_schemas[i].schema_name);
            duckdb_free(rt->remote_schemas[i].url);
            duckdb_free(rt->remote_schemas[i].remote_schema);
            for (; i + 1 < rt->remote_schema_count; i++) rt->remote_schemas[i] = rt->remote_schemas[i + 1];
            rt->remote_schema_count--;
            ducknng_mutex_unlock(&rt->mu);
            return 1;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

int ducknng_runtime_remote_schemas_snapshot(ducknng_runtime *rt,
    ducknng_remote_schema **out_rows, size_t *out_count, char **errmsg) {
    size_t i;
    ducknng_remote_schema *copy = NULL;
    *out_rows = NULL;
    *out_count = 0;
    ducknng_mutex_lock(&rt->mu);
    if (rt->remote_schema_count > 0) {
        copy = (ducknng_remote_schema *)duckdb_malloc(sizeof(*copy) * rt->remote_schema_count);
        if (!copy) {
            ducknng_mutex_unlock(&rt->mu);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
            return -1;
        }
        for (i = 0; i < rt->remote_schema_count; i++) {
            copy[i].schema_name = ducknng_strdup(rt->remote_schemas[i].schema_name);
            copy[i].url = ducknng_strdup(rt->remote_schemas[i].url);
            copy[i].tls_config_id = rt->remote_schemas[i].tls_config_id;
            copy[i].remote_schema = ducknng_strdup(rt->remote_schemas[i].remote_schema);
            if (!copy[i].schema_name || !copy[i].url || !copy[i].remote_schema) {
                ducknng_runtime_remote_schemas_snapshot_free(copy, i + 1);
                ducknng_mutex_unlock(&rt->mu);
                if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
                return -1;
            }
        }
    }
    *out_rows = copy;
    *out_count = rt->remote_schema_count;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

void ducknng_runtime_remote_schemas_snapshot_free(ducknng_remote_schema *rows, size_t count) {
    size_t i;
    if (!rows) return;
    for (i = 0; i < count; i++) {
        if (rows[i].schema_name) duckdb_free(rows[i].schema_name);
        if (rows[i].url) duckdb_free(rows[i].url);
        if (rows[i].remote_schema) duckdb_free(rows[i].remote_schema);
    }
    duckdb_free(rows);
}

int ducknng_runtime_register_worker(ducknng_runtime *rt, const char *pool_name,
    const char *url, uint64_t tls_config_id, char **errmsg) {
    size_t i;
    ducknng_worker_entry entry;
    if (!rt || !pool_name || !pool_name[0] || !url || !url[0]) {
        if (errmsg) *errmsg = ducknng_strdup("ducknng: worker requires pool_name and url");
        return -1;
    }
    entry.pool_name = ducknng_strdup(pool_name);
    entry.url = ducknng_strdup(url);
    entry.tls_config_id = tls_config_id;
    if (!entry.pool_name || !entry.url) {
        if (entry.pool_name) duckdb_free(entry.pool_name);
        if (entry.url) duckdb_free(entry.url);
        if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
        return -1;
    }
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->worker_count; i++) {
        if (strcmp(rt->workers[i].pool_name, pool_name) == 0 &&
            strcmp(rt->workers[i].url, url) == 0) {
            rt->workers[i].tls_config_id = tls_config_id;
            duckdb_free(entry.pool_name);
            duckdb_free(entry.url);
            ducknng_mutex_unlock(&rt->mu);
            return 0;
        }
    }
    if (rt->worker_count == rt->worker_cap) {
        size_t next = rt->worker_cap ? rt->worker_cap * 2 : 8;
        ducknng_worker_entry *grown = (ducknng_worker_entry *)duckdb_malloc(sizeof(*grown) * next);
        if (!grown) {
            ducknng_mutex_unlock(&rt->mu);
            duckdb_free(entry.pool_name); duckdb_free(entry.url);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
            return -1;
        }
        if (rt->workers && rt->worker_count > 0) {
            memcpy(grown, rt->workers, sizeof(*grown) * rt->worker_count);
            duckdb_free(rt->workers);
        }
        rt->workers = grown;
        rt->worker_cap = next;
    }
    rt->workers[rt->worker_count++] = entry;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

int ducknng_runtime_unregister_worker(ducknng_runtime *rt, const char *pool_name, const char *url) {
    size_t i;
    if (!rt || !pool_name || !url) return 0;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->worker_count; i++) {
        if (strcmp(rt->workers[i].pool_name, pool_name) == 0 &&
            strcmp(rt->workers[i].url, url) == 0) {
            duckdb_free(rt->workers[i].pool_name);
            duckdb_free(rt->workers[i].url);
            for (; i + 1 < rt->worker_count; i++) rt->workers[i] = rt->workers[i + 1];
            rt->worker_count--;
            ducknng_mutex_unlock(&rt->mu);
            return 1;
        }
    }
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

int ducknng_runtime_workers_snapshot(ducknng_runtime *rt, const char *pool_filter,
    ducknng_worker_entry **out_rows, size_t *out_count, char **errmsg) {
    size_t i, n = 0;
    ducknng_worker_entry *copy = NULL;
    *out_rows = NULL;
    *out_count = 0;
    ducknng_mutex_lock(&rt->mu);
    for (i = 0; i < rt->worker_count; i++) {
        if (!pool_filter || strcmp(rt->workers[i].pool_name, pool_filter) == 0) n++;
    }
    if (n > 0) {
        size_t k = 0;
        copy = (ducknng_worker_entry *)duckdb_malloc(sizeof(*copy) * n);
        if (!copy) {
            ducknng_mutex_unlock(&rt->mu);
            if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
            return -1;
        }
        for (i = 0; i < rt->worker_count; i++) {
            if (!pool_filter || strcmp(rt->workers[i].pool_name, pool_filter) == 0) {
                copy[k].pool_name = ducknng_strdup(rt->workers[i].pool_name);
                copy[k].url = ducknng_strdup(rt->workers[i].url);
                copy[k].tls_config_id = rt->workers[i].tls_config_id;
                if (!copy[k].pool_name || !copy[k].url) {
                    ducknng_runtime_workers_snapshot_free(copy, k + 1);
                    ducknng_mutex_unlock(&rt->mu);
                    if (errmsg) *errmsg = ducknng_strdup("ducknng: out of memory");
                    return -1;
                }
                k++;
            }
        }
    }
    *out_rows = copy;
    *out_count = n;
    ducknng_mutex_unlock(&rt->mu);
    return 0;
}

void ducknng_runtime_workers_snapshot_free(ducknng_worker_entry *rows, size_t count) {
    size_t i;
    if (!rows) return;
    for (i = 0; i < count; i++) {
        if (rows[i].pool_name) duckdb_free(rows[i].pool_name);
        if (rows[i].url) duckdb_free(rows[i].url);
    }
    duckdb_free(rows);
}
