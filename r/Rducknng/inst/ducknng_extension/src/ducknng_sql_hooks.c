/*
 * SQL surface for service hooks: SQL that a service runs on its own thread
 * at a fixed interval (timer) or once per closed admitted pipe (pipe_close).
 * The hook threads and queues live in ducknng_service.c.
 */
#include "ducknng_sql_shared.h"
#include "ducknng_service.h"
#include "ducknng_util.h"
#include <string.h>

DUCKDB_EXTENSION_EXTERN

#define DUCKNNG_HOOKS_IN_HANDLER \
    "ducknng: service hooks cannot be managed from a request handler or hook"

/* A connection that carries a ducknng execution record, or a thread that is
 * serving a request, is inside a handler or hook. Unregistering from there
 * could join the calling thread or a thread waiting for the caller's
 * execution lane. Requests on other connections do not affect host SQL. */
static int ducknng_hooks_inside_handler(ducknng_sql_context *ctx, uint64_t connection_id) {
    return ducknng_runtime_connection_scope_get(ctx->rt, connection_id) !=
            DUCKNNG_CONNECTION_SCOPE_NONE ||
        ducknng_runtime_current_thread_request_service_get(ctx->rt) != NULL;
}

static int ducknng_hooks_reject_scalar(duckdb_function_info info, ducknng_sql_context *ctx) {
    uint64_t connection_id;
    if (!ctx || !ctx->rt || !ducknng_sql_scalar_connection_id(info, &connection_id)) {
        duckdb_scalar_function_set_error(info, "ducknng: cannot identify hook control connection");
        return 1;
    }
    if (ducknng_reject_scalar_inside_authorizer(info, ctx)) return 1;
    if (ducknng_hooks_inside_handler(ctx, connection_id)) {
        duckdb_scalar_function_set_error(info, DUCKNNG_HOOKS_IN_HANDLER);
        return 1;
    }
    return 0;
}

static ducknng_service *ducknng_hooks_find_service(duckdb_function_info info,
    ducknng_sql_context *ctx, const char *service_name) {
    ducknng_service *svc = ducknng_runtime_find_service(ctx->rt, service_name);
    if (!svc) duckdb_scalar_function_set_error(info, "ducknng: service not found");
    return svc;
}

static void ducknng_hooks_set_error(duckdb_function_info info, char *errmsg, const char *dflt) {
    duckdb_scalar_function_set_error(info, errmsg ? errmsg : dflt);
    if (errmsg) duckdb_free(errmsg);
}

static void ducknng_register_hook_rows(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output, ducknng_hook_kind kind) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    bool *out = (bool *)duckdb_vector_get_data(output);
    idx_t row;
    if (ducknng_hooks_reject_scalar(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *service_name = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *hook_name = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        char *sql = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 2), row);
        uint64_t interval_ms = 0;
        ducknng_service *svc = NULL;
        char *errmsg = NULL;
        int rc = -1;
        if (kind == DUCKNNG_HOOK_TIMER) {
            duckdb_vector vec = duckdb_data_chunk_get_vector(input, 3);
            if (!ducknng_sql_arg_is_null(vec, row)) interval_ms = arg_u64(vec, row, 0);
        }
        if (!service_name || !hook_name || !sql) {
            duckdb_scalar_function_set_error(info,
                "ducknng: service_name, hook_name, and sql are required");
        } else if ((svc = ducknng_hooks_find_service(info, ctx, service_name)) != NULL) {
            rc = ducknng_service_register_hook(svc, hook_name, kind, sql, interval_ms, &errmsg);
            if (rc != 0) ducknng_hooks_set_error(info, errmsg, "ducknng: failed to register hook");
        }
        if (service_name) duckdb_free(service_name);
        if (hook_name) duckdb_free(hook_name);
        if (sql) duckdb_free(sql);
        if (rc != 0) return;
        out[row] = true;
    }
}

static void ducknng_register_timer_hook_scalar(duckdb_function_info info,
    duckdb_data_chunk input, duckdb_vector output) {
    ducknng_register_hook_rows(info, input, output, DUCKNNG_HOOK_TIMER);
}

static void ducknng_register_pipe_close_hook_scalar(duckdb_function_info info,
    duckdb_data_chunk input, duckdb_vector output) {
    ducknng_register_hook_rows(info, input, output, DUCKNNG_HOOK_PIPE_CLOSE);
}

static void ducknng_unregister_hook_scalar(duckdb_function_info info, duckdb_data_chunk input,
    duckdb_vector output) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_scalar_function_get_extra_info(info);
    idx_t count = duckdb_data_chunk_get_size(input);
    bool *out = (bool *)duckdb_vector_get_data(output);
    idx_t row;
    if (ducknng_hooks_reject_scalar(info, ctx)) return;
    for (row = 0; row < count; row++) {
        char *service_name = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 0), row);
        char *hook_name = arg_varchar_dup(duckdb_data_chunk_get_vector(input, 1), row);
        ducknng_service *svc = NULL;
        char *errmsg = NULL;
        int rc = -1;
        if (!service_name || !hook_name) {
            duckdb_scalar_function_set_error(info, "ducknng: service_name and hook_name are required");
        } else if ((svc = ducknng_hooks_find_service(info, ctx, service_name)) != NULL) {
            rc = ducknng_service_unregister_hook(svc, hook_name, &errmsg);
            if (rc != 0) ducknng_hooks_set_error(info, errmsg, "ducknng: failed to unregister hook");
        }
        if (service_name) duckdb_free(service_name);
        if (hook_name) duckdb_free(hook_name);
        if (rc != 0) return;
        out[row] = true;
    }
}

/* ducknng_list_hooks(): one row per hook on every registered service. Bind
 * keeps only the connection id; init repeats the guards and snapshots. */
typedef struct {
    uint64_t connection_id;
} ducknng_list_hooks_bind_data;

typedef struct {
    char *service_name;
    ducknng_hook_info info;
} ducknng_list_hooks_row;

typedef struct {
    ducknng_list_hooks_row *rows;
    idx_t row_count;
    idx_t row_cap;
    idx_t offset;
} ducknng_list_hooks_snapshot;

static void ducknng_list_hooks_snapshot_destroy(void *ptr) {
    ducknng_list_hooks_snapshot *snap = (ducknng_list_hooks_snapshot *)ptr;
    idx_t i;
    if (!snap) return;
    for (i = 0; i < snap->row_count; i++) {
        if (snap->rows[i].service_name) duckdb_free(snap->rows[i].service_name);
        if (snap->rows[i].info.name) duckdb_free(snap->rows[i].info.name);
        if (snap->rows[i].info.sql) duckdb_free(snap->rows[i].info.sql);
        if (snap->rows[i].info.last_error) duckdb_free(snap->rows[i].info.last_error);
    }
    if (snap->rows) duckdb_free(snap->rows);
    duckdb_free(snap);
}

static int ducknng_list_hooks_reserve(ducknng_list_hooks_snapshot *snap, idx_t want) {
    ducknng_list_hooks_row *next;
    idx_t cap;
    if (want <= snap->row_cap) return 0;
    cap = snap->row_cap ? snap->row_cap : 8;
    while (cap < want) cap *= 2;
    next = (ducknng_list_hooks_row *)duckdb_malloc(sizeof(*next) * (size_t)cap);
    if (!next) return -1;
    memset(next, 0, sizeof(*next) * (size_t)cap);
    if (snap->row_count) memcpy(next, snap->rows, sizeof(*next) * (size_t)snap->row_count);
    if (snap->rows) duckdb_free(snap->rows);
    snap->rows = next;
    snap->row_cap = cap;
    return 0;
}

static void ducknng_list_hooks_bind(duckdb_bind_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_bind_get_extra_info(info);
    ducknng_list_hooks_bind_data *bind;
    duckdb_logical_type varchar_type;
    duckdb_logical_type ubigint_type;
    uint64_t connection_id;
    if (!ctx || !ctx->rt) {
        duckdb_bind_set_error(info, "ducknng: missing runtime");
        return;
    }
    if (ducknng_reject_table_inside_authorizer(info, ctx, &connection_id)) return;
    if (ducknng_hooks_inside_handler(ctx, connection_id)) {
        duckdb_bind_set_error(info, DUCKNNG_HOOKS_IN_HANDLER);
        return;
    }
    bind = (ducknng_list_hooks_bind_data *)duckdb_malloc(sizeof(*bind));
    if (!bind) {
        duckdb_bind_set_error(info, "ducknng: out of memory");
        return;
    }
    bind->connection_id = connection_id;
    duckdb_bind_set_bind_data(info, bind, duckdb_free);
    varchar_type = duckdb_create_logical_type(DUCKDB_TYPE_VARCHAR);
    ubigint_type = duckdb_create_logical_type(DUCKDB_TYPE_UBIGINT);
    duckdb_bind_add_result_column(info, "service_name", varchar_type);
    duckdb_bind_add_result_column(info, "hook_name", varchar_type);
    duckdb_bind_add_result_column(info, "event", varchar_type);
    duckdb_bind_add_result_column(info, "interval_ms", ubigint_type);
    duckdb_bind_add_result_column(info, "sql", varchar_type);
    duckdb_bind_add_result_column(info, "runs", ubigint_type);
    duckdb_bind_add_result_column(info, "failures", ubigint_type);
    duckdb_bind_add_result_column(info, "last_error", varchar_type);
    duckdb_destroy_logical_type(&varchar_type);
    duckdb_destroy_logical_type(&ubigint_type);
}

static void ducknng_list_hooks_init(duckdb_init_info info) {
    ducknng_sql_context *ctx = (ducknng_sql_context *)duckdb_init_get_extra_info(info);
    const ducknng_list_hooks_bind_data *bind =
        (const ducknng_list_hooks_bind_data *)duckdb_init_get_bind_data(info);
    ducknng_list_hooks_snapshot *snap;
    const char *err = NULL;
    size_t i;
    if (!ctx || !ctx->rt || !bind) {
        duckdb_init_set_error(info, "ducknng: missing hook listing bind data");
        return;
    }
    if (ducknng_reject_init_inside_authorizer(info, ctx, bind->connection_id)) return;
    if (ducknng_hooks_inside_handler(ctx, bind->connection_id)) {
        duckdb_init_set_error(info, DUCKNNG_HOOKS_IN_HANDLER);
        return;
    }
    snap = (ducknng_list_hooks_snapshot *)duckdb_malloc(sizeof(*snap));
    if (!snap) {
        duckdb_init_set_error(info, "ducknng: out of memory");
        return;
    }
    memset(snap, 0, sizeof(*snap));
    /* rt->mu keeps every listed service alive; each service snapshot takes
     * svc->mu and then each hook->mu, matching the runtime lock order. */
    ducknng_mutex_lock(&ctx->rt->mu);
    for (i = 0; i < ctx->rt->service_count && !err; i++) {
        ducknng_service *svc = ctx->rt->services[i];
        ducknng_hook_info *hooks = NULL;
        size_t hook_count = 0;
        size_t j;
        if (!svc) continue;
        if (ducknng_service_hooks_snapshot(svc, &hooks, &hook_count, NULL) != 0) {
            err = "ducknng: out of memory snapshotting hooks";
            break;
        }
        if (hook_count > 0 &&
                ducknng_list_hooks_reserve(snap, snap->row_count + (idx_t)hook_count) != 0)
            err = "ducknng: out of memory";
        for (j = 0; j < hook_count && !err; j++) {
            ducknng_list_hooks_row *row = &snap->rows[snap->row_count];
            row->service_name = ducknng_strdup(svc->name);
            if (!row->service_name) {
                err = "ducknng: out of memory";
                break;
            }
            /* The row takes ownership of the hook strings. */
            row->info = hooks[j];
            memset(&hooks[j], 0, sizeof(hooks[j]));
            snap->row_count++;
        }
        ducknng_service_hooks_free(hooks, hook_count);
    }
    ducknng_mutex_unlock(&ctx->rt->mu);
    if (err) {
        ducknng_list_hooks_snapshot_destroy(snap);
        duckdb_init_set_error(info, err);
        return;
    }
    duckdb_init_set_max_threads(info, 1);
    duckdb_init_set_init_data(info, snap, ducknng_list_hooks_snapshot_destroy);
}

static void ducknng_hooks_assign_varchar(duckdb_vector vec, idx_t row, const char *value) {
    if (value) duckdb_unsafe_vector_assign_string_element_len(vec, row, value, (idx_t)strlen(value));
    else set_null(vec, row);
}

static void ducknng_list_hooks_scan(duckdb_function_info info, duckdb_data_chunk output) {
    ducknng_list_hooks_snapshot *snap =
        (ducknng_list_hooks_snapshot *)duckdb_function_get_init_data(info);
    duckdb_vector interval_vec = duckdb_data_chunk_get_vector(output, 3);
    uint64_t *interval = (uint64_t *)duckdb_vector_get_data(interval_vec);
    uint64_t *runs = (uint64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 5));
    uint64_t *failures = (uint64_t *)duckdb_vector_get_data(duckdb_data_chunk_get_vector(output, 6));
    idx_t chunk_size;
    idx_t i;
    if (!snap || snap->offset >= snap->row_count) {
        duckdb_data_chunk_set_size(output, 0);
        return;
    }
    chunk_size = snap->row_count - snap->offset;
    if (chunk_size > duckdb_vector_size()) chunk_size = duckdb_vector_size();
    for (i = 0; i < chunk_size; i++) {
        const ducknng_list_hooks_row *row = &snap->rows[snap->offset + i];
        int timer = row->info.kind == DUCKNNG_HOOK_TIMER;
        ducknng_hooks_assign_varchar(duckdb_data_chunk_get_vector(output, 0), i, row->service_name);
        ducknng_hooks_assign_varchar(duckdb_data_chunk_get_vector(output, 1), i, row->info.name);
        ducknng_hooks_assign_varchar(duckdb_data_chunk_get_vector(output, 2), i,
            timer ? "timer" : "pipe_close");
        if (timer) interval[i] = row->info.interval_ms;
        else set_null(interval_vec, i);
        ducknng_hooks_assign_varchar(duckdb_data_chunk_get_vector(output, 4), i, row->info.sql);
        runs[i] = row->info.runs;
        failures[i] = row->info.failures;
        ducknng_hooks_assign_varchar(duckdb_data_chunk_get_vector(output, 7), i, row->info.last_error);
    }
    snap->offset += chunk_size;
    duckdb_data_chunk_set_size(output, chunk_size);
}

int ducknng_register_sql_hooks(duckdb_connection con, ducknng_sql_context *ctx) {
    duckdb_type timer_types[4] = {DUCKDB_TYPE_VARCHAR, DUCKDB_TYPE_VARCHAR,
        DUCKDB_TYPE_VARCHAR, DUCKDB_TYPE_UBIGINT};
    duckdb_type pipe_close_types[3] = {DUCKDB_TYPE_VARCHAR, DUCKDB_TYPE_VARCHAR,
        DUCKDB_TYPE_VARCHAR};
    duckdb_type unregister_types[2] = {DUCKDB_TYPE_VARCHAR, DUCKDB_TYPE_VARCHAR};
    if (!ctx || !ctx->rt) return 0;
    if (!DUCKNNG_REGISTER_VOLATILE_SCALAR(con, "ducknng_register_timer_hook", 4,
            ducknng_register_timer_hook_scalar, ctx, timer_types, DUCKDB_TYPE_BOOLEAN)) return 0;
    if (!DUCKNNG_REGISTER_VOLATILE_SCALAR(con, "ducknng_register_pipe_close_hook", 3,
            ducknng_register_pipe_close_hook_scalar, ctx, pipe_close_types,
            DUCKDB_TYPE_BOOLEAN)) return 0;
    if (!DUCKNNG_REGISTER_VOLATILE_SCALAR(con, "ducknng_unregister_hook", 2,
            ducknng_unregister_hook_scalar, ctx, unregister_types, DUCKDB_TYPE_BOOLEAN)) return 0;
    if (!DUCKNNG_REGISTER_TABLE(con, "ducknng_list_hooks", ctx, 0, NULL,
            ducknng_list_hooks_bind, ducknng_list_hooks_init, ducknng_list_hooks_scan)) return 0;
    return 1;
}
