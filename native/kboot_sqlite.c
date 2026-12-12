/* Native SQLite3 FFI adapter for kboot_orm:
 * - WAL mode + PRAGMA performance tuning (cache_size, temp_store, mmap_size)
 * - Transparent per-connection 64-slot LRU Prepared Statement Cache (O(1) release)
 * - Single-FFI-call native JSON row serialization (kboot_sqlite_row_json)
 * - Stack fast-path for short SQL strings (zero malloc/free on hot path)
 */
#include "klang.h"
#include <sqlite3.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define KBOOT_STMT_CACHE_CAP 64
#define KBOOT_STMT_MAX_CACHE_SQL 2048

typedef struct {
    const uint8_t *data;
    int64_t len;
} k_sl_u8;

typedef struct KbootSqliteConn KbootSqliteConn;

typedef struct {
    sqlite3_stmt *stmt;
    KbootSqliteConn *conn;
    uint64_t hash;
    char *sql;
    int32_t sql_len;
    uint64_t last_used;
    int32_t cache_slot; /* >= 0 if owned by conn->slots[cache_slot], -1 if uncached */
    int32_t in_use;
} KbootStmtHandle;

struct KbootSqliteConn {
    sqlite3 *db;
    uint64_t tick;
    int64_t cache_hits;
    int64_t cache_misses;
    KbootStmtHandle slots[KBOOT_STMT_CACHE_CAP];
};

static uint64_t fnv1a_64(const uint8_t *data, int64_t len) {
    uint64_t h = 14695981039346656037ULL;
    if (!data || len <= 0) return h;
    for (int64_t i = 0; i < len; i++) {
        h ^= (uint64_t)data[i];
        h *= 1099511628211ULL;
    }
    return h;
}

static char *dup_cstr_buf(k_sl_u8 s, char *stack_buf, size_t stack_cap, int *heap_out) {
    *heap_out = 0;
    if (s.len < 0) return NULL;
    size_t n = (size_t)s.len;
    char *buf;
    if (n < stack_cap) {
        buf = stack_buf;
    } else {
        buf = (char *)malloc(n + 1);
        if (!buf) return NULL;
        *heap_out = 1;
    }
    if (n > 0 && s.data) memcpy(buf, s.data, n);
    buf[n] = '\0';
    return buf;
}

static void flush_idle_stmt_cache(KbootSqliteConn *conn) {
    if (!conn) return;
    for (int i = 0; i < KBOOT_STMT_CACHE_CAP; i++) {
        KbootStmtHandle *s = &conn->slots[i];
        if (s->stmt && !s->in_use) {
            sqlite3_finalize(s->stmt);
            free(s->sql);
            memset(s, 0, sizeof(*s));
            s->cache_slot = i;
        }
    }
}

static int sql_looks_like_ddl(const uint8_t *data, int64_t len) {
    if (!data || len < 4) return 0;
    /* Skip leading whitespace */
    int64_t i = 0;
    while (i < len && (data[i] == ' ' || data[i] == '\t' || data[i] == '\n' || data[i] == '\r')) i++;
    if (i >= len) return 0;
    uint8_t c = data[i];
    return (c == 'C' || c == 'c' || c == 'A' || c == 'a' || c == 'D' || c == 'd');
}

uint64_t kboot_sqlite_open(k_sl_u8 path, k_rref err_out) {
    char stack_path[512];
    int heap_path = 0;
    char *cpath = dup_cstr_buf(path, stack_path, sizeof(stack_path), &heap_path);
    if (!cpath) {
        const char *m = "out of memory";
        k_bld_append(err_out, m, (int64_t)strlen(m));
        return 0;
    }
    sqlite3 *db = NULL;
    int rc = sqlite3_open_v2(
        cpath, &db,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX,
        NULL
    );
    if (heap_path) free(cpath);
    if (rc != SQLITE_OK || !db) {
        const char *msg = db ? sqlite3_errmsg(db) : "sqlite3_open failed";
        k_bld_append(err_out, msg, (int64_t)strlen(msg));
        if (db) sqlite3_close(db);
        return 0;
    }
    sqlite3_busy_timeout(db, 5000);
    sqlite3_exec(
        db,
        "PRAGMA journal_mode=WAL; "
        "PRAGMA synchronous=NORMAL; "
        "PRAGMA foreign_keys=ON; "
        "PRAGMA temp_store=MEMORY; "
        "PRAGMA cache_size=-32000; "
        "PRAGMA mmap_size=268435456;",
        NULL, NULL, NULL
    );

    KbootSqliteConn *conn = (KbootSqliteConn *)calloc(1, sizeof(KbootSqliteConn));
    if (!conn) {
        sqlite3_close(db);
        const char *m = "out of memory";
        k_bld_append(err_out, m, (int64_t)strlen(m));
        return 0;
    }
    conn->db = db;
    for (int i = 0; i < KBOOT_STMT_CACHE_CAP; i++) {
        conn->slots[i].cache_slot = i;
        conn->slots[i].conn = conn;
    }
    return (uint64_t)(uintptr_t)conn;
}

void kboot_sqlite_close(uint64_t handle) {
    if (!handle) return;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    for (int i = 0; i < KBOOT_STMT_CACHE_CAP; i++) {
        KbootStmtHandle *s = &conn->slots[i];
        if (s->stmt) sqlite3_finalize(s->stmt);
        if (s->sql) free(s->sql);
    }
    if (conn->db) sqlite3_close_v2(conn->db);
    free(conn);
}

int32_t kboot_sqlite_exec(uint64_t handle, k_sl_u8 sql, k_rref err_out) {
    if (!handle) return -1;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    char stack_sql[512];
    int heap_sql = 0;
    char *csql = dup_cstr_buf(sql, stack_sql, sizeof(stack_sql), &heap_sql);
    if (!csql) return -1;
    char *errmsg = NULL;
    int rc = sqlite3_exec(conn->db, csql, NULL, NULL, &errmsg);
    if (heap_sql) free(csql);
    if (rc != SQLITE_OK) {
        if (errmsg) {
            k_bld_append(err_out, errmsg, (int64_t)strlen(errmsg));
            sqlite3_free(errmsg);
        }
        return rc;
    }
    if (sql_looks_like_ddl(sql.data, sql.len)) {
        flush_idle_stmt_cache(conn);
    }
    return 0;
}

uint64_t kboot_sqlite_prepare(uint64_t handle, k_sl_u8 sql, k_rref err_out) {
    if (!handle || sql.len < 0) return 0;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    uint64_t h = fnv1a_64(sql.data, sql.len);

    /* 1. Fast LRU cache lookup for idle compiled statement */
    if (sql.len > 0 && sql.len <= KBOOT_STMT_MAX_CACHE_SQL && sql.data) {
        for (int i = 0; i < KBOOT_STMT_CACHE_CAP; i++) {
            KbootStmtHandle *s = &conn->slots[i];
            if (s->stmt && !s->in_use && s->hash == h && s->sql_len == (int32_t)sql.len &&
                memcmp(s->sql, sql.data, (size_t)sql.len) == 0) {
                s->in_use = 1;
                s->last_used = ++conn->tick;
                conn->cache_hits++;
                return (uint64_t)(uintptr_t)s;
            }
        }
    }

    conn->cache_misses++;
    sqlite3_stmt *stmt = NULL;
    const char *ptr = sql.data ? (const char *)sql.data : "";
    int rc = sqlite3_prepare_v2(conn->db, ptr, (int)sql.len, &stmt, NULL);
    if (rc != SQLITE_OK || !stmt) {
        const char *msg = sqlite3_errmsg(conn->db);
        if (msg) k_bld_append(err_out, msg, (int64_t)strlen(msg));
        return 0;
    }

    /* 2. Try to store in a free or LRU-evicted idle cache slot */
    if (sql.len > 0 && sql.len <= KBOOT_STMT_MAX_CACHE_SQL && sql.data) {
        int victim = -1;
        uint64_t oldest = UINT64_MAX;
        for (int i = 0; i < KBOOT_STMT_CACHE_CAP; i++) {
            KbootStmtHandle *s = &conn->slots[i];
            if (!s->stmt) {
                victim = i;
                break;
            }
            if (!s->in_use && s->last_used < oldest) {
                oldest = s->last_used;
                victim = i;
            }
        }
        if (victim >= 0) {
            char *sql_copy = (char *)malloc((size_t)sql.len + 1);
            if (sql_copy) {
                memcpy(sql_copy, sql.data, (size_t)sql.len);
                sql_copy[sql.len] = '\0';
                KbootStmtHandle *s = &conn->slots[victim];
                if (s->stmt) sqlite3_finalize(s->stmt);
                if (s->sql) free(s->sql);
                s->stmt = stmt;
                s->conn = conn;
                s->hash = h;
                s->sql = sql_copy;
                s->sql_len = (int32_t)sql.len;
                s->last_used = ++conn->tick;
                s->cache_slot = victim;
                s->in_use = 1;
                return (uint64_t)(uintptr_t)s;
            }
        }
    }

    /* 3. Fallback uncached handle (e.g. very long SQL or all 64 slots simultaneously active) */
    KbootStmtHandle *uncached = (KbootStmtHandle *)calloc(1, sizeof(KbootStmtHandle));
    if (!uncached) {
        sqlite3_finalize(stmt);
        return 0;
    }
    uncached->stmt = stmt;
    uncached->conn = conn;
    uncached->cache_slot = -1;
    uncached->in_use = 1;
    return (uint64_t)(uintptr_t)uncached;
}

int32_t kboot_sqlite_bind_text(uint64_t stmt_h, int32_t idx, k_sl_u8 val) {
    if (!stmt_h) return -1;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    const char *ptr = val.data ? (const char *)val.data : "";
    return sqlite3_bind_text(stmt, idx, ptr, (int)val.len, SQLITE_TRANSIENT);
}

int32_t kboot_sqlite_bind_int(uint64_t stmt_h, int32_t idx, int64_t val) {
    if (!stmt_h) return -1;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    return sqlite3_bind_int64(stmt, idx, (sqlite3_int64)val);
}

int32_t kboot_sqlite_bind_real(uint64_t stmt_h, int32_t idx, double val) {
    if (!stmt_h) return -1;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    return sqlite3_bind_double(stmt, idx, val);
}

int32_t kboot_sqlite_bind_null(uint64_t stmt_h, int32_t idx) {
    if (!stmt_h) return -1;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    return sqlite3_bind_null(stmt, idx);
}

int32_t kboot_sqlite_step(uint64_t stmt_h) {
    if (!stmt_h) return -1;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    return sqlite3_step(stmt);
}

int32_t kboot_sqlite_col_count(uint64_t stmt_h) {
    if (!stmt_h) return 0;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    return sqlite3_column_count(stmt);
}

int32_t kboot_sqlite_col_type(uint64_t stmt_h, int32_t col) {
    if (!stmt_h) return 5;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    return sqlite3_column_type(stmt, col);
}

int64_t kboot_sqlite_col_int(uint64_t stmt_h, int32_t col) {
    if (!stmt_h) return 0;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    return (int64_t)sqlite3_column_int64(stmt, col);
}

double kboot_sqlite_col_real(uint64_t stmt_h, int32_t col) {
    if (!stmt_h) return 0.0;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    return sqlite3_column_double(stmt, col);
}

int32_t kboot_sqlite_col_text(uint64_t stmt_h, int32_t col, k_rref out) {
    if (!stmt_h) return 0;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    if (sqlite3_column_type(stmt, col) == SQLITE_NULL) return 0;
    const unsigned char *txt = sqlite3_column_text(stmt, col);
    int len = sqlite3_column_bytes(stmt, col);
    if (txt && len > 0) k_bld_append(out, txt, (int64_t)len);
    return len;
}

int32_t kboot_sqlite_col_name(uint64_t stmt_h, int32_t col, k_rref out) {
    if (!stmt_h) return 0;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    const char *name = sqlite3_column_name(stmt, col);
    if (!name) return 0;
    int64_t len = (int64_t)strlen(name);
    k_bld_append(out, name, len);
    return (int32_t)len;
}

/* Single-FFI-call JSON row writer: eliminates per-column FFI + temporary K buffer overhead. */
static void append_json_escaped(k_rref out, const unsigned char *s, int len) {
    static const char hex[] = "0123456789abcdef";
    k_bld_append(out, "\"", 1);
    int chunk_start = 0;
    for (int i = 0; i < len; i++) {
        unsigned char c = s[i];
        if (c == '"' || c == '\\' || c < 0x20) {
            if (i > chunk_start) {
                k_bld_append(out, s + chunk_start, (int64_t)(i - chunk_start));
            }
            if (c == '"') k_bld_append(out, "\\\"", 2);
            else if (c == '\\') k_bld_append(out, "\\\\", 2);
            else if (c == '\b') k_bld_append(out, "\\b", 2);
            else if (c == '\f') k_bld_append(out, "\\f", 2);
            else if (c == '\n') k_bld_append(out, "\\n", 2);
            else if (c == '\r') k_bld_append(out, "\\r", 2);
            else if (c == '\t') k_bld_append(out, "\\t", 2);
            else {
                char u[6] = { '\\', 'u', '0', '0', hex[c >> 4], hex[c & 0x0F] };
                k_bld_append(out, u, 6);
            }
            chunk_start = i + 1;
        }
    }
    if (len > chunk_start) {
        k_bld_append(out, s + chunk_start, (int64_t)(len - chunk_start));
    }
    k_bld_append(out, "\"", 1);
}

void kboot_sqlite_row_json(uint64_t stmt_h, k_rref out) {
    if (!stmt_h) {
        k_bld_append(out, "{}", 2);
        return;
    }
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    int ncols = sqlite3_column_count(stmt);
    k_bld_append(out, "{", 1);
    char numbuf[64];
    for (int c = 0; c < ncols; c++) {
        if (c > 0) k_bld_append(out, ",", 1);
        const char *name = sqlite3_column_name(stmt, c);
        if (!name) name = "";
        append_json_escaped(out, (const unsigned char *)name, (int)strlen(name));
        k_bld_append(out, ":", 1);
        int ct = sqlite3_column_type(stmt, c);
        if (ct == SQLITE_NULL) {
            k_bld_append(out, "null", 4);
        } else if (ct == SQLITE_INTEGER) {
            int n = snprintf(numbuf, sizeof(numbuf), "%lld", (long long)sqlite3_column_int64(stmt, c));
            if (n > 0) k_bld_append(out, numbuf, (int64_t)n);
        } else if (ct == SQLITE_FLOAT) {
            int n = snprintf(numbuf, sizeof(numbuf), "%.17g", sqlite3_column_double(stmt, c));
            if (n > 0) k_bld_append(out, numbuf, (int64_t)n);
        } else {
            const unsigned char *txt = sqlite3_column_text(stmt, c);
            int tlen = sqlite3_column_bytes(stmt, c);
            append_json_escaped(out, txt ? txt : (const unsigned char *)"", tlen > 0 ? tlen : 0);
        }
    }
    k_bld_append(out, "}", 1);
}

int32_t kboot_sqlite_reset(uint64_t stmt_h) {
    if (!stmt_h) return -1;
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    sqlite3_clear_bindings(stmt);
    return sqlite3_reset(stmt);
}

void kboot_sqlite_finalize(uint64_t stmt_h) {
    if (!stmt_h) return;
    KbootStmtHandle *h = (KbootStmtHandle *)(uintptr_t)stmt_h;
    if (h->cache_slot >= 0) {
        sqlite3_reset(h->stmt);
        sqlite3_clear_bindings(h->stmt);
        h->in_use = 0;
        return;
    }
    if (h->stmt) sqlite3_finalize(h->stmt);
    free(h);
}

int64_t kboot_sqlite_changes(uint64_t handle) {
    if (!handle) return 0;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    return (int64_t)sqlite3_changes(conn->db);
}

int32_t kboot_sqlite_errmsg(uint64_t handle, k_rref out) {
    if (!handle) return 0;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    const char *msg = sqlite3_errmsg(conn->db);
    if (!msg) return 0;
    int64_t len = (int64_t)strlen(msg);
    k_bld_append(out, msg, len);
    return (int32_t)len;
}

int64_t kboot_sqlite_cache_hits(uint64_t handle) {
    if (!handle) return 0;
    return ((KbootSqliteConn *)(uintptr_t)handle)->cache_hits;
}

int64_t kboot_sqlite_cache_misses(uint64_t handle) {
    if (!handle) return 0;
    return ((KbootSqliteConn *)(uintptr_t)handle)->cache_misses;
}
