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
#define KBOOT_STMT_HASH_CAP 128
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
    sqlite3_stmt *stmt_begin_imm;
    sqlite3_stmt *stmt_commit;
    sqlite3_stmt *stmt_rollback;
    sqlite3_stmt *stmt_cache_put;
    sqlite3_stmt *stmt_cache_get;
    sqlite3_stmt *stmt_lock_sel;
    sqlite3_stmt *stmt_lock_steal;
    sqlite3_stmt *stmt_lock_ins;
    sqlite3_stmt *stmt_lock_rel;
    sqlite3_stmt *stmt_job_enq;
    sqlite3_stmt *stmt_job_sel;
    sqlite3_stmt *stmt_job_claim;
    sqlite3_stmt *stmt_job_ack;
    int32_t mru_slot;
    int8_t hash_table[KBOOT_STMT_HASH_CAP]; /* -1 = empty, >=0 = slot index */
    KbootStmtHandle slots[KBOOT_STMT_CACHE_CAP];
};

static void rebuild_stmt_hash_table(KbootSqliteConn *conn) {
    memset(conn->hash_table, -1, sizeof(conn->hash_table));
    for (int i = 0; i < KBOOT_STMT_CACHE_CAP; i++) {
        if (!conn->slots[i].stmt) continue;
        uint32_t p = (uint32_t)(conn->slots[i].hash & (KBOOT_STMT_HASH_CAP - 1));
        while (conn->hash_table[p] >= 0) p = (p + 1u) & (KBOOT_STMT_HASH_CAP - 1);
        conn->hash_table[p] = (int8_t)i;
    }
}

/* Fast 64-bit word-at-a-time hash (8x fewer loop iterations than byte FNV-1a). */
static uint64_t fnv1a_64(const uint8_t *data, int64_t len) {
    uint64_t h = 14695981039346656037ULL ^ (uint64_t)len;
    if (!data || len <= 0) return h;
    int64_t i = 0;
    while (i + 8 <= len) {
        uint64_t w;
        memcpy(&w, data + i, 8);
        h ^= w;
        h *= 0x9e3779b97f4a7c15ULL;
        h ^= h >> 33;
        i += 8;
    }
    while (i < len) {
        h ^= (uint64_t)data[i++];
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
    if (conn->stmt_cache_put) { sqlite3_finalize(conn->stmt_cache_put); conn->stmt_cache_put = NULL; }
    if (conn->stmt_cache_get) { sqlite3_finalize(conn->stmt_cache_get); conn->stmt_cache_get = NULL; }
    if (conn->stmt_lock_sel) { sqlite3_finalize(conn->stmt_lock_sel); conn->stmt_lock_sel = NULL; }
    if (conn->stmt_lock_steal) { sqlite3_finalize(conn->stmt_lock_steal); conn->stmt_lock_steal = NULL; }
    if (conn->stmt_lock_ins) { sqlite3_finalize(conn->stmt_lock_ins); conn->stmt_lock_ins = NULL; }
    if (conn->stmt_lock_rel) { sqlite3_finalize(conn->stmt_lock_rel); conn->stmt_lock_rel = NULL; }
    if (conn->stmt_job_enq) { sqlite3_finalize(conn->stmt_job_enq); conn->stmt_job_enq = NULL; }
    if (conn->stmt_job_sel) { sqlite3_finalize(conn->stmt_job_sel); conn->stmt_job_sel = NULL; }
    if (conn->stmt_job_claim) { sqlite3_finalize(conn->stmt_job_claim); conn->stmt_job_claim = NULL; }
    if (conn->stmt_job_ack) { sqlite3_finalize(conn->stmt_job_ack); conn->stmt_job_ack = NULL; }
    conn->mru_slot = -1;
    for (int i = 0; i < KBOOT_STMT_CACHE_CAP; i++) {
        KbootStmtHandle *s = &conn->slots[i];
        if (s->stmt && !s->in_use) {
            sqlite3_finalize(s->stmt);
            free(s->sql);
            memset(s, 0, sizeof(*s));
            s->cache_slot = i;
        }
    }
    rebuild_stmt_hash_table(conn);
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
    int is_mem = (strcmp(cpath, ":memory:") == 0);
    sqlite3 *db = NULL;
    /* Share-nothing per-thread/per-process connection: NOMUTEX eliminates per-step SQLite mutex overhead (matching rusqlite). */
    int rc = sqlite3_open_v2(
        cpath, &db,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_NOMUTEX,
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
    if (is_mem) {
        sqlite3_exec(db, "PRAGMA foreign_keys=ON; PRAGMA temp_store=MEMORY;", NULL, NULL, NULL);
    } else {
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
    }

    KbootSqliteConn *conn = (KbootSqliteConn *)calloc(1, sizeof(KbootSqliteConn));
    if (!conn) {
        sqlite3_close(db);
        const char *m = "out of memory";
        k_bld_append(err_out, m, (int64_t)strlen(m));
        return 0;
    }
    conn->db = db;
    conn->mru_slot = -1;
    memset(conn->hash_table, -1, sizeof(conn->hash_table));
    sqlite3_prepare_v2(db, "BEGIN IMMEDIATE;", -1, &conn->stmt_begin_imm, NULL);
    sqlite3_prepare_v2(db, "COMMIT;", -1, &conn->stmt_commit, NULL);
    sqlite3_prepare_v2(db, "ROLLBACK;", -1, &conn->stmt_rollback, NULL);
    for (int i = 0; i < KBOOT_STMT_CACHE_CAP; i++) {
        conn->slots[i].cache_slot = i;
        conn->slots[i].conn = conn;
    }
    return (uint64_t)(uintptr_t)conn;
}

void kboot_sqlite_close(uint64_t handle) {
    if (!handle) return;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    if (conn->stmt_begin_imm) sqlite3_finalize(conn->stmt_begin_imm);
    if (conn->stmt_commit) sqlite3_finalize(conn->stmt_commit);
    if (conn->stmt_rollback) sqlite3_finalize(conn->stmt_rollback);
    if (conn->stmt_cache_put) sqlite3_finalize(conn->stmt_cache_put);
    if (conn->stmt_cache_get) sqlite3_finalize(conn->stmt_cache_get);
    if (conn->stmt_lock_sel) sqlite3_finalize(conn->stmt_lock_sel);
    if (conn->stmt_lock_steal) sqlite3_finalize(conn->stmt_lock_steal);
    if (conn->stmt_lock_ins) sqlite3_finalize(conn->stmt_lock_ins);
    if (conn->stmt_lock_rel) sqlite3_finalize(conn->stmt_lock_rel);
    if (conn->stmt_job_enq) sqlite3_finalize(conn->stmt_job_enq);
    if (conn->stmt_job_sel) sqlite3_finalize(conn->stmt_job_sel);
    if (conn->stmt_job_claim) sqlite3_finalize(conn->stmt_job_claim);
    if (conn->stmt_job_ack) sqlite3_finalize(conn->stmt_job_ack);
    for (int i = 0; i < KBOOT_STMT_CACHE_CAP; i++) {
        KbootStmtHandle *s = &conn->slots[i];
        if (s->stmt) sqlite3_finalize(s->stmt);
        if (s->sql) free(s->sql);
    }
    if (conn->db) sqlite3_close_v2(conn->db);
    free(conn);
}

static int32_t exec_cached_tx_stmt(KbootSqliteConn *conn, sqlite3_stmt *stmt, k_rref err_out) {
    int rc = sqlite3_step(stmt);
    sqlite3_reset(stmt);
    if (rc == SQLITE_DONE || rc == SQLITE_OK) return 0;
    const char *msg = sqlite3_errmsg(conn->db);
    if (msg) k_bld_append(err_out, msg, (int64_t)strlen(msg));
    return rc;
}

int32_t kboot_sqlite_exec(uint64_t handle, k_sl_u8 sql, k_rref err_out) {
    if (!handle) return -1;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    /* Fast path for cached transaction control statements (zero SQL reparse/malloc!) */
    if (sql.data) {
        if (sql.len == 16 && conn->stmt_begin_imm && memcmp(sql.data, "BEGIN IMMEDIATE;", 16) == 0) {
            return exec_cached_tx_stmt(conn, conn->stmt_begin_imm, err_out);
        }
        if (sql.len == 7 && conn->stmt_commit && memcmp(sql.data, "COMMIT;", 7) == 0) {
            return exec_cached_tx_stmt(conn, conn->stmt_commit, err_out);
        }
        if (sql.len == 9 && conn->stmt_rollback && memcmp(sql.data, "ROLLBACK;", 9) == 0) {
            return exec_cached_tx_stmt(conn, conn->stmt_rollback, err_out);
        }
    }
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

static uint64_t sqlite_prepare_core(uint64_t handle, k_sl_u8 sql, k_rref *err_out) {
    if (!handle || sql.len < 0) return 0;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;

    /* 0. 1-slot MRU fast path (0 hash ops when same SQL repeats, e.g. HTTP DB endpoint) */
    if (conn->mru_slot >= 0 && sql.len > 0 && sql.data) {
        KbootStmtHandle *ms = &conn->slots[conn->mru_slot];
        if (ms->stmt && !ms->in_use && ms->sql_len == (int32_t)sql.len &&
            memcmp(ms->sql, sql.data, (size_t)sql.len) == 0) {
            ms->in_use = 1;
            ms->last_used = ++conn->tick;
            conn->cache_hits++;
            return (uint64_t)(uintptr_t)ms;
        }
    }

    uint64_t h = fnv1a_64(sql.data, sql.len);

    /* 1. O(1) open-addressed hash table lookup for idle compiled statement */
    if (sql.len > 0 && sql.len <= KBOOT_STMT_MAX_CACHE_SQL && sql.data) {
        uint32_t p = (uint32_t)(h & (KBOOT_STMT_HASH_CAP - 1));
        for (int probe = 0; probe < KBOOT_STMT_HASH_CAP; probe++) {
            int8_t idx = conn->hash_table[p];
            if (idx < 0) break;
            KbootStmtHandle *s = &conn->slots[idx];
            if (s->stmt && !s->in_use && s->hash == h && s->sql_len == (int32_t)sql.len &&
                memcmp(s->sql, sql.data, (size_t)sql.len) == 0) {
                s->in_use = 1;
                s->last_used = ++conn->tick;
                conn->mru_slot = idx;
                conn->cache_hits++;
                return (uint64_t)(uintptr_t)s;
            }
            p = (p + 1u) & (KBOOT_STMT_HASH_CAP - 1);
        }
    }

    conn->cache_misses++;
    sqlite3_stmt *stmt = NULL;
    const char *ptr = sql.data ? (const char *)sql.data : "";
    int rc = sqlite3_prepare_v2(conn->db, ptr, (int)sql.len, &stmt, NULL);
    if (rc != SQLITE_OK || !stmt) {
        const char *msg = sqlite3_errmsg(conn->db);
        if (msg && err_out) k_bld_append(*err_out, msg, (int64_t)strlen(msg));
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
                conn->mru_slot = victim;
                rebuild_stmt_hash_table(conn);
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

uint64_t kboot_sqlite_prepare(uint64_t handle, k_sl_u8 sql, k_rref err_out) {
    return sqlite_prepare_core(handle, sql, &err_out);
}

/* Zero-DomainError hot-path prepare (returns 0 on error, skips err_out builder completely). */
uint64_t kboot_sqlite_prepare_fast(uint64_t handle, k_sl_u8 sql) {
    return sqlite_prepare_core(handle, sql, NULL);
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

/* Single-FFI-call buffered JSON row writer (zero snprintf, single k_bld_append on fast path). */
static inline int buf_append_i64(char *dst, int64_t v) {
    if (v == 0) { dst[0] = '0'; return 1; }
    char tmp[24];
    int n = 0;
    uint64_t u;
    int neg = 0;
    if (v < 0) { neg = 1; u = (uint64_t)(-(v + 1)) + 1ULL; }
    else { u = (uint64_t)v; }
    while (u > 0) {
        tmp[n++] = (char)('0' + (u % 10ULL));
        u /= 10ULL;
    }
    int pos = 0;
    if (neg) dst[pos++] = '-';
    while (n > 0) dst[pos++] = tmp[--n];
    return pos;
}

static int buf_append_json_str(char *dst, size_t cap, size_t *pos_io, const unsigned char *s, int len) {
    static const char hex[] = "0123456789abcdef";
    size_t pos = *pos_io;
    if (pos + (size_t)len * 6 + 2 >= cap) return 0;
    dst[pos++] = '"';
    for (int i = 0; i < len; i++) {
        unsigned char c = s[i];
        if (c >= 0x20 && c != '"' && c != '\\') {
            dst[pos++] = (char)c;
        } else if (c == '"') { dst[pos++] = '\\'; dst[pos++] = '"'; }
        else if (c == '\\') { dst[pos++] = '\\'; dst[pos++] = '\\'; }
        else if (c == '\b') { dst[pos++] = '\\'; dst[pos++] = 'b'; }
        else if (c == '\f') { dst[pos++] = '\\'; dst[pos++] = 'f'; }
        else if (c == '\n') { dst[pos++] = '\\'; dst[pos++] = 'n'; }
        else if (c == '\r') { dst[pos++] = '\\'; dst[pos++] = 'r'; }
        else if (c == '\t') { dst[pos++] = '\\'; dst[pos++] = 't'; }
        else {
            dst[pos++] = '\\'; dst[pos++] = 'u'; dst[pos++] = '0'; dst[pos++] = '0';
            dst[pos++] = hex[c >> 4]; dst[pos++] = hex[c & 0x0F];
        }
    }
    dst[pos++] = '"';
    *pos_io = pos;
    return 1;
}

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

    /* Fast path: assemble complete JSON row in 2KB stack buffer (1 k_bld_append, zero snprintf on ints!) */
    char sbuf[2048];
    size_t pos = 0;
    sbuf[pos++] = '{';
    int ok_fast = 1;
    for (int c = 0; c < ncols; c++) {
        if (c > 0) {
            if (pos + 2 >= sizeof(sbuf)) { ok_fast = 0; break; }
            sbuf[pos++] = ',';
        }
        const char *name = sqlite3_column_name(stmt, c);
        if (!name) name = "";
        if (!buf_append_json_str(sbuf, sizeof(sbuf), &pos, (const unsigned char *)name, (int)strlen(name))) {
            ok_fast = 0; break;
        }
        if (pos + 32 >= sizeof(sbuf)) { ok_fast = 0; break; }
        sbuf[pos++] = ':';
        int ct = sqlite3_column_type(stmt, c);
        if (ct == SQLITE_NULL) {
            memcpy(sbuf + pos, "null", 4); pos += 4;
        } else if (ct == SQLITE_INTEGER) {
            pos += (size_t)buf_append_i64(sbuf + pos, (int64_t)sqlite3_column_int64(stmt, c));
        } else if (ct == SQLITE_FLOAT) {
            int n = snprintf(sbuf + pos, sizeof(sbuf) - pos - 2, "%.17g", sqlite3_column_double(stmt, c));
            if (n <= 0 || pos + (size_t)n + 2 >= sizeof(sbuf)) { ok_fast = 0; break; }
            pos += (size_t)n;
        } else {
            const unsigned char *txt = sqlite3_column_text(stmt, c);
            int tlen = sqlite3_column_bytes(stmt, c);
            if (!buf_append_json_str(sbuf, sizeof(sbuf), &pos,
                                     txt ? txt : (const unsigned char *)"", tlen > 0 ? tlen : 0)) {
                ok_fast = 0; break;
            }
        }
    }
    if (ok_fast && pos + 1 < sizeof(sbuf)) {
        sbuf[pos++] = '}';
        k_bld_append(out, sbuf, (int64_t)pos);
        return;
    }

    /* Fallback for wide rows >2KB */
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
            int n = buf_append_i64(numbuf, (int64_t)sqlite3_column_int64(stmt, c));
            k_bld_append(out, numbuf, (int64_t)n);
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

/* Single-FFI-call batched JSON array serializer for multi-row SELECTs.
 * Pre-formats column keys once, steps all rows into a 16KB stack chunk buffer,
 * and flushes via k_bld_append with zero per-row FFI or column-name overhead. */
int64_t kboot_sqlite_rows_json(uint64_t stmt_h, k_rref out) {
    if (!stmt_h) {
        k_bld_append(out, "[]", 2);
        return 0;
    }
    sqlite3_stmt *stmt = ((KbootStmtHandle *)(uintptr_t)stmt_h)->stmt;
    int ncols = sqlite3_column_count(stmt);
    if (ncols <= 0 || ncols > 32) {
        k_bld_append(out, "[", 1);
        int64_t n = 0;
        while (sqlite3_step(stmt) == SQLITE_ROW) {
            if (n > 0) k_bld_append(out, ",", 1);
            kboot_sqlite_row_json(stmt_h, out);
            n++;
        }
        k_bld_append(out, "]", 1);
        return n;
    }

    /* Pre-escape column prefixes once: `{"col0":` / `,"col1":` ... */
    char key_arena[2048];
    size_t key_off[32];
    size_t key_len[32];
    size_t kpos = 0;
    int keys_ok = 1;
    for (int c = 0; c < ncols; c++) {
        key_off[c] = kpos;
        if (kpos + 4 >= sizeof(key_arena)) { keys_ok = 0; break; }
        key_arena[kpos++] = (c == 0) ? '{' : ',';
        const char *name = sqlite3_column_name(stmt, c);
        if (!name) name = "";
        if (!buf_append_json_str(key_arena, sizeof(key_arena), &kpos, (const unsigned char *)name, (int)strlen(name))) {
            keys_ok = 0; break;
        }
        if (kpos + 2 >= sizeof(key_arena)) { keys_ok = 0; break; }
        key_arena[kpos++] = ':';
        key_len[c] = kpos - key_off[c];
    }
    if (!keys_ok) {
        k_bld_append(out, "[", 1);
        int64_t n = 0;
        while (sqlite3_step(stmt) == SQLITE_ROW) {
            if (n > 0) k_bld_append(out, ",", 1);
            kboot_sqlite_row_json(stmt_h, out);
            n++;
        }
        k_bld_append(out, "]", 1);
        return n;
    }

    char buf[16384];
    size_t pos = 0;
    buf[pos++] = '[';
    int64_t rows = 0;

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        if (pos > sizeof(buf) - 1024) {
            k_bld_append(out, buf, (int64_t)pos);
            pos = 0;
        }
        if (rows > 0) buf[pos++] = ',';
        for (int c = 0; c < ncols; c++) {
            size_t kl = key_len[c];
            if (pos + kl + 64 >= sizeof(buf)) {
                k_bld_append(out, buf, (int64_t)pos);
                pos = 0;
            }
            memcpy(buf + pos, key_arena + key_off[c], kl);
            pos += kl;
            int ct = sqlite3_column_type(stmt, c);
            if (ct == SQLITE_INTEGER) {
                pos += (size_t)buf_append_i64(buf + pos, (int64_t)sqlite3_column_int64(stmt, c));
            } else if (ct == SQLITE_TEXT || ct == SQLITE_BLOB) {
                const unsigned char *txt = sqlite3_column_text(stmt, c);
                int tlen = sqlite3_column_bytes(stmt, c);
                if (!buf_append_json_str(buf, sizeof(buf), &pos, txt ? txt : (const unsigned char *)"", tlen > 0 ? tlen : 0)) {
                    if (pos > 0) { k_bld_append(out, buf, (int64_t)pos); pos = 0; }
                    append_json_escaped(out, txt ? txt : (const unsigned char *)"", tlen > 0 ? tlen : 0);
                }
            } else if (ct == SQLITE_NULL) {
                memcpy(buf + pos, "null", 4);
                pos += 4;
            } else {
                int n = snprintf(buf + pos, sizeof(buf) - pos - 2, "%.17g", sqlite3_column_double(stmt, c));
                if (n > 0) pos += (size_t)n;
            }
        }
        buf[pos++] = '}';
        rows++;
    }
    buf[pos++] = ']';
    k_bld_append(out, buf, (int64_t)pos);
    return rows;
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

/* Single-FFI-call fast paths for built-in `_kboot_cache` and `_kboot_locks` (SQLITE_STATIC, zero malloc!) */
int32_t kboot_sqlite_cache_put_fast(uint64_t handle, k_sl_u8 key, k_sl_u8 val, int64_t exp_ms) {
    if (!handle) return -1;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    if (!conn->stmt_cache_put) {
        if (sqlite3_prepare_v2(conn->db,
            "INSERT INTO _kboot_cache (key, value, expires_at_ms) VALUES (?, ?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value, expires_at_ms = excluded.expires_at_ms",
            -1, &conn->stmt_cache_put, NULL) != SQLITE_OK) return -1;
    }
    sqlite3_stmt *s = conn->stmt_cache_put;
    sqlite3_bind_text(s, 1, key.data ? (const char *)key.data : "", (int)key.len, SQLITE_STATIC);
    sqlite3_bind_text(s, 2, val.data ? (const char *)val.data : "", (int)val.len, SQLITE_STATIC);
    sqlite3_bind_int64(s, 3, (sqlite3_int64)exp_ms);
    int rc = sqlite3_step(s);
    sqlite3_reset(s);
    return (rc == SQLITE_DONE) ? 0 : rc;
}

int32_t kboot_sqlite_cache_get_fast(uint64_t handle, k_sl_u8 key, int64_t now_ms, k_rref val_out) {
    if (!handle) return 0;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    if (!conn->stmt_cache_get) {
        if (sqlite3_prepare_v2(conn->db,
            "SELECT value FROM _kboot_cache WHERE key = ? AND (expires_at_ms = 0 OR expires_at_ms > ?) LIMIT 1",
            -1, &conn->stmt_cache_get, NULL) != SQLITE_OK) return 0;
    }
    sqlite3_stmt *s = conn->stmt_cache_get;
    sqlite3_bind_text(s, 1, key.data ? (const char *)key.data : "", (int)key.len, SQLITE_STATIC);
    sqlite3_bind_int64(s, 2, (sqlite3_int64)now_ms);
    int hit = 0;
    if (sqlite3_step(s) == SQLITE_ROW) {
        const unsigned char *txt = sqlite3_column_text(s, 0);
        int tlen = sqlite3_column_bytes(s, 0);
        if (txt && tlen > 0) k_bld_append(val_out, txt, (int64_t)tlen);
        hit = 1;
    }
    sqlite3_reset(s);
    return hit;
}

/* Returns acquired lease_epoch (>= 1) on success, 0 if held by another active owner, -1 on error.
 * Uses WITHOUT ROWID single B-tree + atomic CAS UPDATE (no RETURNING temp B-tree, no explicit BEGIN/COMMIT). */
int64_t kboot_sqlite_lock_acquire_fast(uint64_t handle, k_sl_u8 name, k_sl_u8 tok,
                                       int64_t exp_ms, int64_t now_ms) {
    if (!handle) return -1;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    if (!conn->stmt_lock_sel) {
        if (sqlite3_prepare_v2(conn->db,
            "SELECT lease_epoch, expires_at_ms FROM _kboot_locks WHERE name = ?",
            -1, &conn->stmt_lock_sel, NULL) != SQLITE_OK) return -1;
    }
    sqlite3_stmt *sel = conn->stmt_lock_sel;
    sqlite3_bind_text(sel, 1, name.data ? (const char *)name.data : "", (int)name.len, SQLITE_STATIC);
    int exists = 0;
    int64_t cur_ep = 0, cur_exp = 0;
    if (sqlite3_step(sel) == SQLITE_ROW) {
        exists = 1;
        cur_ep = (int64_t)sqlite3_column_int64(sel, 0);
        cur_exp = (int64_t)sqlite3_column_int64(sel, 1);
    }
    sqlite3_reset(sel);

    if (exists) {
        if (cur_exp > now_ms) return 0;
        if (!conn->stmt_lock_steal) {
            if (sqlite3_prepare_v2(conn->db,
                "UPDATE _kboot_locks SET owner_token = ?, lease_epoch = ?, expires_at_ms = ? "
                "WHERE name = ? AND lease_epoch = ? AND expires_at_ms <= ?",
                -1, &conn->stmt_lock_steal, NULL) != SQLITE_OK) return -1;
        }
        int64_t next_ep = cur_ep + 1;
        sqlite3_stmt *u = conn->stmt_lock_steal;
        sqlite3_bind_text(u, 1, tok.data ? (const char *)tok.data : "", (int)tok.len, SQLITE_STATIC);
        sqlite3_bind_int64(u, 2, (sqlite3_int64)next_ep);
        sqlite3_bind_int64(u, 3, (sqlite3_int64)exp_ms);
        sqlite3_bind_text(u, 4, name.data ? (const char *)name.data : "", (int)name.len, SQLITE_STATIC);
        sqlite3_bind_int64(u, 5, (sqlite3_int64)cur_ep);
        sqlite3_bind_int64(u, 6, (sqlite3_int64)now_ms);
        sqlite3_step(u);
        sqlite3_reset(u);
        return (sqlite3_changes(conn->db) > 0) ? next_ep : 0;
    }

    if (!conn->stmt_lock_ins) {
        if (sqlite3_prepare_v2(conn->db,
            "INSERT OR IGNORE INTO _kboot_locks (name, owner_token, lease_epoch, expires_at_ms) VALUES (?, ?, 1, ?)",
            -1, &conn->stmt_lock_ins, NULL) != SQLITE_OK) return -1;
    }
    sqlite3_stmt *ins = conn->stmt_lock_ins;
    sqlite3_bind_text(ins, 1, name.data ? (const char *)name.data : "", (int)name.len, SQLITE_STATIC);
    sqlite3_bind_text(ins, 2, tok.data ? (const char *)tok.data : "", (int)tok.len, SQLITE_STATIC);
    sqlite3_bind_int64(ins, 3, (sqlite3_int64)exp_ms);
    sqlite3_step(ins);
    sqlite3_reset(ins);
    return (sqlite3_changes(conn->db) > 0) ? 1 : 0;
}

int32_t kboot_sqlite_lock_release_fast(uint64_t handle, k_sl_u8 name, k_sl_u8 tok, int64_t epoch) {
    if (!handle) return 0;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    if (!conn->stmt_lock_rel) {
        if (sqlite3_prepare_v2(conn->db,
            "UPDATE _kboot_locks SET owner_token = '', expires_at_ms = 0 "
            "WHERE name = ? AND owner_token = ? AND lease_epoch = ?",
            -1, &conn->stmt_lock_rel, NULL) != SQLITE_OK) return 0;
    }
    sqlite3_stmt *s = conn->stmt_lock_rel;
    sqlite3_bind_text(s, 1, name.data ? (const char *)name.data : "", (int)name.len, SQLITE_STATIC);
    sqlite3_bind_text(s, 2, tok.data ? (const char *)tok.data : "", (int)tok.len, SQLITE_STATIC);
    sqlite3_bind_int64(s, 3, (sqlite3_int64)epoch);
    sqlite3_step(s);
    sqlite3_reset(s);
    return (sqlite3_changes(conn->db) > 0) ? 1 : 0;
}

/* Single-FFI-call SQLITE_STATIC durable job queue kernels (100% JobQueueLease.tla equivalent). */
int32_t kboot_sqlite_job_enqueue_fast(uint64_t handle, k_sl_u8 id, k_sl_u8 queue, k_sl_u8 job_name,
                                      k_sl_u8 payload, int64_t max_retries, k_sl_u8 batch_id,
                                      int64_t avail_ms, int64_t now_ms) {
    if (!handle) return -1;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    if (!conn->stmt_job_enq) {
        if (sqlite3_prepare_v2(conn->db,
            "INSERT INTO _kboot_jobs "
            "(id, queue, job_name, payload_json, status, attempts, max_retries, batch_id, available_at_ms, created_at_ms) "
            "VALUES (?, ?, ?, ?, 'pending', 0, ?, ?, ?, ?)",
            -1, &conn->stmt_job_enq, NULL) != SQLITE_OK) return -1;
    }
    sqlite3_stmt *s = conn->stmt_job_enq;
    sqlite3_bind_text(s, 1, id.data ? (const char *)id.data : "", (int)id.len, SQLITE_STATIC);
    sqlite3_bind_text(s, 2, queue.data ? (const char *)queue.data : "", (int)queue.len, SQLITE_STATIC);
    sqlite3_bind_text(s, 3, job_name.data ? (const char *)job_name.data : "", (int)job_name.len, SQLITE_STATIC);
    sqlite3_bind_text(s, 4, payload.data ? (const char *)payload.data : "", (int)payload.len, SQLITE_STATIC);
    sqlite3_bind_int64(s, 5, (sqlite3_int64)max_retries);
    sqlite3_bind_text(s, 6, batch_id.data ? (const char *)batch_id.data : "", (int)batch_id.len, SQLITE_STATIC);
    sqlite3_bind_int64(s, 7, (sqlite3_int64)avail_ms);
    sqlite3_bind_int64(s, 8, (sqlite3_int64)now_ms);
    int rc = sqlite3_step(s);
    sqlite3_reset(s);
    return (rc == SQLITE_DONE) ? 0 : rc;
}

/* Returns: 1 = claimed (meta_out[0]=attempts, [1]=max_retries, [2]=lease_epoch), 0 = empty, -1 = error.
 * Uses single atomic SQLite UPDATE ... RETURNING (1 write-locked statement, zero BEGIN/COMMIT overhead). */
int32_t kboot_sqlite_job_claim_fast(uint64_t handle, k_sl_u8 queue, int64_t now_ms, int64_t lease_ms,
                                    int64_t *meta_out, k_rref id_out, k_rref name_out,
                                    k_rref pay_out, k_rref bat_out, k_rref chn_out) {
    if (!handle || !meta_out) return -1;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    if (!conn->stmt_job_claim) {
        if (sqlite3_prepare_v2(conn->db,
            "UPDATE _kboot_jobs "
            "SET status = 'running', attempts = attempts + 1, lease_epoch = lease_epoch + 1, "
            "reserved_at_ms = ?, lease_expires_at_ms = ? "
            "WHERE id = ("
            "  SELECT id FROM _kboot_jobs "
            "  WHERE queue = ? AND status = 'pending' AND available_at_ms <= ? "
            "  ORDER BY available_at_ms ASC, created_at_ms ASC LIMIT 1"
            ") AND status = 'pending' "
            "RETURNING id, job_name, payload_json, attempts, max_retries, lease_epoch, batch_id, chain_next_id",
            -1, &conn->stmt_job_claim, NULL) != SQLITE_OK) return -1;
    }
    int64_t eff_lease = (lease_ms > 0) ? lease_ms : 30000;
    sqlite3_stmt *u = conn->stmt_job_claim;
    sqlite3_bind_int64(u, 1, (sqlite3_int64)now_ms);
    sqlite3_bind_int64(u, 2, (sqlite3_int64)(now_ms + eff_lease));
    sqlite3_bind_text(u, 3, queue.data ? (const char *)queue.data : "", (int)queue.len, SQLITE_STATIC);
    sqlite3_bind_int64(u, 4, (sqlite3_int64)now_ms);

    int rc = sqlite3_step(u);
    if (rc != SQLITE_ROW) {
        sqlite3_reset(u);
        return (rc == SQLITE_DONE) ? 0 : -1;
    }

    const unsigned char *id_p = sqlite3_column_text(u, 0); int id_len = sqlite3_column_bytes(u, 0);
    const unsigned char *nm_p = sqlite3_column_text(u, 1); int nm_len = sqlite3_column_bytes(u, 1);
    const unsigned char *py_p = sqlite3_column_text(u, 2); int py_len = sqlite3_column_bytes(u, 2);
    meta_out[0] = (int64_t)sqlite3_column_int64(u, 3);
    meta_out[1] = (int64_t)sqlite3_column_int64(u, 4);
    meta_out[2] = (int64_t)sqlite3_column_int64(u, 5);
    const unsigned char *bt_p = sqlite3_column_text(u, 6); int bt_len = sqlite3_column_bytes(u, 6);
    const unsigned char *ch_p = sqlite3_column_text(u, 7); int ch_len = sqlite3_column_bytes(u, 7);

    if (id_p && id_len > 0) k_bld_append(id_out, id_p, (int64_t)id_len);
    if (nm_p && nm_len > 0) k_bld_append(name_out, nm_p, (int64_t)nm_len);
    if (py_p && py_len > 0) k_bld_append(pay_out, py_p, (int64_t)py_len);
    if (bt_p && bt_len > 0) k_bld_append(bat_out, bt_p, (int64_t)bt_len);
    if (ch_p && ch_len > 0) k_bld_append(chn_out, ch_p, (int64_t)ch_len);

    sqlite3_reset(u);
    return 1;
}

int32_t kboot_sqlite_job_complete_fast(uint64_t handle, k_sl_u8 id, int64_t lease_epoch, int64_t now_ms) {
    if (!handle) return 0;
    KbootSqliteConn *conn = (KbootSqliteConn *)(uintptr_t)handle;
    if (!conn->stmt_job_ack) {
        if (sqlite3_prepare_v2(conn->db,
            "UPDATE _kboot_jobs SET status = 'completed', completed_at_ms = ?, lease_expires_at_ms = 0 "
            "WHERE id = ? AND status = 'running' AND lease_epoch = ?",
            -1, &conn->stmt_job_ack, NULL) != SQLITE_OK) return -1;
    }
    sqlite3_stmt *s = conn->stmt_job_ack;
    sqlite3_bind_int64(s, 1, (sqlite3_int64)now_ms);
    sqlite3_bind_text(s, 2, id.data ? (const char *)id.data : "", (int)id.len, SQLITE_STATIC);
    sqlite3_bind_int64(s, 3, (sqlite3_int64)lease_epoch);
    sqlite3_step(s);
    sqlite3_reset(s);
    return (sqlite3_changes(conn->db) > 0) ? 1 : 0;
}

/* Single-FFI MRU-cached scalar text lookup by 1 i64 parameter. Returns 1 if row found, 0 if not, -1 on error. */
int32_t kboot_sqlite_query_text_i64(uint64_t handle, k_sl_u8 sql, int64_t id_param, int32_t col_idx, k_rref out) {
    uint64_t sh = kboot_sqlite_prepare_fast(handle, sql);
    if (!sh) return -1;
    KbootStmtHandle *h = (KbootStmtHandle *)(uintptr_t)sh;
    sqlite3_stmt *stmt = h->stmt;
    sqlite3_bind_int64(stmt, 1, (sqlite3_int64)id_param);
    int rc = sqlite3_step(stmt);
    int32_t found = 0;
    if (rc == SQLITE_ROW) {
        const unsigned char *txt = sqlite3_column_text(stmt, col_idx);
        int len = sqlite3_column_bytes(stmt, col_idx);
        if (txt && len > 0) k_bld_append(out, txt, (int64_t)len);
        found = 1;
    }
    kboot_sqlite_finalize(sh);
    return found;
}

/* Single-FFI MRU-cached primary-key JSON row query (eliminates 4 FFI crossings per SELECT ... WHERE id = ?). */
int32_t kboot_sqlite_query_row_json_i64(uint64_t handle, k_sl_u8 sql, int64_t id_param, k_rref out) {
    uint64_t sh = kboot_sqlite_prepare_fast(handle, sql);
    if (!sh) return -1;
    KbootStmtHandle *h = (KbootStmtHandle *)(uintptr_t)sh;
    sqlite3_stmt *stmt = h->stmt;
    sqlite3_bind_int64(stmt, 1, (sqlite3_int64)id_param);
    int32_t found = 0;
    if (sqlite3_step(stmt) == SQLITE_ROW) {
        kboot_sqlite_row_json(sh, out);
        found = 1;
    }
    kboot_sqlite_finalize(sh);
    return found;
}

/* Single-FFI MRU-cached multi-row JSON array query. Returns row count, or -1 on error. */
int64_t kboot_sqlite_query_rows_json(uint64_t handle, k_sl_u8 sql, k_rref out) {
    uint64_t sh = kboot_sqlite_prepare_fast(handle, sql);
    if (!sh) return -1;
    int64_t n = kboot_sqlite_rows_json(sh, out);
    kboot_sqlite_finalize(sh);
    return n;
}
