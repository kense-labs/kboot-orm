/* Native SQLite3 FFI adapter for kboot_orm (WAL mode, prepared statements, safe slicing). */
#include "klang.h"
#include <sqlite3.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    const uint8_t *data;
    int64_t len;
} k_sl_u8;

static char *dup_cstr(k_sl_u8 s) {
    if (s.len < 0) return NULL;
    char *buf = (char *)malloc((size_t)s.len + 1);
    if (!buf) return NULL;
    if (s.len > 0 && s.data) memcpy(buf, s.data, (size_t)s.len);
    buf[s.len] = '\0';
    return buf;
}

uint64_t kboot_sqlite_open(k_sl_u8 path, k_rref err_out) {
    char *cpath = dup_cstr(path);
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
    free(cpath);
    if (rc != SQLITE_OK || !db) {
        const char *msg = db ? sqlite3_errmsg(db) : "sqlite3_open failed";
        k_bld_append(err_out, msg, (int64_t)strlen(msg));
        if (db) sqlite3_close(db);
        return 0;
    }
    sqlite3_busy_timeout(db, 5000);
    sqlite3_exec(db, "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;", NULL, NULL, NULL);
    return (uint64_t)(uintptr_t)db;
}

void kboot_sqlite_close(uint64_t handle) {
    if (!handle) return;
    sqlite3 *db = (sqlite3 *)(uintptr_t)handle;
    sqlite3_close_v2(db);
}

int32_t kboot_sqlite_exec(uint64_t handle, k_sl_u8 sql, k_rref err_out) {
    if (!handle) return -1;
    sqlite3 *db = (sqlite3 *)(uintptr_t)handle;
    char *csql = dup_cstr(sql);
    if (!csql) return -1;
    char *errmsg = NULL;
    int rc = sqlite3_exec(db, csql, NULL, NULL, &errmsg);
    free(csql);
    if (rc != SQLITE_OK) {
        if (errmsg) {
            k_bld_append(err_out, errmsg, (int64_t)strlen(errmsg));
            sqlite3_free(errmsg);
        }
        return rc;
    }
    return 0;
}

uint64_t kboot_sqlite_prepare(uint64_t handle, k_sl_u8 sql, k_rref err_out) {
    if (!handle) return 0;
    sqlite3 *db = (sqlite3 *)(uintptr_t)handle;
    sqlite3_stmt *stmt = NULL;
    int rc = sqlite3_prepare_v2(db, (const char *)sql.data, (int)sql.len, &stmt, NULL);
    if (rc != SQLITE_OK || !stmt) {
        const char *msg = sqlite3_errmsg(db);
        if (msg) k_bld_append(err_out, msg, (int64_t)strlen(msg));
        return 0;
    }
    return (uint64_t)(uintptr_t)stmt;
}

int32_t kboot_sqlite_bind_text(uint64_t stmt_h, int32_t idx, k_sl_u8 val) {
    if (!stmt_h) return -1;
    sqlite3_stmt *stmt = (sqlite3_stmt *)(uintptr_t)stmt_h;
    const char *ptr = val.data ? (const char *)val.data : "";
    return sqlite3_bind_text(stmt, idx, ptr, (int)val.len, SQLITE_TRANSIENT);
}

int32_t kboot_sqlite_bind_int(uint64_t stmt_h, int32_t idx, int64_t val) {
    if (!stmt_h) return -1;
    return sqlite3_bind_int64((sqlite3_stmt *)(uintptr_t)stmt_h, idx, (sqlite3_int64)val);
}

int32_t kboot_sqlite_bind_real(uint64_t stmt_h, int32_t idx, double val) {
    if (!stmt_h) return -1;
    return sqlite3_bind_double((sqlite3_stmt *)(uintptr_t)stmt_h, idx, val);
}

int32_t kboot_sqlite_bind_null(uint64_t stmt_h, int32_t idx) {
    if (!stmt_h) return -1;
    return sqlite3_bind_null((sqlite3_stmt *)(uintptr_t)stmt_h, idx);
}

int32_t kboot_sqlite_step(uint64_t stmt_h) {
    if (!stmt_h) return -1;
    return sqlite3_step((sqlite3_stmt *)(uintptr_t)stmt_h);
}

int32_t kboot_sqlite_col_count(uint64_t stmt_h) {
    if (!stmt_h) return 0;
    return sqlite3_column_count((sqlite3_stmt *)(uintptr_t)stmt_h);
}

int32_t kboot_sqlite_col_type(uint64_t stmt_h, int32_t col) {
    if (!stmt_h) return 5;
    return sqlite3_column_type((sqlite3_stmt *)(uintptr_t)stmt_h, col);
}

int64_t kboot_sqlite_col_int(uint64_t stmt_h, int32_t col) {
    if (!stmt_h) return 0;
    return (int64_t)sqlite3_column_int64((sqlite3_stmt *)(uintptr_t)stmt_h, col);
}

double kboot_sqlite_col_real(uint64_t stmt_h, int32_t col) {
    if (!stmt_h) return 0.0;
    return sqlite3_column_double((sqlite3_stmt *)(uintptr_t)stmt_h, col);
}

int32_t kboot_sqlite_col_text(uint64_t stmt_h, int32_t col, k_rref out) {
    if (!stmt_h) return 0;
    sqlite3_stmt *stmt = (sqlite3_stmt *)(uintptr_t)stmt_h;
    if (sqlite3_column_type(stmt, col) == SQLITE_NULL) return 0;
    const unsigned char *txt = sqlite3_column_text(stmt, col);
    int len = sqlite3_column_bytes(stmt, col);
    if (txt && len > 0) k_bld_append(out, txt, (int64_t)len);
    return len;
}

int32_t kboot_sqlite_col_name(uint64_t stmt_h, int32_t col, k_rref out) {
    if (!stmt_h) return 0;
    const char *name = sqlite3_column_name((sqlite3_stmt *)(uintptr_t)stmt_h, col);
    if (!name) return 0;
    int64_t len = (int64_t)strlen(name);
    k_bld_append(out, name, len);
    return (int32_t)len;
}

int32_t kboot_sqlite_reset(uint64_t stmt_h) {
    if (!stmt_h) return -1;
    sqlite3_stmt *stmt = (sqlite3_stmt *)(uintptr_t)stmt_h;
    sqlite3_clear_bindings(stmt);
    return sqlite3_reset(stmt);
}

void kboot_sqlite_finalize(uint64_t stmt_h) {
    if (!stmt_h) return;
    sqlite3_finalize((sqlite3_stmt *)(uintptr_t)stmt_h);
}

int64_t kboot_sqlite_changes(uint64_t handle) {
    if (!handle) return 0;
    return (int64_t)sqlite3_changes((sqlite3 *)(uintptr_t)handle);
}

int32_t kboot_sqlite_errmsg(uint64_t handle, k_rref out) {
    if (!handle) return 0;
    const char *msg = sqlite3_errmsg((sqlite3 *)(uintptr_t)handle);
    if (!msg) return 0;
    int64_t len = (int64_t)strlen(msg);
    k_bld_append(out, msg, len);
    return (int32_t)len;
}
