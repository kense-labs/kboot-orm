// KBoot ORM — 100% Pure-K Typed ORM, Query Builder, Drift-Checked Migrations,
// Transactional Outbox, Direct `extern "sqlite3"` Driver (WAL + Pure-K Statement LRU Cache),
// & Pure-K PostgreSQL v3 Wire Driver.

namespace kboot_orm;

import std;
import os;
import ffi;
import net;
import tasks;
import base64;
import json;
import kboot_ddd;
import tls;
// ---------------------------------------------------------------------------
// Compile-Time ORM Model Decorators
// ---------------------------------------------------------------------------

decorator Table(name: const u8[:]) on struct;
decorator Column(name: const u8[:], sql_type: const u8[:], nullable: bool) on field;
decorator PrimaryKey() on field;
decorator Indexed() on field;

// ---------------------------------------------------------------------------
// Pure-K Direct Shared-Library SQLite3 Bindings (Zero Custom C Code)
// ---------------------------------------------------------------------------

let SQLITE_OK: i32 = 0;
let SQLITE_BUSY: i32 = 5;
let SQLITE_LOCKED: i32 = 6;
let SQLITE_ROW: i32 = 100;
let SQLITE_DONE: i32 = 101;
let SQLITE_TYPE_INT: i32 = 1;
let SQLITE_TYPE_FLOAT: i32 = 2;
let SQLITE_TYPE_TEXT: i32 = 3;
let SQLITE_TYPE_BLOB: i32 = 4;
let SQLITE_TYPE_NULL: i32 = 5;
let SQLITE_OPEN_READONLY: i32 = 1;
let SQLITE_OPEN_READWRITE: i32 = 2;
let SQLITE_OPEN_READWRITE_CREATE: i32 = 6; // SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
let SQLITE_TRANSIENT: u64 = 0xFFFFFFFFFFFFFFFF;

extern "sqlite3" {
    fn raw_sqlite3_open_v2(filename: const u8&, ppDb: u64&, flags: i32, zVfs: u64) -> i32 = "sqlite3_open_v2";
    fn raw_sqlite3_close_v2(db: u64) -> i32 = "sqlite3_close_v2";
    fn raw_sqlite3_busy_timeout(db: u64, ms: i32) -> i32 = "sqlite3_busy_timeout";
    fn raw_sqlite3_exec(db: u64, sql: const u8&, cb: u64, arg: u64, errmsg: u64) -> i32 = "sqlite3_exec";
    fn raw_sqlite3_prepare_v2(db: u64, zSql: const u8&, nByte: i32, ppStmt: u64&, pzTail: u64) -> i32 = "sqlite3_prepare_v2";
    fn raw_sqlite3_step(stmt: u64) -> i32 = "sqlite3_step";
    fn raw_sqlite3_reset(stmt: u64) -> i32 = "sqlite3_reset";
    fn raw_sqlite3_clear_bindings(stmt: u64) -> i32 = "sqlite3_clear_bindings";
    fn raw_sqlite3_finalize(stmt: u64) -> i32 = "sqlite3_finalize";
    fn raw_sqlite3_db_handle(stmt: u64) -> u64 = "sqlite3_db_handle";
    fn raw_sqlite3_bind_int64(stmt: u64, idx: i32, val: i64) -> i32 = "sqlite3_bind_int64";
    fn raw_sqlite3_bind_double(stmt: u64, idx: i32, val: f64) -> i32 = "sqlite3_bind_double";
    fn raw_sqlite3_bind_text(stmt: u64, idx: i32, val: u64, n: i32, dtor: u64) -> i32 = "sqlite3_bind_text";
    fn raw_sqlite3_bind_null(stmt: u64, idx: i32) -> i32 = "sqlite3_bind_null";
    fn raw_sqlite3_column_count(stmt: u64) -> i32 = "sqlite3_column_count";
    fn raw_sqlite3_column_type(stmt: u64, col: i32) -> i32 = "sqlite3_column_type";
    fn raw_sqlite3_column_name(stmt: u64, col: i32) -> u64 = "sqlite3_column_name";
    fn raw_sqlite3_column_int64(stmt: u64, col: i32) -> i64 = "sqlite3_column_int64";
    fn raw_sqlite3_column_double(stmt: u64, col: i32) -> f64 = "sqlite3_column_double";
    fn raw_sqlite3_column_text(stmt: u64, col: i32) -> u64 = "sqlite3_column_text";
    fn raw_sqlite3_column_bytes(stmt: u64, col: i32) -> i32 = "sqlite3_column_bytes";
    fn raw_sqlite3_changes(db: u64) -> i32 = "sqlite3_changes";
    fn raw_sqlite3_errmsg(db: u64) -> u64 = "sqlite3_errmsg";
    fn raw_sqlite3_get_autocommit(db: u64) -> i32 = "sqlite3_get_autocommit";
    fn raw_sqlite3_backup_init(pDest: u64, zDestName: const u8&, pSource: u64, zSourceName: const u8&) -> u64 = "sqlite3_backup_init";
    fn raw_sqlite3_backup_step(p: u64, nPage: i32) -> i32 = "sqlite3_backup_step";
    fn raw_sqlite3_backup_finish(p: u64) -> i32 = "sqlite3_backup_finish";
}

// ---------------------------------------------------------------------------
// Pure-K Per-Connection Prepared-Statement LRU Cache
// ---------------------------------------------------------------------------

struct StmtCacheSlot {
    hash: u64 = 0,
    stmt: u64 = 0,
    lru: u64 = 0,
    in_use: bool = false,
    sql: u8[..1023] = "",
}

struct SqliteConnSlot {
    active: bool = false,
    is_pg: bool = false,
    raw_db: u64 = 0,
    pg_sock: i64 = 0,
    pg_changes: i64 = 0,
    pg_in_tx: bool = false,
    pg_tls_active: bool = false,
    pg_ssl_mode: i32 = 0,
    pg_ca_path: u8[..255] = "",
    pg_last_err: u8[..255] = "",
    pg_host: u8[..127] = "",
    pg_port: i32 = 0,
    pg_user: u8[..63] = "",
    pg_pass: u8[..127] = "",
    pg_db: u8[..63] = "",
    mu: u64 = 0,
    tx_depth: i32 = 0,
    cache_slot: i32 = -1,
    clock: u64 = 0,
    hits: i64 = 0,
    misses: i64 = 0,
}

struct StmtCacheBlock {
    slots: StmtCacheSlot[16] = [StmtCacheSlot { .. }; 16],
}

let PG_STMT_TAG: u64 = 0x8000000000000000;

struct PgParamSpan {
    is_null: bool = true,
    off: i64 = 0,
    len: i64 = 0,
}

struct PgStmtMeta {
    active: bool = false,
    db_idx: i64 = -1,
    sql_off: i64 = 0,
    sql_len: i64 = 0,
    param_count: i32 = 0,
    params: PgParamSpan[64] = [PgParamSpan { .. }; 64],
    executed: bool = false,
    failed: bool = false,
    row_cursor: i64 = -1,
    num_cols: i32 = 0,
    col_start: i64 = 0,
    row_start: i64 = 0,
    row_count: i64 = 0,
    wire_off: i64 = 0,
    wire_len: i64 = 0,
}

let ORM_POOL_CAP: i64 = 256;
let STMT_CACHE_POOL_CAP: i64 = 64;
let STMT_CACHE_CAP: i64 = 16;
let PG_STMT_CAP: i64 = 128;
let PG_ARENA_CAP: i64 = 16777216;
let PG_COL_CAP: i64 = 1024;
let PG_ROW_CAP: i64 = 32768;

var g_orm_pool: SqliteConnSlot[256] = [SqliteConnSlot { .. }; 256];
var g_orm_caches: StmtCacheBlock[64] = [StmtCacheBlock { .. }; 64];
var g_orm_cache_used: bool[64] = [false; 64];
var g_pg_active: i64 = 0;
var g_pg_slots: PgStmtMeta[>..<] = [];
var g_pg_tls: tls::Channel[>..<] = [];
var g_pg_arena_used: i64 = 0;
var g_pg_col_used: i64 = 0;
var g_pg_row_used: i64 = 0;
var g_pg_arena: u8[>..] = [];
var g_pg_col_names: u8[..63][>..<] = [];
var g_pg_col_oids: i64[>..] = [];
var g_pg_row_offsets: i64[>..] = [];
var g_orm_lock_buf: u8[16] = [0; 16];

fn pg_ensure_init_locked() {
    if g_pg_slots.len == 0 {
        for _ in PG_STMT_CAP { g_pg_slots.push(PgStmtMeta { .. }); }
    }
    if g_pg_tls.len == 0 {
        for _ in ORM_POOL_CAP { g_pg_tls.push(tls::Channel { .. }); }
    }
    if g_pg_arena.len == 0 {
        var z: u8[1024] = [0; 1024];
        for _ in (PG_ARENA_CAP / 1024) { g_pg_arena.append(z[..]); }
    }
    if g_pg_col_names.len == 0 {
        for _ in PG_COL_CAP { g_pg_col_names.push(""); }
    }
    if g_pg_col_oids.len == 0 {
        for _ in PG_COL_CAP { g_pg_col_oids.push(0); }
    }
    if g_pg_row_offsets.len == 0 {
        for _ in PG_ROW_CAP { g_pg_row_offsets.push(0); }
    }
}

fn orm_lock_ptr() -> u64 {
    return (ffi::slice_ptr(g_orm_lock_buf[..]) + 7) & 0xFFFFFFFFFFFFFFF8;
}

fn orm_lock_acquire() {
    let p = orm_lock_ptr();
    while !ffi::atomic_cas_i64(p, 0, 1) {}
}

fn orm_lock_release() {
    ffi::atomic_store_i64(orm_lock_ptr(), 0);
}

fn sql_fnv1a(s: const u8[:]) -> u64 {
    var h: u64 = 14695981039346656037;
    for b in s {
        h ^= b;
        h = h * 1099511628211;
    }
    return if h == 0 { 1 } else { h };
}

fn orm_raw_db(db_h: u64) -> u64 {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return 0; }
    let idx = (db_h - 1) as i64;
    if !g_orm_pool[idx].active { return 0; }
    return g_orm_pool[idx].raw_db;
}

fn orm_conn_active(db_h: u64) -> bool {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return false; }
    return g_orm_pool[(db_h - 1) as i64].active;
}

fn orm_is_pg(db_h: u64) -> bool {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return false; }
    let idx = (db_h - 1) as i64;
    return g_orm_pool[idx].active && g_orm_pool[idx].is_pg;
}

fn orm_in_autocommit(db_h: u64) -> bool {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return true; }
    let idx = (db_h - 1) as i64;
    if !g_orm_pool[idx].active { return true; }
    if g_orm_pool[idx].is_pg { return !g_orm_pool[idx].pg_in_tx; }
    let raw = g_orm_pool[idx].raw_db;
    return raw == 0 || raw_sqlite3_get_autocommit(raw) != 0;
}

fn sqlite_errmsg(db_h: u64, out: u8[>..]&) -> i32 {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return 0; }
    let idx = (db_h - 1) as i64;
    if !g_orm_pool[idx].active { return 0; }
    if g_orm_pool[idx].is_pg {
        if g_orm_pool[idx].pg_last_err.len == 0 { return 0; }
        out.append(g_orm_pool[idx].pg_last_err[..]);
        return 1;
    }
    let raw = g_orm_pool[idx].raw_db;
    if raw == 0 { return 0; }
    let p = raw_sqlite3_errmsg(raw);
    if p == 0 { return 0; }
    let _ = ffi::cstr(p, out);
    return 1;
}

fn sqlite_open_raw(path: const u8[:], err_out: u8[>..]&, readonly: bool = false) -> u64 {
    var cpath: u8[>..] = [];
    cpath.append(path);
    cpath.push(0);
    var raw: u64 = 0;
    let rc = raw_sqlite3_open_v2(cpath[0], raw, if readonly { SQLITE_OPEN_READONLY } else { SQLITE_OPEN_READWRITE_CREATE }, 0);
    if rc != SQLITE_OK || raw == 0 {
        if raw != 0 {
            let p = raw_sqlite3_errmsg(raw);
            if p != 0 { let _ = ffi::cstr(p, err_out); }
            let _ = raw_sqlite3_close_v2(raw);
        } else {
            err_out.append("sqlite3_open_v2 failed");
        }
        return 0;
    }
    let _ = raw_sqlite3_busy_timeout(raw, 5000);
    if !readonly {
        let pragmas = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;\0";
        let _ = raw_sqlite3_exec(raw, pragmas[0], 0, 0, 0);
    }

    let mu = ffi::mutex_new();
    orm_lock_acquire();
    var slot_idx: i64 = -1;
    for i in ORM_POOL_CAP {
        if !g_orm_pool[i].active {
            var cslot: i32 = -1;
            for c in STMT_CACHE_POOL_CAP {
                if !g_orm_cache_used[c] {
                    g_orm_cache_used[c] = true;
                    cslot = c as i32;
                    break;
                }
            }
            g_orm_pool[i] = SqliteConnSlot { active: true, raw_db: raw, mu: mu, tx_depth: 0, cache_slot: cslot, .. };
            slot_idx = i;
            break;
        }
    }
    orm_lock_release();
    if slot_idx < 0 {
        if mu != 0 { ffi::mutex_free(mu); }
        let _ = raw_sqlite3_close_v2(raw);
        err_out.append("kboot_orm connection pool full (max 256)");
        return 0;
    }
    return (slot_idx + 1) as u64;
}

fn sqlite_close_raw(db_h: u64) {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return; }
    let idx = (db_h - 1) as i64;
    var stmts_to_fin: u64[16] = [0; 16];
    var raw: u64 = 0;
    var pg_s: i64 = -1;
    var is_pg = false;
    var mu: u64 = 0;
    orm_lock_acquire();
    if g_orm_pool[idx].active {
        is_pg = g_orm_pool[idx].is_pg;
        raw = g_orm_pool[idx].raw_db;
        pg_s = g_orm_pool[idx].pg_sock;
        mu = g_orm_pool[idx].mu;
        let cslot = g_orm_pool[idx].cache_slot;
        if mu != 0 { ffi::mutex_lock(mu); }
        if cslot >= 0 && cslot < STMT_CACHE_POOL_CAP {
            for i in STMT_CACHE_CAP {
                stmts_to_fin[i] = g_orm_caches[cslot].slots[i].stmt;
                g_orm_caches[cslot].slots[i] = StmtCacheSlot { .. };
            }
            g_orm_cache_used[cslot] = false;
        }
        if is_pg && g_orm_pool[idx].pg_tls_active && idx < g_pg_tls.len {
            tls::reset(g_pg_tls[idx]);
        }
        g_orm_pool[idx] = SqliteConnSlot { .. };
        if mu != 0 { ffi::mutex_unlock(mu); }
    }
    orm_lock_release();
    if is_pg {
        if pg_s > 0 { net::close(pg_s); }
        if mu != 0 { ffi::mutex_free(mu); }
        return;
    }
    if raw == 0 { return; }
    for i in STMT_CACHE_CAP {
        if stmts_to_fin[i] != 0 {
            let _ = raw_sqlite3_finalize(stmts_to_fin[i]);
        }
    }
    let _ = raw_sqlite3_close_v2(raw);
    if mu != 0 { ffi::mutex_free(mu); }
}

fn sqlite_exec_busy_retry(raw: u64, csql: const u8[:]) -> i32 {
    var rc: i32 = SQLITE_BUSY;
    for attempt in 4 {
        rc = raw_sqlite3_exec(raw, csql[0], 0, 0, 0);
        if rc != SQLITE_LOCKED { return rc; }
        let _ = attempt;
        sleep_ms(1);
    }
    return rc;
}

fn sqlite_exec_raw(db_h: u64, sql: const u8[:], err_out: u8[>..]&) -> i32 {
    if orm_is_pg(db_h) {
        return pg_conn_exec_simple((db_h - 1) as i64, sql, err_out);
    }
    let raw = orm_raw_db(db_h);
    if raw == 0 { err_out.append("database closed"); return 1; }
    var csql: u8[>..] = [];
    csql.append(sql);
    csql.push(0);
    let rc = raw_sqlite3_exec(raw, csql[0], 0, 0, 0);
    if rc != SQLITE_OK {
        let p = raw_sqlite3_errmsg(raw);
        if p != 0 { let _ = ffi::cstr(p, err_out); }
    }
    return rc;
}

// Crash-consistent online SQLite backup from an open handle into `dst_path`.
fn db_backup_to_file(db: const Db&, dst_path: const u8[:]) -> kboot_ddd::DomainError {
    if db.handle == 0 || db.handle > (ORM_POOL_CAP as u64) || dst_path.len == 0 || pg_has_nul(dst_path) {
        return kboot_ddd::err_validation("db_backup", "invalid database or destination path");
    }
    let idx = (db.handle - 1) as i64;
    var src_raw: u64 = 0;
    var mu: u64 = 0;
    orm_lock_acquire();
    if g_orm_pool[idx].active && !g_orm_pool[idx].is_pg {
        src_raw = g_orm_pool[idx].raw_db;
        mu = g_orm_pool[idx].mu;
    }
    if mu != 0 { ffi::mutex_lock(mu); }
    orm_lock_release();
    if src_raw == 0 { return kboot_ddd::err_infra("db_backup", "sqlite connection closed"); }
    defer { if mu != 0 { ffi::mutex_unlock(mu); } }
    var cpath: u8[>..] = []; cpath.append(dst_path); cpath.push(0);
    var dst_raw: u64 = 0;
    if raw_sqlite3_open_v2(cpath[0], dst_raw, SQLITE_OPEN_READWRITE_CREATE, 0) != SQLITE_OK || dst_raw == 0 {
        if dst_raw != 0 { let _ = raw_sqlite3_close_v2(dst_raw); }
        return kboot_ddd::err_infra("db_backup", "failed to open backup target");
    }
    let _ = raw_sqlite3_busy_timeout(dst_raw, 5000);
    var main_nm: u8[5] = [109, 97, 105, 110, 0]; // "main"
    let bk = raw_sqlite3_backup_init(dst_raw, main_nm[0], src_raw, main_nm[0]);
    var rc: i32 = 1;
    if bk != 0 {
        for _ in 50 {
            rc = raw_sqlite3_backup_step(bk, -1);
            if rc != SQLITE_BUSY && rc != SQLITE_LOCKED { break; }
            sleep_ms(10);
        }
        let fin = raw_sqlite3_backup_finish(bk);
        if rc == SQLITE_DONE && fin == SQLITE_OK { rc = SQLITE_OK; }
    }
    let _ = raw_sqlite3_close_v2(dst_raw);
    if rc != SQLITE_OK { return kboot_ddd::err_infra("db_backup", "sqlite3_backup failed"); }
    return kboot_ddd::ok_err();
}

// Pin one read transaction through validation and backup. SQLite treats an
// empty file as a new database, which must never erase a live destination.
fn snapshot_valid(raw: u64) -> bool {
    let begin_sql: u8[6] = [66, 69, 71, 73, 78, 0];
    if raw_sqlite3_exec(raw, begin_sql[0], 0, 0, 0) != SQLITE_OK { return false; }
    let sql = "SELECT (SELECT page_count FROM pragma_page_count) > 0 AND (SELECT quick_check FROM pragma_quick_check) = 'ok'";
    var stmt: u64 = 0;
    if raw_sqlite3_prepare_v2(raw, sql[0], sql.len as! i32, stmt, 0) != SQLITE_OK { return false; }
    defer { let _ = raw_sqlite3_finalize(stmt); }
    return raw_sqlite3_step(stmt) == SQLITE_ROW && raw_sqlite3_column_int64(stmt, 0) == 1;
}

// Atomically restore an open SQLite handle in-place from a snapshot file (`src_path`).
fn db_restore_from_file(db: const Db&, src_path: const u8[:]) -> kboot_ddd::DomainError {
    if db.handle == 0 || db.handle > (ORM_POOL_CAP as u64) || src_path.len == 0 || pg_has_nul(src_path) {
        return kboot_ddd::err_validation("db_restore", "invalid database or source path");
    }
    let idx = (db.handle - 1) as i64;
    var dst_raw: u64 = 0;
    var mu: u64 = 0;
    orm_lock_acquire();
    if g_orm_pool[idx].active && !g_orm_pool[idx].is_pg {
        dst_raw = g_orm_pool[idx].raw_db;
        mu = g_orm_pool[idx].mu;
    }
    if mu != 0 { ffi::mutex_lock(mu); }
    orm_lock_release();
    if dst_raw == 0 { return kboot_ddd::err_infra("db_restore", "sqlite connection closed"); }
    defer { if mu != 0 { ffi::mutex_unlock(mu); } }
    var cpath: u8[>..] = []; cpath.append(src_path); cpath.push(0);
    var src_raw: u64 = 0;
    if raw_sqlite3_open_v2(cpath[0], src_raw, SQLITE_OPEN_READWRITE, 0) != SQLITE_OK || src_raw == 0 {
        if src_raw != 0 { let _ = raw_sqlite3_close_v2(src_raw); }
        return kboot_ddd::err_infra("db_restore", "failed to open snapshot source");
    }
    let _ = raw_sqlite3_busy_timeout(src_raw, 5000);
    if !snapshot_valid(src_raw) {
        let _ = raw_sqlite3_close_v2(src_raw);
        return kboot_ddd::err_infra("db_restore", "invalid or empty SQLite snapshot");
    }
    var main_nm: u8[5] = [109, 97, 105, 110, 0];
    let r_cslot = g_orm_pool[idx].cache_slot;
    if r_cslot >= 0 && r_cslot < STMT_CACHE_POOL_CAP {
        for i in STMT_CACHE_CAP {
            if g_orm_caches[r_cslot].slots[i].stmt != 0 && !g_orm_caches[r_cslot].slots[i].in_use {
                let _ = raw_sqlite3_finalize(g_orm_caches[r_cslot].slots[i].stmt);
                g_orm_caches[r_cslot].slots[i] = StmtCacheSlot { .. };
            }
        }
    }
    let bk = raw_sqlite3_backup_init(dst_raw, main_nm[0], src_raw, main_nm[0]);
    var rc: i32 = 1;
    if bk != 0 {
        for _ in 100 {
            rc = raw_sqlite3_backup_step(bk, -1);
            if rc != SQLITE_BUSY && rc != SQLITE_LOCKED { break; }
            sleep_ms(10);
        }
        let fin = raw_sqlite3_backup_finish(bk);
        if rc == SQLITE_DONE && fin == SQLITE_OK { rc = SQLITE_OK; }
    }
    let _ = raw_sqlite3_close_v2(src_raw);
    if rc != SQLITE_OK { return kboot_ddd::err_infra("db_restore", "sqlite3_backup restore failed"); }
    return kboot_ddd::ok_err();
}

fn sqlite_prepare_fast(db_h: u64, sql: const u8[:]) -> u64 {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) || sql.len == 0 { return 0; }
    if orm_is_pg(db_h) {
        return pg_stmt_prepare((db_h - 1) as i64, sql);
    }
    let idx = (db_h - 1) as i64;
    orm_lock_acquire();
    if !g_orm_pool[idx].active {
        orm_lock_release();
        return 0;
    }
    let raw = g_orm_pool[idx].raw_db;
    let mu = g_orm_pool[idx].mu;
    let cslot = g_orm_pool[idx].cache_slot;
    if mu != 0 { ffi::mutex_lock(mu); }
    orm_lock_release();

    let can_cache = sql.len <= 1023 && cslot >= 0 && cslot < STMT_CACHE_POOL_CAP;
    if can_cache {
        let h = sql_fnv1a(sql);
        for i in STMT_CACHE_CAP {
            if !g_orm_caches[cslot].slots[i].in_use &&
               g_orm_caches[cslot].slots[i].stmt != 0 &&
               g_orm_caches[cslot].slots[i].hash == h &&
               g_orm_caches[cslot].slots[i].sql[..] == sql {
                g_orm_pool[idx].clock += 1;
                g_orm_caches[cslot].slots[i].lru = g_orm_pool[idx].clock;
                g_orm_caches[cslot].slots[i].in_use = true;
                g_orm_pool[idx].hits += 1;
                let st_hit = g_orm_caches[cslot].slots[i].stmt;
                if mu != 0 { ffi::mutex_unlock(mu); }
                return st_hit;
            }
        }
    }
    var csql: u8[>..] = [];
    csql.append(sql);
    csql.push(0);
    var st: u64 = 0;
    let rc = raw_sqlite3_prepare_v2(raw, csql[0], sql.len as! i32, st, 0);
    if rc != SQLITE_OK || st == 0 {
        if mu != 0 { ffi::mutex_unlock(mu); }
        return 0;
    }
    g_orm_pool[idx].misses += 1;
    var evicted_stmt: u64 = 0;
    if can_cache {
        var evict: i64 = -1;
        var oldest: u64 = 0xFFFFFFFFFFFFFFFF;
        for i in STMT_CACHE_CAP {
            if g_orm_caches[cslot].slots[i].stmt == 0 {
                evict = i;
                break;
            }
            if !g_orm_caches[cslot].slots[i].in_use && g_orm_caches[cslot].slots[i].lru < oldest {
                oldest = g_orm_caches[cslot].slots[i].lru;
                evict = i;
            }
        }
        if evict >= 0 {
            evicted_stmt = g_orm_caches[cslot].slots[evict].stmt;
            g_orm_pool[idx].clock += 1;
            g_orm_caches[cslot].slots[evict] = StmtCacheSlot {
                hash: sql_fnv1a(sql),
                stmt: st,
                lru: g_orm_pool[idx].clock,
                in_use: true,
                sql: kboot_ddd::clip(sql, 1023),
            };
        }
    }
    if mu != 0 { ffi::mutex_unlock(mu); }
    if evicted_stmt != 0 {
        let _ = raw_sqlite3_finalize(evicted_stmt);
    }
    return st;
}

fn sqlite_prepare_raw(db_h: u64, sql: const u8[:], err_out: u8[>..]&) -> u64 {
    let st = sqlite_prepare_fast(db_h, sql);
    if st == 0 {
        let _ = sqlite_errmsg(db_h, err_out);
    }
    return st;
}

fn sqlite_bind_text(stmt: u64, idx: i32, val: const u8[:]) -> i32 {
    if stmt == 0 { return 1; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_bind_text(stmt, idx, val); }
    if val.len == 0 {
        let empty = "\0";
        return raw_sqlite3_bind_text(stmt, idx, ffi::slice_ptr(empty), 0, SQLITE_TRANSIENT);
    }
    return raw_sqlite3_bind_text(stmt, idx, ffi::slice_ptr(val), val.len as! i32, SQLITE_TRANSIENT);
}

fn sqlite_bind_int(stmt: u64, idx: i32, val: i64) -> i32 {
    if stmt == 0 { return 1; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_bind_int(stmt, idx, val); }
    return raw_sqlite3_bind_int64(stmt, idx, val);
}

fn sqlite_bind_real(stmt: u64, idx: i32, val: f64) -> i32 {
    if stmt == 0 { return 1; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_bind_real(stmt, idx, val); }
    return raw_sqlite3_bind_double(stmt, idx, val);
}

fn sqlite_bind_null(stmt: u64, idx: i32) -> i32 {
    if stmt == 0 { return 1; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_bind_null(stmt, idx); }
    return raw_sqlite3_bind_null(stmt, idx);
}

fn sqlite_step(stmt: u64) -> i32 {
    if stmt == 0 { return 1; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_step(stmt); }
    return raw_sqlite3_step(stmt);
}

fn sqlite_col_count(stmt: u64) -> i32 {
    if stmt == 0 { return 0; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_col_count(stmt); }
    return raw_sqlite3_column_count(stmt);
}

fn sqlite_col_type(stmt: u64, col: i32) -> i32 {
    if stmt == 0 { return SQLITE_TYPE_NULL; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_col_type(stmt, col); }
    return raw_sqlite3_column_type(stmt, col);
}

fn sqlite_col_int(stmt: u64, col: i32) -> i64 {
    if stmt == 0 { return 0; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_col_int(stmt, col); }
    return raw_sqlite3_column_int64(stmt, col);
}

fn sqlite_col_real(stmt: u64, col: i32) -> f64 {
    if stmt == 0 { return 0.0; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_col_real(stmt, col); }
    return raw_sqlite3_column_double(stmt, col);
}

fn sqlite_col_text(stmt: u64, col: i32, out: u8[>..]&) -> i32 {
    if stmt == 0 { return 0; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_col_text(stmt, col, out); }
    let p = raw_sqlite3_column_text(stmt, col);
    if p == 0 { return 0; }
    let n = raw_sqlite3_column_bytes(stmt, col);
    if n > 0 {
        let _ = ffi::bytes(p, n, out);
    }
    return 1;
}

fn sqlite_col_name(stmt: u64, col: i32, out: u8[>..]&) -> i32 {
    if stmt == 0 { return 0; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_col_name(stmt, col, out); }
    let p = raw_sqlite3_column_name(stmt, col);
    if p == 0 { return 0; }
    let _ = ffi::cstr(p, out);
    return 1;
}

fn sqlite_reset(stmt: u64) -> i32 {
    if stmt == 0 { return 1; }
    if (stmt & PG_STMT_TAG) != 0 { return pg_stmt_reset(stmt); }
    let _ = raw_sqlite3_clear_bindings(stmt);
    return raw_sqlite3_reset(stmt);
}

fn sqlite_finalize(stmt: u64) {
    if stmt == 0 { return; }
    if (stmt & PG_STMT_TAG) != 0 { pg_stmt_finalize(stmt); return; }
    let raw = raw_sqlite3_db_handle(stmt);
    if raw != 0 {
        orm_lock_acquire();
        var found_slot: i64 = -1;
        var mu: u64 = 0;
        for d in ORM_POOL_CAP {
            if g_orm_pool[d].active && g_orm_pool[d].raw_db == raw {
                found_slot = d;
                mu = g_orm_pool[d].mu;
                if mu != 0 { ffi::mutex_lock(mu); }
                break;
            }
        }
        orm_lock_release();
        if found_slot >= 0 {
            var returned_to_cache = false;
            let f_cslot = g_orm_pool[found_slot].cache_slot;
            if f_cslot >= 0 && f_cslot < STMT_CACHE_POOL_CAP {
                for i in STMT_CACHE_CAP {
                    if g_orm_caches[f_cslot].slots[i].stmt == stmt {
                        let _ = raw_sqlite3_reset(stmt);
                        let _ = raw_sqlite3_clear_bindings(stmt);
                        g_orm_caches[f_cslot].slots[i].in_use = false;
                        returned_to_cache = true;
                        break;
                    }
                }
            }
            if mu != 0 { ffi::mutex_unlock(mu); }
            if returned_to_cache { return; }
        }
    }
    let _ = raw_sqlite3_finalize(stmt);
}

fn sqlite_changes(db_h: u64) -> i64 {
    if orm_is_pg(db_h) {
        return g_orm_pool[(db_h - 1) as i64].pg_changes;
    }
    let raw = orm_raw_db(db_h);
    if raw == 0 { return 0; }
    return raw_sqlite3_changes(raw);
}

fn sqlite_cache_hits(db_h: u64) -> i64 {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return 0; }
    return g_orm_pool[(db_h - 1) as i64].hits;
}

fn sqlite_cache_misses(db_h: u64) -> i64 {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return 0; }
    return g_orm_pool[(db_h - 1) as i64].misses;
}

fn sqlite_row_json(stmt: u64, out: u8[>..]&) {
    let ncols = sqlite_col_count(stmt);
    out.push('{');
    var name_buf: u8[>..] = [];
    var txt_buf: u8[>..] = [];
    for c in ncols {
        if c > 0 { out.push(','); }
        name_buf.clear();
        let _ = sqlite_col_name(stmt, c, name_buf);
        json::format_string(out, name_buf[..]);
        out.push(':');
        let ct = sqlite_col_type(stmt, c);
        if ct == SQLITE_TYPE_INT {
            json::format_int(out, sqlite_col_int(stmt, c));
        } else if ct == SQLITE_TYPE_FLOAT {
            let fv = sqlite_col_real(stmt, c);
            if fv != fv || (fv - fv) != 0.0 {
                out.append("null");
            } else {
                format(out, fv);
            }
        } else if ct == SQLITE_TYPE_NULL {
            out.append("null");
        } else {
            txt_buf.clear();
            let _ = sqlite_col_text(stmt, c, txt_buf);
            json::format_string(out, txt_buf[..]);
        }
    }
    out.push('}');
}

fn sqlite_rows_json(stmt: u64, out: u8[>..]&) -> i64 {
    out.push('[');
    var cnt: i64 = 0;
    loop {
        let rc = sqlite_step(stmt);
        if rc == SQLITE_ROW {
            if cnt > 0 { out.push(','); }
            sqlite_row_json(stmt, out);
            cnt += 1;
        } else if rc == SQLITE_DONE {
            break;
        } else {
            return -1;
        }
    }
    out.push(']');
    return cnt;
}

fn sqlite_query_text_i64(db_h: u64, sql: const u8[:], id_param: i64, col_idx: i32, out: u8[>..]&) -> i32 {
    let st = sqlite_prepare_fast(db_h, sql);
    if st == 0 { return 0; }
    defer sqlite_finalize(st);
    let _ = sqlite_bind_int(st, 1, id_param);
    if sqlite_step(st) != SQLITE_ROW { return 0; }
    return sqlite_col_text(st, col_idx, out);
}

fn sqlite_query_row_json_i64(db_h: u64, sql: const u8[:], id_param: i64, out: u8[>..]&) -> i32 {
    let st = sqlite_prepare_fast(db_h, sql);
    if st == 0 { return 0; }
    defer sqlite_finalize(st);
    let _ = sqlite_bind_int(st, 1, id_param);
    if sqlite_step(st) != SQLITE_ROW { return 0; }
    sqlite_row_json(st, out);
    return 1;
}

fn sqlite_query_rows_json(db_h: u64, sql: const u8[:], out: u8[>..]&) -> i64 {
    let st = sqlite_prepare_fast(db_h, sql);
    if st == 0 { return -1; }
    defer sqlite_finalize(st);
    return sqlite_rows_json(st, out);
}

fn sqlite_cache_put_fast(db_h: u64, key: const u8[:], val: const u8[:], exp_ms: i64) -> i32 {
    let st = sqlite_prepare_fast(db_h,
        "INSERT INTO _kboot_cache (key, value, expires_at_ms) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value, expires_at_ms=excluded.expires_at_ms");
    if st == 0 { return 1; }
    defer sqlite_finalize(st);
    let _ = sqlite_bind_text(st, 1, key);
    let _ = sqlite_bind_text(st, 2, val);
    let _ = sqlite_bind_int(st, 3, exp_ms);
    return if sqlite_step(st) == SQLITE_DONE { 0 } else { 1 };
}

fn sqlite_cache_get_fast(db_h: u64, key: const u8[:], now_ms: i64, val_out: u8[>..]&) -> i32 {
    let st = sqlite_prepare_fast(db_h,
        "SELECT value FROM _kboot_cache WHERE key = ? AND (expires_at_ms = 0 OR expires_at_ms > ?) LIMIT 1");
    if st == 0 { return 0; }
    defer sqlite_finalize(st);
    let _ = sqlite_bind_text(st, 1, key);
    let _ = sqlite_bind_int(st, 2, now_ms);
    if sqlite_step(st) != SQLITE_ROW { return 0; }
    return sqlite_col_text(st, 0, val_out);
}

fn sqlite_tx_begin_raw(db_h: u64) -> i32 {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return 1; }
    let idx = (db_h - 1) as i64;
    if !g_orm_pool[idx].active { return 1; }
    if g_orm_pool[idx].is_pg {
        var depth = g_orm_pool[idx].tx_depth;
        if depth > 0 && !g_orm_pool[idx].pg_in_tx {
            depth = 0;
            g_orm_pool[idx].tx_depth = 0;
        }
        var err_ign: u8[>..] = [];
        var rc: i32 = SQLITE_OK;
        if depth <= 0 {
            rc = pg_conn_exec_simple(idx, "BEGIN;", err_ign);
        } else {
            var sp: u8[>..] = [];
            format(sp, "SAVEPOINT _kboot_sp_", depth, ";");
            rc = pg_conn_exec_simple(idx, sp[..], err_ign);
        }
        if rc == SQLITE_OK { g_orm_pool[idx].tx_depth = depth + 1; }
        return rc;
    }
    let raw = g_orm_pool[idx].raw_db;
    var depth = g_orm_pool[idx].tx_depth;
    if depth > 0 && raw_sqlite3_get_autocommit(raw) != 0 {
        depth = 0;
        g_orm_pool[idx].tx_depth = 0;
    }
    var rc: i32 = SQLITE_OK;
    if depth <= 0 {
        let beg = "BEGIN IMMEDIATE;\0";
        rc = sqlite_exec_busy_retry(raw, beg[..]);
    } else {
        var sp: u8[>..] = [];
        format(sp, "SAVEPOINT _kboot_sp_", depth, ";");
        sp.push(0);
        rc = sqlite_exec_busy_retry(raw, sp[..]);
    }
    if rc == SQLITE_OK { g_orm_pool[idx].tx_depth = depth + 1; }
    return rc;
}

fn orm_sat_exp_ms(now_ms: i64, ttl_ms: i64) -> i64 {
    if ttl_ms <= 0 { return 0; }
    if now_ms > kboot_ddd::I64_MAX_VAL - ttl_ms { return kboot_ddd::I64_MAX_VAL; }
    let exp = now_ms + ttl_ms;
    return if exp > 0 { exp } else { 1 };
}

fn sqlite_tx_commit_with_err(db_h: u64, err_out: u8[>..]&) -> i32 {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return 1; }
    let idx = (db_h - 1) as i64;
    if !g_orm_pool[idx].active { return 1; }
    if g_orm_pool[idx].is_pg {
        let depth = g_orm_pool[idx].tx_depth;
        var rc: i32 = SQLITE_OK;
        if depth <= 1 {
            rc = pg_conn_exec_simple(idx, "COMMIT;", err_out);
            if rc != SQLITE_OK {
                var ign: u8[>..] = [];
                let _ = pg_conn_exec_simple(idx, "ROLLBACK;", ign);
            }
            g_orm_pool[idx].tx_depth = if g_orm_pool[idx].pg_in_tx { 1 } else { 0 };
        } else {
            var sp: u8[>..] = [];
            format(sp, "RELEASE SAVEPOINT _kboot_sp_", depth - 1, ";");
            rc = pg_conn_exec_simple(idx, sp[..], err_out);
            if rc == SQLITE_OK {
                g_orm_pool[idx].tx_depth = depth - 1;
            } else {
                var rbk_sp: u8[>..] = [];
                format(rbk_sp, "ROLLBACK TO SAVEPOINT _kboot_sp_", depth - 1, "; RELEASE SAVEPOINT _kboot_sp_", depth - 1, ";");
                var ign: u8[>..] = [];
                let rrc = pg_conn_exec_simple(idx, rbk_sp[..], ign);
                if rrc == SQLITE_OK { g_orm_pool[idx].tx_depth = depth - 1; }
                else if !g_orm_pool[idx].pg_in_tx { g_orm_pool[idx].tx_depth = 0; }
            }
        }
        return rc;
    }
    let raw = g_orm_pool[idx].raw_db;
    let depth = g_orm_pool[idx].tx_depth;
    var rc: i32 = SQLITE_OK;
    if depth <= 1 {
        let com = "COMMIT;\0";
        rc = sqlite_exec_busy_retry(raw, com[..]);
        if rc == SQLITE_OK {
            g_orm_pool[idx].tx_depth = if raw_sqlite3_get_autocommit(raw) != 0 { 0 } else { 1 };
        } else {
            let _ = sqlite_errmsg(db_h, err_out);
            let rbk = "ROLLBACK;\0";
            let _ = sqlite_exec_busy_retry(raw, rbk[..]);
            g_orm_pool[idx].tx_depth = if raw_sqlite3_get_autocommit(raw) != 0 { 0 } else { 1 };
        }
    } else {
        var sp: u8[>..] = [];
        format(sp, "RELEASE SAVEPOINT _kboot_sp_", depth - 1, ";");
        sp.push(0);
        rc = sqlite_exec_busy_retry(raw, sp[..]);
        if rc == SQLITE_OK {
            g_orm_pool[idx].tx_depth = depth - 1;
        } else {
            let _ = sqlite_errmsg(db_h, err_out);
            var rbk_sp: u8[>..] = [];
            format(rbk_sp, "ROLLBACK TO SAVEPOINT _kboot_sp_", depth - 1, "; RELEASE SAVEPOINT _kboot_sp_", depth - 1, ";");
            rbk_sp.push(0);
            let rrc = sqlite_exec_busy_retry(raw, rbk_sp[..]);
            if rrc == SQLITE_OK {
                g_orm_pool[idx].tx_depth = depth - 1;
            } else if raw_sqlite3_get_autocommit(raw) != 0 {
                g_orm_pool[idx].tx_depth = 0;
            }
        }
    }
    return rc;
}

fn sqlite_tx_commit_raw(db_h: u64) -> i32 {
    var ignored: u8[>..] = [];
    return sqlite_tx_commit_with_err(db_h, ignored);
}

fn sqlite_tx_rollback_raw(db_h: u64) -> i32 {
    if db_h == 0 || db_h > (ORM_POOL_CAP as u64) { return 1; }
    let idx = (db_h - 1) as i64;
    if !g_orm_pool[idx].active { return 1; }
    if g_orm_pool[idx].is_pg {
        let depth = g_orm_pool[idx].tx_depth;
        var ign: u8[>..] = [];
        var rc: i32 = SQLITE_OK;
        if depth <= 1 {
            rc = pg_conn_exec_simple(idx, "ROLLBACK;", ign);
            g_orm_pool[idx].tx_depth = if g_orm_pool[idx].pg_in_tx { 1 } else { 0 };
        } else {
            var sp: u8[>..] = [];
            format(sp, "ROLLBACK TO SAVEPOINT _kboot_sp_", depth - 1, "; RELEASE SAVEPOINT _kboot_sp_", depth - 1, ";");
            rc = pg_conn_exec_simple(idx, sp[..], ign);
            if rc == SQLITE_OK { g_orm_pool[idx].tx_depth = depth - 1; }
            else if !g_orm_pool[idx].pg_in_tx { g_orm_pool[idx].tx_depth = 0; }
        }
        return rc;
    }
    let raw = g_orm_pool[idx].raw_db;
    let depth = g_orm_pool[idx].tx_depth;
    var rc: i32 = SQLITE_OK;
    if depth <= 1 {
        let rbk = "ROLLBACK;\0";
        rc = sqlite_exec_busy_retry(raw, rbk[..]);
        g_orm_pool[idx].tx_depth = if raw_sqlite3_get_autocommit(raw) != 0 { 0 } else { 1 };
    } else {
        var sp: u8[>..] = [];
        format(sp, "ROLLBACK TO SAVEPOINT _kboot_sp_", depth - 1, "; RELEASE SAVEPOINT _kboot_sp_", depth - 1, ";");
        sp.push(0);
        rc = sqlite_exec_busy_retry(raw, sp[..]);
        if rc == SQLITE_OK {
            g_orm_pool[idx].tx_depth = depth - 1;
        } else if raw_sqlite3_get_autocommit(raw) != 0 {
            g_orm_pool[idx].tx_depth = 0;
        }
    }
    return rc;
}

fn sqlite_lock_acquire_fast(db_h: u64, name: const u8[:], tok: const u8[:], exp_ms: i64, now_ms: i64) -> i64 {
    if !orm_conn_active(db_h) { return -1; }
    if sqlite_tx_begin_raw(db_h) != SQLITE_OK { return -1; }

    let sel = sqlite_prepare_fast(db_h, "SELECT lease_epoch, expires_at_ms FROM _kboot_locks WHERE name = ? LIMIT 1");
    if sel == 0 { let _ = sqlite_tx_rollback_raw(db_h); return -1; }
    let _ = sqlite_bind_text(sel, 1, name);
    let rc = sqlite_step(sel);
    var exists = false;
    var cur_ep: i64 = 0;
    var cur_exp: i64 = 0;
    if rc == SQLITE_ROW {
        exists = true;
        cur_ep = sqlite_col_int(sel, 0);
        cur_exp = sqlite_col_int(sel, 1);
    } else if rc != SQLITE_DONE {
        sqlite_finalize(sel);
        let _ = sqlite_tx_rollback_raw(db_h);
        return -1;
    }
    sqlite_finalize(sel);

    if !exists {
        let ins = sqlite_prepare_fast(db_h,
            "INSERT INTO _kboot_locks (name, owner_token, lease_epoch, expires_at_ms) VALUES (?, ?, 1, ?)");
        if ins == 0 { let _ = sqlite_tx_rollback_raw(db_h); return -1; }
        let _ = sqlite_bind_text(ins, 1, name);
        let _ = sqlite_bind_text(ins, 2, tok);
        let _ = sqlite_bind_int(ins, 3, exp_ms);
        let irc = sqlite_step(ins);
        sqlite_finalize(ins);
        if irc != SQLITE_DONE { let _ = sqlite_tx_rollback_raw(db_h); return -1; }
        if sqlite_tx_commit_raw(db_h) != SQLITE_OK {
            return -1;
        }
        return 1;
    }

    if cur_exp > now_ms {
        let _ = sqlite_tx_rollback_raw(db_h);
        return 0;
    }

    let next_ep = cur_ep + 1;
    let upd = sqlite_prepare_fast(db_h,
        "UPDATE _kboot_locks SET owner_token = ?, lease_epoch = ?, expires_at_ms = ? WHERE name = ? AND lease_epoch = ? AND expires_at_ms <= ?");
    if upd == 0 { let _ = sqlite_tx_rollback_raw(db_h); return -1; }
    let _ = sqlite_bind_text(upd, 1, tok);
    let _ = sqlite_bind_int(upd, 2, next_ep);
    let _ = sqlite_bind_int(upd, 3, exp_ms);
    let _ = sqlite_bind_text(upd, 4, name);
    let _ = sqlite_bind_int(upd, 5, cur_ep);
    let _ = sqlite_bind_int(upd, 6, now_ms);
    let urc = sqlite_step(upd);
    sqlite_finalize(upd);
    if urc != SQLITE_DONE {
        let _ = sqlite_tx_rollback_raw(db_h);
        return -1;
    }
    let chg = sqlite_changes(db_h);
    if chg > 0 {
        if sqlite_tx_commit_raw(db_h) != SQLITE_OK {
            return -1;
        }
        return next_ep;
    }
    let _ = sqlite_tx_rollback_raw(db_h);
    return 0;
}

fn sqlite_lock_release_fast(db_h: u64, name: const u8[:], tok: const u8[:], epoch: i64) -> i32 {
    if !orm_conn_active(db_h) || tok.len == 0 { return 0; }
    let upd = sqlite_prepare_fast(db_h,
        "UPDATE _kboot_locks SET owner_token = '', expires_at_ms = 0 WHERE name = ? AND owner_token = ? AND lease_epoch = ?");
    if upd == 0 { return 0; }
    let _ = sqlite_bind_text(upd, 1, name);
    let _ = sqlite_bind_text(upd, 2, tok);
    let _ = sqlite_bind_int(upd, 3, epoch);
    let urc = sqlite_step(upd);
    sqlite_finalize(upd);
    if urc != SQLITE_DONE { return 0; }
    return if sqlite_changes(db_h) > 0 { 1 } else { 0 };
}

fn sqlite_job_enqueue_fast(db_h: u64, id: const u8[:], queue: const u8[:], job_name: const u8[:],
                           payload: const u8[:], max_retries: i64, batch_id: const u8[:],
                           avail_ms: i64, now_ms: i64) -> i32 {
    let ins = sqlite_prepare_fast(db_h,
        "INSERT INTO _kboot_jobs (id, queue, job_name, payload_json, status, attempts, max_retries, lease_epoch, lease_expires_at_ms, batch_id, chain_next_id, available_at_ms, reserved_at_ms, completed_at_ms, created_at_ms) VALUES (?, ?, ?, ?, 'pending', 0, ?, 0, 0, ?, '', ?, 0, 0, ?)");
    if ins == 0 { return 1; }
    defer sqlite_finalize(ins);
    let _ = sqlite_bind_text(ins, 1, id);
    let _ = sqlite_bind_text(ins, 2, queue);
    let _ = sqlite_bind_text(ins, 3, job_name);
    let _ = sqlite_bind_text(ins, 4, payload);
    let _ = sqlite_bind_int(ins, 5, max_retries);
    let _ = sqlite_bind_text(ins, 6, batch_id);
    let _ = sqlite_bind_int(ins, 7, avail_ms);
    let _ = sqlite_bind_int(ins, 8, now_ms);
    return if sqlite_step(ins) == SQLITE_DONE { 0 } else { 1 };
}

fn sqlite_job_claim_fast(db_h: u64, queue: const u8[:], now_ms: i64, lease_ms: i64,
                         meta_out: i64[3]&, id_out: u8[>..]&, name_out: u8[>..]&,
                         pay_out: u8[>..]&, bat_out: u8[>..]&, chn_out: u8[>..]&) -> i32 {
    if !orm_conn_active(db_h) || lease_ms <= 0 { return -1; }
    if sqlite_tx_begin_raw(db_h) != SQLITE_OK { return -1; }

    let sel = sqlite_prepare_fast(db_h,
        "SELECT id, job_name, payload_json, attempts, max_retries, lease_epoch, batch_id, chain_next_id FROM _kboot_jobs WHERE queue = ? AND status = 'pending' AND available_at_ms <= ? AND attempts < max_retries ORDER BY available_at_ms ASC, created_at_ms ASC LIMIT 1");
    if sel == 0 { let _ = sqlite_tx_rollback_raw(db_h); return -1; }
    let _ = sqlite_bind_text(sel, 1, queue);
    let _ = sqlite_bind_int(sel, 2, now_ms);
    let src = sqlite_step(sel);
    if src != SQLITE_ROW {
        sqlite_finalize(sel);
        let _ = sqlite_tx_rollback_raw(db_h);
        return if src == SQLITE_DONE { 0 } else { -1 };
    }
    id_out.clear(); name_out.clear(); pay_out.clear(); bat_out.clear(); chn_out.clear();
    let _ = sqlite_col_text(sel, 0, id_out);
    let _ = sqlite_col_text(sel, 1, name_out);
    let _ = sqlite_col_text(sel, 2, pay_out);
    let att = sqlite_col_int(sel, 3);
    let max_r = sqlite_col_int(sel, 4);
    let cur_ep = sqlite_col_int(sel, 5);
    let _ = sqlite_col_text(sel, 6, bat_out);
    let _ = sqlite_col_text(sel, 7, chn_out);
    sqlite_finalize(sel);

    let next_ep = cur_ep + 1;
    let next_att = att + 1;
    let lease_exp = orm_sat_exp_ms(now_ms, lease_ms);
    let upd = sqlite_prepare_fast(db_h,
        "UPDATE _kboot_jobs SET status = 'running', attempts = ?, lease_epoch = ?, reserved_at_ms = ?, lease_expires_at_ms = ? WHERE id = ? AND status = 'pending' AND lease_epoch = ?");
    if upd == 0 { let _ = sqlite_tx_rollback_raw(db_h); return -1; }
    let _ = sqlite_bind_int(upd, 1, next_att);
    let _ = sqlite_bind_int(upd, 2, next_ep);
    let _ = sqlite_bind_int(upd, 3, now_ms);
    let _ = sqlite_bind_int(upd, 4, lease_exp);
    let _ = sqlite_bind_text(upd, 5, id_out[..]);
    let _ = sqlite_bind_int(upd, 6, cur_ep);
    let urc = sqlite_step(upd);
    sqlite_finalize(upd);
    if urc != SQLITE_DONE {
        let _ = sqlite_tx_rollback_raw(db_h);
        return -1;
    }

    if sqlite_changes(db_h) > 0 {
        if sqlite_tx_commit_raw(db_h) != SQLITE_OK {
            return -1;
        }
        meta_out[0] = next_att;
        meta_out[1] = max_r;
        meta_out[2] = next_ep;
        return 1;
    }
    let _ = sqlite_tx_rollback_raw(db_h);
    return 0;
}

fn sqlite_job_complete_fast(db_h: u64, id: const u8[:], lease_epoch: i64, now_ms: i64) -> i32 {
    if !orm_conn_active(db_h) { return 0; }
    let upd = sqlite_prepare_fast(db_h,
        "UPDATE _kboot_jobs SET status = 'completed', completed_at_ms = ?, lease_expires_at_ms = 0 WHERE id = ? AND status = 'running' AND lease_epoch = ?");
    if upd == 0 { return 0; }
    let _ = sqlite_bind_int(upd, 1, now_ms);
    let _ = sqlite_bind_text(upd, 2, id);
    let _ = sqlite_bind_int(upd, 3, lease_epoch);
    let urc = sqlite_step(upd);
    sqlite_finalize(upd);
    if urc != SQLITE_DONE { return 0; }
    return if sqlite_changes(db_h) > 0 { 1 } else { 0 };
}

// ---------------------------------------------------------------------------
// High-Level Database Handle & Transactions
// ---------------------------------------------------------------------------

struct Db {
    handle: u64 = 0,
    driver: u8[..15] = "sqlite",
}

fn db_open_sqlite(path: const u8[:], readonly: bool = false) -> Db, kboot_ddd::DomainError {
    var err: u8[>..] = [];
    let h = sqlite_open_raw(path, err, readonly);
    if h == 0 {
        return Db { .. }, kboot_ddd::err_infra("db_open_failed", err[..]);
    }
    return Db { handle: h, driver: "sqlite" }, kboot_ddd::ok_err();
}

fn db_open_postgres(host: const u8[:], port: i32, user: const u8[:], password: const u8[:],
                    database: const u8[:]) -> Db, kboot_ddd::DomainError {
    return db_open_postgres_ssl(host, port, user, password, database, PG_SSL_DISABLE, "");
}

fn db_open_postgres_ssl(host: const u8[:], port: i32, user: const u8[:], password: const u8[:],
                        database: const u8[:], ssl_mode: i32, ca_path: const u8[:]) -> Db, kboot_ddd::DomainError {
    let eff_port = if port > 0 { port } else { 5432 };
    var tls_ch = tls::Channel { .. };
    var tls_on = false;
    var sock: i64 = -1;
    if ssl_mode == PG_SSL_DISABLE {
        sock = pg_connect_ex(host, eff_port, user, password, database, 5000, true);
    } else {
        var ca_der: u8[>..] = [];
        if ca_path.len > 0 && !pg_load_pem_cert_der(ca_path, ca_der) {
            return Db { .. }, kboot_ddd::err_validation("sslrootcert", "failed to load postgresql sslrootcert");
        }
        var h_own: u8[>..] = []; h_own.append(host);
        var u_own: u8[>..] = []; u_own.append(user);
        var p_own: u8[>..] = []; p_own.append(password);
        var d_own: u8[>..] = []; d_own.append(database);
        var tc = PgTlsConn { .. };
        let ok = pg_connect_tls_async(h_own[..], eff_port, u_own[..], p_own[..], d_own[..], ssl_mode, ca_der[..], 5000, true, tc).join();
        if ok && tc.sock > 0 {
            sock = tc.sock;
            tls_on = tc.tls_active;
            tls_ch = tc.ch;
            tc.sock = -1;
            tc.tls_active = false;
        }
    }
    if sock <= 0 {
        return Db { .. }, kboot_ddd::err_infra("db_open_failed", "postgresql connection or authentication failed");
    }
    let mu = ffi::mutex_new();
    orm_lock_acquire();
    var slot_idx: i64 = -1;
    for i in ORM_POOL_CAP {
        if !g_orm_pool[i].active {
            // Allocate only for a real PostgreSQL connection, before publishing
            // its slot. Statement preparation must be safe in async disposal.
            pg_ensure_init_locked();
            g_pg_tls[i] = tls_ch;
            g_orm_pool[i] = SqliteConnSlot {
                active: true,
                is_pg: true,
                raw_db: 0,
                pg_sock: sock,
                pg_changes: 0,
                pg_in_tx: false,
                pg_tls_active: tls_on,
                pg_ssl_mode: ssl_mode,
                pg_ca_path: kboot_ddd::clip(ca_path, 255),
                pg_last_err: "",
                pg_host: kboot_ddd::clip(host, 127),
                pg_port: eff_port,
                pg_user: kboot_ddd::clip(user, 63),
                pg_pass: kboot_ddd::clip(password, 127),
                pg_db: kboot_ddd::clip(database, 63),
                mu: mu,
                tx_depth: 0,
                ..
            };
            slot_idx = i;
            break;
        }
    }
    orm_lock_release();
    if slot_idx < 0 {
        if mu != 0 { ffi::mutex_free(mu); }
        tls::reset(tls_ch);
        net::close(sock);
        return Db { .. }, kboot_ddd::err_infra("db_open_failed", "kboot_orm connection pool full (max 256)");
    }
    return Db { handle: (slot_idx + 1) as u64, driver: "postgres" }, kboot_ddd::ok_err();
}

fn db_open_url(url: const u8[:]) -> Db, kboot_ddd::DomainError {
    if starts_with(url, "postgres://") || starts_with(url, "postgresql://") {
        var host: u8[>..] = [];
        var port: i32 = 5432;
        var user: u8[>..] = [];
        var pass: u8[>..] = [];
        var dbname: u8[>..] = [];
        if !pg_parse_url(url, host, port, user, pass, dbname) {
            return Db { .. }, kboot_ddd::err_validation("url", "invalid postgresql connection URL");
        }
        var ssl_mode: i32 = PG_SSL_DISABLE;
        var ca_path: u8[>..] = [];
        if !pg_parse_url_ssl(url, ssl_mode, ca_path) {
            return Db { .. }, kboot_ddd::err_validation("sslmode", "unsupported postgresql sslmode");
        }
        return db_open_postgres_ssl(host[..], port, user[..], pass[..], dbname[..], ssl_mode, ca_path[..]);
    }
    if starts_with(url, "sqlite://") {
        return db_open_sqlite(url[9..]);
    }
    if starts_with(url, "file:") {
        return db_open_sqlite(url[5..]);
    }
    return db_open_sqlite(url);
}

fn db_close(db: Db&) {
    if db.handle != 0 {
        sqlite_close_raw(db.handle);
        db.handle = 0;
    }
}

fn db_exec(db: const Db&, sql: const u8[:]) -> kboot_ddd::DomainError {
    if db.handle == 0 { return kboot_ddd::err_infra("db_closed", "database handle is closed"); }
    var err: u8[>..] = [];
    let rc = sqlite_exec_raw(db.handle, sql, err);
    if rc != 0 {
        return kboot_ddd::err_infra("db_exec_failed", err[..]);
    }
    return kboot_ddd::ok_err();
}

fn db_prepare(db: const Db&, sql: const u8[:]) -> u64, kboot_ddd::DomainError {
    if db.handle == 0 { return 0, kboot_ddd::err_infra("db_closed", "database handle is closed"); }
    var err: u8[>..] = [];
    let stmt = sqlite_prepare_raw(db.handle, sql, err);
    if stmt == 0 {
        return 0, kboot_ddd::err_infra("db_prepare_failed", err[..]);
    }
    return stmt, kboot_ddd::ok_err();
}

// Zero-DomainError cached prepare for hot-path handlers (returns 0 on error).
fn db_prepare_fast(db: const Db&, sql: const u8[:]) -> u64 {
    if db.handle == 0 { return 0; }
    return sqlite_prepare_fast(db.handle, sql);
}

// Single-FFI cached scalar text lookup by i64 key (eliminates 4 FFI crossings on common PK lookups).
fn db_query_text_i64(db: const Db&, sql: const u8[:], id_param: i64, col_idx: i32, out: u8[>..]&) -> bool {
    if db.handle == 0 { return false; }
    return sqlite_query_text_i64(db.handle, sql, id_param, col_idx, out) == 1;
}

// Single-FFI cached JSON object lookup by i64 key.
fn db_query_row_json_i64(db: const Db&, sql: const u8[:], id_param: i64, out: u8[>..]&) -> bool {
    if db.handle == 0 { return false; }
    return sqlite_query_row_json_i64(db.handle, sql, id_param, out) == 1;
}

// Single-FFI cached multi-row JSON array query.
fn db_query_rows_json(db: const Db&, sql: const u8[:], out: u8[>..]&) -> i64 {
    if db.handle == 0 { return -1; }
    return sqlite_query_rows_json(db.handle, sql, out);
}

fn db_begin(db: const Db&) -> kboot_ddd::DomainError {
    if sqlite_tx_begin_raw(db.handle) != SQLITE_OK {
        var msg: u8[>..] = [];
        let _ = sqlite_errmsg(db.handle, msg);
        return kboot_ddd::err_infra("db_begin_failed", if msg.len > 0 { msg[..] } else { "BEGIN IMMEDIATE failed" });
    }
    return kboot_ddd::ok_err();
}

fn db_commit(db: const Db&) -> kboot_ddd::DomainError {
    var msg: u8[>..] = [];
    if sqlite_tx_commit_with_err(db.handle, msg) != SQLITE_OK {
        return kboot_ddd::err_infra("db_commit_failed", if msg.len > 0 { msg[..] } else { "COMMIT failed" });
    }
    return kboot_ddd::ok_err();
}

fn db_rollback(db: const Db&) -> kboot_ddd::DomainError {
    if sqlite_tx_rollback_raw(db.handle) != SQLITE_OK {
        var msg: u8[>..] = [];
        let _ = sqlite_errmsg(db.handle, msg);
        return kboot_ddd::err_infra("db_rollback_failed", if msg.len > 0 { msg[..] } else { "ROLLBACK failed" });
    }
    return kboot_ddd::ok_err();
}

// Enterprise SQL identifier validator (strict [A-Za-z_][A-Za-z0-9_]*, blocks SQL injection in DDL/Savepoints).
checkfree fn is_safe_sql_ident(name: const u8[:]) -> bool {
    guard name.len > 0 && name.len <= 63 else { return false; }
    let c0 = name[0];
    let ok0 = (c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || c0 == '_';
    guard ok0 else { return false; }
    for i in 0..name.len {
        let c = name[i];
        let ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
        if !ok { return false; }
    }
    return true;
}

// Nested ACID transactions via Savepoints (supports both SQLite and PostgreSQL).
fn db_savepoint(db: const Db&, name: const u8[:]) -> kboot_ddd::DomainError {
    if !is_safe_sql_ident(name) { return kboot_ddd::err_validation("savepoint", "invalid SQL savepoint identifier"); }
    if !orm_conn_active(db.handle) { return kboot_ddd::err_infra("db_closed", "database closed"); }
    var sql: u8[>..] = [];
    format(sql, "SAVEPOINT ", name, ";");
    let ex = db_exec(db, sql[..]);
    if kboot_ddd::is_err(ex) { return kboot_ddd::err_infra("savepoint_failed", ex.message[..]); }
    let idx = (db.handle - 1) as i64;
    if !orm_in_autocommit(db.handle) && g_orm_pool[idx].tx_depth == 0 {
        g_orm_pool[idx].tx_depth = 1;
    }
    return kboot_ddd::ok_err();
}

fn db_release_savepoint(db: const Db&, name: const u8[:]) -> kboot_ddd::DomainError {
    if !is_safe_sql_ident(name) { return kboot_ddd::err_validation("savepoint", "invalid SQL savepoint identifier"); }
    if !orm_conn_active(db.handle) { return kboot_ddd::err_infra("db_closed", "database closed"); }
    var sql: u8[>..] = [];
    format(sql, "RELEASE SAVEPOINT ", name, ";");
    let ex = db_exec(db, sql[..]);
    if kboot_ddd::is_err(ex) { return kboot_ddd::err_infra("savepoint_release_failed", ex.message[..]); }
    let idx = (db.handle - 1) as i64;
    if orm_in_autocommit(db.handle) {
        g_orm_pool[idx].tx_depth = 0;
    }
    return kboot_ddd::ok_err();
}

fn db_rollback_to(db: const Db&, name: const u8[:]) -> kboot_ddd::DomainError {
    if !is_safe_sql_ident(name) { return kboot_ddd::err_validation("savepoint", "invalid SQL savepoint identifier"); }
    if !orm_conn_active(db.handle) { return kboot_ddd::err_infra("db_closed", "database closed"); }
    var sql: u8[>..] = [];
    format(sql, "ROLLBACK TO SAVEPOINT ", name, ";");
    let ex = db_exec(db, sql[..]);
    if kboot_ddd::is_err(ex) { return kboot_ddd::err_infra("savepoint_rollback_failed", ex.message[..]); }
    return kboot_ddd::ok_err();
}

fn stmt_text(stmt: u64, col: i32, out: u8[>..]&) {
    let _ = sqlite_col_text(stmt, col, out);
}

// Serialize current SQLite result row as a JSON object via single-call native FFI.
fn row_to_json(stmt: u64, out: u8[>..]&) {
    sqlite_row_json(stmt, out);
}

// Step and serialize all remaining rows from `stmt` as a JSON array in Pure K via direct extern sqlite3.
fn rows_to_json(stmt: u64, out: u8[>..]&) -> i64 {
    return sqlite_rows_json(stmt, out);
}

fn db_cache_hits(db: const Db&) -> i64 {
    return sqlite_cache_hits(db.handle);
}

fn db_cache_misses(db: const Db&) -> i64 {
    return sqlite_cache_misses(db.handle);
}

// Optimistic Concurrency Control CAS update for DDD Aggregate tables having (id, version).
// Atomically advances version from `meta.loaded_version` -> `meta.version` ONLY if unchanged.
fn db_cas_version(db: const Db&, table: const u8[:], meta: kboot_ddd::AggregateMeta&) -> kboot_ddd::DomainError {
    if !is_safe_sql_ident(table) {
        return kboot_ddd::err_validation("table", "invalid SQL table identifier");
    }
    if meta.version <= meta.loaded_version {
        return kboot_ddd::err_invariant("version_not_incremented", "aggregate version must be touched before CAS persist");
    }
    var sql: u8[>..] = [];
    format(sql, "UPDATE ", table, " SET version = ?, updated_at_ms = ? WHERE id = ? AND version = ?");
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return err; }
    let _ = sqlite_bind_int(stmt, 1, meta.version);
    let _ = sqlite_bind_int(stmt, 2, meta.updated_at_ms);
    let _ = sqlite_bind_text(stmt, 3, meta.id[..]);
    let _ = sqlite_bind_int(stmt, 4, meta.loaded_version);
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE {
        return kboot_ddd::err_infra("cas_update_failed", "optimistic lock CAS statement failed");
    }
    if sqlite_changes(db.handle) == 0 {
        return kboot_ddd::err_concurrency("aggregate was modified concurrently (CAS version mismatch)");
    }
    // Only advance loaded_version immediately in autocommit mode (covers both BEGIN and top-level SAVEPOINT);
    // inside explicit transactions callers advance via aggregate_mark_persisted(meta) after db_commit succeeds.
    if orm_conn_active(db.handle) && orm_in_autocommit(db.handle) {
        kboot_ddd::aggregate_mark_persisted(meta);
    }
    return kboot_ddd::ok_err();
}

// Execute a SELECT statement and serialize all rows as a JSON array.
fn query_json_array(stmt: u64, out: u8[>..]&) -> i64 {
    return sqlite_rows_json(stmt, out);
}

// ---------------------------------------------------------------------------
// Compile-Time Schema DDL Generator from @Table / @Column / @PrimaryKey Structs
// ---------------------------------------------------------------------------

fn is_pk_field<T>(fname: const u8[:]) -> bool {
    const for <Name, A, M> in decorated<PrimaryKey, T> {
        if Name == fname { return true; }
    }
    return false;
}

fn create_table_sql<T>(out: u8[>..]&) {
    let tbl = decorator_metadata<Table, T>();
    format(out, "CREATE TABLE IF NOT EXISTS ", tbl.name, " (");
    var first = true;
    const for <Name, A, Col> in decorated<Column, T> {
        if !first { out.append(", "); }
        first = false;
        format(out, Col.name, " ", Col.sql_type);
        if is_pk_field<T>(Name) {
            out.append(" PRIMARY KEY");
        } else if !Col.nullable {
            out.append(" NOT NULL");
        }
    }
    out.append(");");
}

// ---------------------------------------------------------------------------
// Fluent Parameterized Query Builder
// ---------------------------------------------------------------------------

struct WhereClause {
    column: u8[..63] = "",
    op: u8[..15] = "=",
    kind: i32 = 0, // 0=comparison, 1=IN list, 2=empty-IN FALSE sentinel
    param_idx: i64 = 0,
    param_count: i64 = 1,
    is_int: bool = false,
    int_val: i64 = 0,
}

root struct QueryBuilder {
    table: u8[..63] = "",
    columns: u8[..255] = "*",
    order_col: u8[..63] = "",
    order_desc: bool = false,
    limit_val: i64 = -1,
    offset_val: i64 = -1,
    has_overflow_ident: bool = false,
    wheres: WhereClause[>..<] = [],
    binds_off: i64[>..<] = [],
    binds_len: i64[>..<] = [],
    binds_arena: u8[>..] = [],
}

fn qb_from(qb: QueryBuilder&, table: const u8[:]) {
    qb.has_overflow_ident = table.len > 63;
    qb.table = kboot_ddd::clip(table, 63);
    qb.columns = "*";
    qb.order_col = "";
    qb.order_desc = false;
    qb.limit_val = -1;
    qb.offset_val = -1;
    qb.wheres.clear();
    qb.binds_off.clear();
    qb.binds_len.clear();
    qb.binds_arena.clear();
}

fn qb_select(qb: QueryBuilder&, cols: const u8[:]) {
    if cols.len > 255 { qb.has_overflow_ident = true; }
    qb.columns = kboot_ddd::clip(cols, 255);
}

fn qb_where(qb: QueryBuilder&, col: const u8[:], op: const u8[:], val: const u8[:]) {
    if col.len > 63 || op.len > 15 { qb.has_overflow_ident = true; }
    let idx = qb.binds_off.len;
    qb.binds_off.push(qb.binds_arena.len);
    qb.binds_len.push(val.len);
    qb.binds_arena.append(val);
    qb.wheres.push(WhereClause {
        column: kboot_ddd::clip(col, 63),
        op: kboot_ddd::clip(op, 15),
        kind: 0,
        param_idx: idx,
        param_count: 1,
        is_int: false,
        int_val: 0,
    });
}

fn qb_where_int(qb: QueryBuilder&, col: const u8[:], op: const u8[:], val: i64) {
    if col.len > 63 || op.len > 15 { qb.has_overflow_ident = true; }
    qb.wheres.push(WhereClause {
        column: kboot_ddd::clip(col, 63),
        op: kboot_ddd::clip(op, 15),
        kind: 0,
        param_idx: -1,
        param_count: 1,
        is_int: true,
        int_val: val,
    });
}

// Parameterized `col IN (?, ?, ...)` clause from comma-separated values.
fn qb_where_in(qb: QueryBuilder&, col: const u8[:], csv_vals: const u8[:]) {
    if col.len > 63 { qb.has_overflow_ident = true; }
    let start_idx = qb.binds_off.len;
    var count: i64 = 0;
    var pos: i64 = 0;
    while pos <= csv_vals.len {
        let comma = find(csv_vals[pos..], ",");
        let end = if comma < 0 { csv_vals.len } else { pos + comma };
        let item = trim(csv_vals[pos..end]);
        if item.len > 0 {
            qb.binds_off.push(qb.binds_arena.len);
            qb.binds_len.push(item.len);
            qb.binds_arena.append(item);
            count += 1;
        }
        if comma < 0 { break; }
        pos = end + 1;
    }
    if count == 0 {
        qb.wheres.push(WhereClause {
            column: kboot_ddd::clip(col, 63),
            op: "",
            kind: 2,
            param_idx: -1,
            param_count: 0,
            is_int: false,
            int_val: 0,
        });
        return;
    }
    qb.wheres.push(WhereClause {
        column: kboot_ddd::clip(col, 63),
        op: "IN",
        kind: 1,
        param_idx: start_idx,
        param_count: count,
        is_int: false,
        int_val: 0,
    });
}

fn qb_order_by(qb: QueryBuilder&, col: const u8[:], desc: bool) {
    if col.len > 63 { qb.has_overflow_ident = true; }
    qb.order_col = kboot_ddd::clip(col, 63);
    qb.order_desc = desc;
}

fn qb_limit(qb: QueryBuilder&, n: i64) { qb.limit_val = n; }
fn qb_offset(qb: QueryBuilder&, n: i64) { qb.offset_val = n; }

checkfree fn is_safe_sql_op(op: const u8[:]) -> bool {
    return op == "=" || op == "!=" || op == "<>" ||
           op == "<" || op == "<=" || op == ">" || op == ">=" ||
           op == "LIKE" || op == "NOT LIKE";
}

checkfree fn is_safe_sql_alias(alias: const u8[:]) -> bool {
    if alias.len >= 3 && alias[0] == '"' && alias[alias.len - 1] == '"' {
        return is_safe_sql_ident(alias[1..alias.len - 1]);
    }
    return is_safe_sql_ident(alias);
}

fn is_safe_sql_col_expr(expr: const u8[:]) -> bool {
    if is_safe_sql_ident(expr) { return true; }
    // Safe non-negative integer literal (e.g. `1 AS can_manage`)
    var all_digits = expr.len > 0 && expr.len <= 18;
    for c in expr {
        if c < '0' || c > '9' { all_digits = false; break; }
    }
    if all_digits { return true; }
    // Safe single-quoted enum/tag literal (e.g. `'action' AS kind`, `'workspace_file' AS source_type`)
    if expr.len >= 2 && expr.len <= 64 && expr[0] == '\'' && expr[expr.len - 1] == '\'' {
        for i in 1..expr.len - 1 {
            let c = expr[i];
            let ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                     c == '_' || c == '-' || c == '.';
            if !ok { return false; }
        }
        return true;
    }
    // Safe allowlisted single-arg scalar/aggregate function (e.g. `LENGTH(content)`)
    let lp = find(expr, "(");
    if lp > 0 && expr[expr.len - 1] == ')' {
        let fname = expr[..lp];
        let arg = trim(expr[lp + 1..expr.len - 1]);
        let fn_ok = fname == "LENGTH" || fname == "LOWER" || fname == "UPPER" ||
                    fname == "COUNT" || fname == "MAX" || fname == "MIN" || fname == "SUM";
        if fn_ok && (is_safe_sql_ident(arg) || (fname == "COUNT" && arg == "*")) {
            return true;
        }
    }
    return false;
}

fn is_safe_sql_col_list(cols: const u8[:]) -> bool {
    let t = trim(cols);
    if t.len == 0 { return false; }
    if t == "*" { return true; }
    var pos: i64 = 0;
    while pos <= t.len {
        let comma = find(t[pos..], ",");
        let end = if comma < 0 { t.len } else { pos + comma };
        let col = trim(t[pos..end]);
        let as_pos = find(col, " AS ");
        if as_pos > 0 {
            if !is_safe_sql_col_expr(trim(col[..as_pos])) || !is_safe_sql_alias(trim(col[as_pos + 4..])) { return false; }
        } else if !is_safe_sql_col_expr(col) {
            return false;
        }
        if comma < 0 { break; }
        pos = end + 1;
    }
    return true;
}

fn qb_validate(qb: const QueryBuilder&) -> kboot_ddd::DomainError {
    if qb.has_overflow_ident {
        return kboot_ddd::err_validation("identifier", "SQL identifier exceeded maximum length");
    }
    if !is_safe_sql_ident(qb.table[..]) {
        return kboot_ddd::err_validation("table", "invalid SQL table identifier");
    }
    if !is_safe_sql_col_list(qb.columns[..]) {
        return kboot_ddd::err_validation("columns", "invalid SQL column list");
    }
    if qb.order_col.len > 0 && !is_safe_sql_ident(qb.order_col[..]) {
        return kboot_ddd::err_validation("order_col", "invalid SQL order column identifier");
    }
    for i in qb.wheres.len {
        let w = qb.wheres[i];
        if w.kind == 2 {
            if !is_safe_sql_ident(w.column[..]) {
                return kboot_ddd::err_validation("column", "invalid SQL column identifier");
            }
            continue;
        }
        if w.kind == 1 {
            if w.param_count <= 0 || !is_safe_sql_ident(w.column[..]) {
                return kboot_ddd::err_validation("column", "invalid SQL IN clause");
            }
            continue;
        }
        if !is_safe_sql_op(w.op[..]) {
            return kboot_ddd::err_validation("op", "invalid SQL comparison operator");
        }
        if !is_safe_sql_ident(w.column[..]) {
            return kboot_ddd::err_validation("column", "invalid SQL column identifier");
        }
    }
    return kboot_ddd::ok_err();
}

fn qb_append_where_sql(qb: const QueryBuilder&, sql_out: u8[>..]&) {
    if qb.wheres.len == 0 { return; }
    sql_out.append(" WHERE ");
    for i in qb.wheres.len {
        if i > 0 { sql_out.append(" AND "); }
        let w = qb.wheres[i];
        if w.kind == 2 {
            sql_out.append("1 = 0");
        } else if w.kind == 1 {
            format(sql_out, w.column[..], " IN (");
            for j in w.param_count {
                if j > 0 { sql_out.append(", "); }
                sql_out.push('?');
            }
            sql_out.push(')');
        } else {
            format(sql_out, w.column[..], " ", w.op[..], " ?");
        }
    }
}

fn qb_bind_all(stmt: u64, qb: const QueryBuilder&) {
    var bind_pos: i32 = 1;
    for i in qb.wheres.len {
        let w = qb.wheres[i];
        if w.kind == 2 { continue; }
        if w.is_int {
            let _ = sqlite_bind_int(stmt, bind_pos, w.int_val);
            bind_pos += 1;
        } else {
            for j in w.param_count {
                let bi = w.param_idx + j;
                let off = qb.binds_off[bi];
                let ln = qb.binds_len[bi];
                let _ = sqlite_bind_text(stmt, bind_pos, qb.binds_arena[off..off + ln]);
                bind_pos += 1;
            }
        }
    }
}

fn qb_build_select(qb: const QueryBuilder&, sql_out: u8[>..]&) {
    if kboot_ddd::is_err(qb_validate(qb)) { return; }
    format(sql_out, "SELECT ", qb.columns[..], " FROM ", qb.table[..]);
    qb_append_where_sql(qb, sql_out);
    if qb.order_col.len > 0 {
        format(sql_out, " ORDER BY ", qb.order_col[..], if qb.order_desc { " DESC" } else { " ASC" });
    }
    if qb.limit_val >= 0 {
        format(sql_out, " LIMIT ", qb.limit_val);
    } else if qb.offset_val >= 0 {
        sql_out.append(" LIMIT -1");
    }
    if qb.offset_val >= 0 { format(sql_out, " OFFSET ", qb.offset_val); }
}

fn qb_exec_json(db: const Db&, qb: const QueryBuilder&, json_out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    let ev = qb_validate(qb);
    if kboot_ddd::is_err(ev) { return 0, ev; }
    var sql: u8[>..] = [];
    qb_build_select(qb, sql);
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return 0, err; }
    defer sqlite_finalize(stmt);
    qb_bind_all(stmt, qb);
    let count = query_json_array(stmt, json_out);
    if count < 0 { return 0, kboot_ddd::err_infra("qb_query_failed", "query execution failed"); }
    return count, kboot_ddd::ok_err();
}

fn qb_count(db: const Db&, qb: const QueryBuilder&) -> i64, kboot_ddd::DomainError {
    let ev = qb_validate(qb);
    if kboot_ddd::is_err(ev) { return 0, ev; }
    var sql: u8[>..] = [];
    format(sql, "SELECT COUNT(*) FROM ", qb.table[..]);
    qb_append_where_sql(qb, sql);
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return 0, err; }
    defer sqlite_finalize(stmt);
    qb_bind_all(stmt, qb);
    let rc = sqlite_step(stmt);
    if rc == SQLITE_ROW {
        return sqlite_col_int(stmt, 0), kboot_ddd::ok_err();
    }
    if rc != SQLITE_DONE { return 0, kboot_ddd::err_infra("qb_count_failed", "count query failed"); }
    return 0, kboot_ddd::ok_err();
}

fn qb_first_json(db: const Db&, qb: const QueryBuilder&, json_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    let ev = qb_validate(qb);
    if kboot_ddd::is_err(ev) { return false, ev; }
    var sql: u8[>..] = [];
    format(sql, "SELECT ", qb.columns[..], " FROM ", qb.table[..]);
    qb_append_where_sql(qb, sql);
    if qb.order_col.len > 0 {
        format(sql, " ORDER BY ", qb.order_col[..], if qb.order_desc { " DESC" } else { " ASC" });
    }
    sql.append(" LIMIT 1");
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return false, err; }
    defer sqlite_finalize(stmt);
    qb_bind_all(stmt, qb);
    let rc = sqlite_step(stmt);
    if rc == SQLITE_ROW {
        row_to_json(stmt, json_out);
        return true, kboot_ddd::ok_err();
    }
    if rc != SQLITE_DONE { return false, kboot_ddd::err_infra("qb_first_failed", "first-row query failed"); }
    return false, kboot_ddd::ok_err();
}

fn qb_delete(db: const Db&, qb: const QueryBuilder&) -> i64, kboot_ddd::DomainError {
    let ev = qb_validate(qb);
    if kboot_ddd::is_err(ev) { return 0, ev; }
    var sql: u8[>..] = [];
    format(sql, "DELETE FROM ", qb.table[..]);
    qb_append_where_sql(qb, sql);
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return 0, err; }
    defer sqlite_finalize(stmt);
    qb_bind_all(stmt, qb);
    if sqlite_step(stmt) != SQLITE_DONE {
        return 0, kboot_ddd::err_infra("qb_delete_failed", "delete query failed");
    }
    return sqlite_changes(db.handle), kboot_ddd::ok_err();
}

// Structured paginator: emits `{"data":[...],"meta":{"total":T,"page":P,"per_page":K,"last_page":L}}`.
fn qb_paginate_json(db: const Db&, qb: QueryBuilder&, page: i64, per_page: i64,
                    json_out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    let p = if page < 1 { 1 } else { page };
    let pp = clamp(per_page, 1, 500);
    let total, ec = qb_count(db, qb);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    let last_page = if total <= 0 { 1 } else { (total + pp - 1) / pp };
    if (p - 1) > (kboot_ddd::I64_MAX_VAL / pp) {
        return 0, kboot_ddd::err_validation("page", "pagination offset overflow");
    }
    qb.limit_val = pp;
    qb.offset_val = (p - 1) * pp;

    json_out.append("{\"data\":");
    let count, eq = qb_exec_json(db, qb, json_out);
    if kboot_ddd::is_err(eq) { return 0, eq; }
    format(json_out, ",\"meta\":{\"total\":", total, ",\"page\":", p, ",\"per_page\":", pp, ",\"last_page\":", last_page, "}}");
    return count, kboot_ddd::ok_err();
}

// Fluent UFCS Chaining API on `QueryBuilder&` (zero-copy `-> QueryBuilder&`)
fn from(qb: QueryBuilder&, table: const u8[:]) -> QueryBuilder& {
    qb_from(qb, table);
    return qb;
}

fn select(qb: QueryBuilder&, cols: const u8[:]) -> QueryBuilder& {
    qb_select(qb, cols);
    return qb;
}

fn where(qb: QueryBuilder&, col: const u8[:], op: const u8[:], val: const u8[:]) -> QueryBuilder& {
    qb_where(qb, col, op, val);
    return qb;
}

fn where_eq(qb: QueryBuilder&, col: const u8[:], val: const u8[:]) -> QueryBuilder& {
    qb_where(qb, col, "=", val);
    return qb;
}

fn where_int(qb: QueryBuilder&, col: const u8[:], op: const u8[:], val: i64) -> QueryBuilder& {
    qb_where_int(qb, col, op, val);
    return qb;
}

fn where_in(qb: QueryBuilder&, col: const u8[:], csv_vals: const u8[:]) -> QueryBuilder& {
    qb_where_in(qb, col, csv_vals);
    return qb;
}

fn order_by(qb: QueryBuilder&, col: const u8[:], desc: bool = false) -> QueryBuilder& {
    qb_order_by(qb, col, desc);
    return qb;
}

fn limit(qb: QueryBuilder&, n: i64) -> QueryBuilder& {
    qb_limit(qb, n);
    return qb;
}

fn offset(qb: QueryBuilder&, n: i64) -> QueryBuilder& {
    qb_offset(qb, n);
    return qb;
}

fn validate(qb: const QueryBuilder&) -> kboot_ddd::DomainError {
    return qb_validate(qb);
}

fn build_select(qb: const QueryBuilder&, sql_out: u8[>..]&) {
    qb_build_select(qb, sql_out);
}

fn exec_json(qb: const QueryBuilder&, db: const Db&, json_out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    return qb_exec_json(db, qb, json_out);
}

fn first_json(qb: const QueryBuilder&, db: const Db&, json_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    return qb_first_json(db, qb, json_out);
}

fn count(qb: const QueryBuilder&, db: const Db&) -> i64, kboot_ddd::DomainError {
    return qb_count(db, qb);
}

fn delete(qb: const QueryBuilder&, db: const Db&) -> i64, kboot_ddd::DomainError {
    return qb_delete(db, qb);
}

fn paginate_json(qb: QueryBuilder&, db: const Db&, page: i64, per_page: i64,
                 json_out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    return qb_paginate_json(db, qb, page, per_page, json_out);
}

// Conditional & ergonomic fluent QueryBuilder helpers
fn where_if(qb: QueryBuilder&, cond: bool, col: const u8[:], op: const u8[:], val: const u8[:]) -> QueryBuilder& {
    if cond { qb_where(qb, col, op, val); }
    return qb;
}

fn where_eq_if(qb: QueryBuilder&, cond: bool, col: const u8[:], val: const u8[:]) -> QueryBuilder& {
    if cond { qb_where(qb, col, "=", val); }
    return qb;
}

fn where_int_if(qb: QueryBuilder&, cond: bool, col: const u8[:], op: const u8[:], val: i64) -> QueryBuilder& {
    if cond { qb_where_int(qb, col, op, val); }
    return qb;
}

fn order_asc(qb: QueryBuilder&, col: const u8[:]) -> QueryBuilder& {
    qb_order_by(qb, col, false);
    return qb;
}

fn order_desc(qb: QueryBuilder&, col: const u8[:]) -> QueryBuilder& {
    qb_order_by(qb, col, true);
    return qb;
}

fn page(qb: QueryBuilder&, page_num: i64, per_page: i64) -> QueryBuilder& {
    let p = if page_num < 1 { 1 } else { page_num };
    let pp = clamp(per_page, 1, 500);
    qb.limit_val = pp;
    qb.offset_val = (p - 1) * pp;
    return qb;
}

// Functional scoped transaction & distributed-lock combinators on `Db`
fn exec(db: const Db&, sql: const u8[:]) -> kboot_ddd::DomainError {
    return db_exec(db, sql);
}

fn insert<T>(db: const Db&, model: T) -> kboot_ddd::DomainError {
    return insert_model(db, model);
}

// Scoped transaction: auto-BEGIN, auto-COMMIT on OK, auto-ROLLBACK on any error!
fn transaction<Body>(db: const Db&) -> kboot_ddd::DomainError {
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }
    let res = Body();
    if kboot_ddd::is_err(res) {
        let _ = db_rollback(db);
        return res;
    }
    return db_commit(db);
}

// Scoped fenced distributed lock: acquires lock, runs `Body(lock)`, and ALWAYS releases via `defer`!
fn with_lock<Body>(db: const Db&, name: const u8[:], ttl_ms: i64, now_ms: i64) -> kboot_ddd::DomainError {
    var lck = DistributedLock { .. };
    let acquired, err = lock_acquire(db, name, ttl_ms, now_ms, lck);
    if kboot_ddd::is_err(err) { return err; }
    if !acquired {
        return kboot_ddd::err_conflict("lock_busy", "distributed lock is currently held");
    }
    defer { let _, _ = lock_release(db, lck); }
    return Body(lck);
}

// ---------------------------------------------------------------------------
// Versioned Schema Migration Runner & DDD Transactional Outbox Persistence
// ---------------------------------------------------------------------------

fn init_framework_tables(db: const Db&) -> kboot_ddd::DomainError {
    let e1 = db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_migrations (
            version TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            applied_at_ms BIGINT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS _kboot_outbox (
            event_id TEXT PRIMARY KEY,
            event_type TEXT NOT NULL,
            aggregate_type TEXT NOT NULL,
            aggregate_id TEXT NOT NULL,
            aggregate_version BIGINT NOT NULL,
            correlation_id TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts BIGINT NOT NULL DEFAULT 0,
            lease_epoch BIGINT NOT NULL DEFAULT 0,
            lease_expires_at_ms BIGINT NOT NULL DEFAULT 0,
            available_at_ms BIGINT NOT NULL DEFAULT 0,
            created_at_ms BIGINT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_outbox_status ON _kboot_outbox(status, available_at_ms, created_at_ms);
        """);
    return e1;
}

fn migration_applied(db: const Db&, version: const u8[:]) -> bool {
    let stmt, err = db_prepare(db, "SELECT 1 FROM _kboot_migrations WHERE version = ? LIMIT 1");
    if kboot_ddd::is_err(err) { return false; }
    defer sqlite_finalize(stmt);
    let _ = sqlite_bind_text(stmt, 1, version);
    return sqlite_step(stmt) == SQLITE_ROW;
}

// CREATE TABLE IF NOT EXISTS can still race in PostgreSQL's system catalog.
// Serialize bootstrap, version checks and DDL in the same transaction. SQLite
// already serializes writers with BEGIN IMMEDIATE.
fn begin_migration(db: const Db&) -> kboot_ddd::DomainError {
    let begin = db_begin(db);
    if kboot_ddd::is_err(begin) { return begin; }
    if db.driver[..] == "postgres" {
        let lock = db_exec(db, "SELECT pg_advisory_xact_lock(hashtextextended('kboot.orm.migrations', 0))");
        if kboot_ddd::is_err(lock) {
            let _ = db_rollback(db);
            return lock;
        }
    }
    let err = init_framework_tables(db);
    if kboot_ddd::is_err(err) { let _ = db_rollback(db); }
    return err;
}

// Run a versioned migration idempotently inside a transaction. Returns true if newly applied.
fn run_migration(db: const Db&, version: const u8[:], name: const u8[:], sql: const u8[:]) -> bool, kboot_ddd::DomainError {
    let eb = begin_migration(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    if migration_applied(db, version) {
        let _ = db_rollback(db);
        return false, kboot_ddd::ok_err();
    }
    let ex = db_exec(db, sql);
    if kboot_ddd::is_err(ex) {
        let _ = db_rollback(db);
        return false, ex;
    }
    let stmt, ep = db_prepare(db, "INSERT INTO _kboot_migrations (version, name, applied_at_ms) VALUES (?, ?, ?)");
    if kboot_ddd::is_err(ep) {
        let _ = db_rollback(db);
        return false, ep;
    }
    let _ = sqlite_bind_text(stmt, 1, version);
    let _ = sqlite_bind_text(stmt, 2, name);
    let _ = sqlite_bind_int(stmt, 3, kboot_ddd::now_ms());
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE {
        let _ = db_rollback(db);
        return false, kboot_ddd::err_infra("migration_record_failed", "failed to record migration version");
    }
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return false, ec; }
    return true, kboot_ddd::ok_err();
}

// Enterprise drift-protected migration runner: verifies checksum of already-applied migrations.
fn run_migration_checked(db: const Db&, version: const u8[:], name: const u8[:],
                         sql: const u8[:], checksum: const u8[:]) -> bool, kboot_ddd::DomainError {
    let eb = begin_migration(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    let e_tbl = db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_migration_checksums (
            version TEXT PRIMARY KEY,
            checksum TEXT NOT NULL
        );
        """);
    if kboot_ddd::is_err(e_tbl) {
        let _ = db_rollback(db);
        return false, e_tbl;
    }
    if migration_applied(db, version) {
        let sel, es = db_prepare(db, "SELECT checksum FROM _kboot_migration_checksums WHERE version = ? LIMIT 1");
        if kboot_ddd::is_err(es) {
            let _ = db_rollback(db);
            return false, es;
        }
        let _ = sqlite_bind_text(sel, 1, version);
        let src = sqlite_step(sel);
        var recorded: u8[>..] = [];
        if src == SQLITE_ROW {
            let _ = sqlite_col_text(sel, 0, recorded);
        }
        sqlite_finalize(sel);
        let _ = db_rollback(db);
        if src != SQLITE_ROW {
            if checksum.len > 0 {
                return false, kboot_ddd::err_invariant("migration_checksum_missing",
                    "applied migration has no recorded checksum; refuse to boot with unverified schema");
            }
            return false, kboot_ddd::ok_err();
        }
        if recorded[..] != checksum {
            return false, kboot_ddd::err_invariant("migration_checksum_drift",
                "applied migration checksum changed; refuse to boot with drifted schema");
        }
        return false, kboot_ddd::ok_err();
    }
    let ex = db_exec(db, sql);
    if kboot_ddd::is_err(ex) {
        let _ = db_rollback(db);
        return false, ex;
    }
    let mstmt, emp = db_prepare(db, "INSERT INTO _kboot_migrations (version, name, applied_at_ms) VALUES (?, ?, ?)");
    if kboot_ddd::is_err(emp) {
        let _ = db_rollback(db);
        return false, emp;
    }
    let _ = sqlite_bind_text(mstmt, 1, version);
    let _ = sqlite_bind_text(mstmt, 2, name);
    let _ = sqlite_bind_int(mstmt, 3, kboot_ddd::now_ms());
    let mrc = sqlite_step(mstmt);
    sqlite_finalize(mstmt);
    if mrc != SQLITE_DONE {
        let _ = db_rollback(db);
        return false, kboot_ddd::err_infra("migration_record_failed", "failed to record migration version");
    }
    let ins, ei = db_prepare(db,
        "INSERT INTO _kboot_migration_checksums (version, checksum) VALUES (?, ?) ON CONFLICT(version) DO UPDATE SET checksum = excluded.checksum");
    if kboot_ddd::is_err(ei) {
        let _ = db_rollback(db);
        return false, ei;
    }
    let _ = sqlite_bind_text(ins, 1, version);
    let _ = sqlite_bind_text(ins, 2, checksum);
    let crc = sqlite_step(ins);
    sqlite_finalize(ins);
    if crc != SQLITE_DONE {
        let _ = db_rollback(db);
        return false, kboot_ddd::err_infra("migration_checksum_failed", "failed to record migration checksum");
    }
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) {
        return false, ec;
    }
    return true, kboot_ddd::ok_err();
}

// Roll back an applied versioned migration atomically using `down_sql`. Returns true if rolled back.
fn rollback_migration(db: const Db&, version: const u8[:], down_sql: const u8[:]) -> bool, kboot_ddd::DomainError {
    let eb = begin_migration(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    if !migration_applied(db, version) {
        let _ = db_rollback(db);
        return false, kboot_ddd::ok_err();
    }
    if down_sql.len > 0 {
        let ex = db_exec(db, down_sql);
        if kboot_ddd::is_err(ex) {
            let _ = db_rollback(db);
            return false, ex;
        }
    }
    let stmt, ep = db_prepare(db, "DELETE FROM _kboot_migrations WHERE version = ?");
    if kboot_ddd::is_err(ep) {
        let _ = db_rollback(db);
        return false, ep;
    }
    let _ = sqlite_bind_text(stmt, 1, version);
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE {
        let _ = db_rollback(db);
        return false, kboot_ddd::err_infra("migration_rollback_failed", "failed removing migration record");
    }
    let cdel, ecd = db_prepare(db, "DELETE FROM _kboot_migration_checksums WHERE version = ?");
    if !kboot_ddd::is_err(ecd) {
        let _ = sqlite_bind_text(cdel, 1, version);
        let _ = sqlite_step(cdel);
        sqlite_finalize(cdel);
    }
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) {
        return false, ec;
    }
    return true, kboot_ddd::ok_err();
}

fn list_migrations_json(db: const Db&, out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    let stmt, err = db_prepare(db, "SELECT version, name, applied_at_ms FROM _kboot_migrations ORDER BY version ASC");
    if kboot_ddd::is_err(err) { return 0, err; }
    defer sqlite_finalize(stmt);
    return query_json_array(stmt, out), kboot_ddd::ok_err();
}

// Persist all domain events staged in a DDD UnitOfWork into _kboot_outbox inside the current transaction.
fn flush_uow_outbox(db: const Db&, uow: const kboot_ddd::UnitOfWork&) -> i64, kboot_ddd::DomainError {
    let is_active = match uow.state { Active => true, _ => false };
    if !is_active {
        return 0, kboot_ddd::err_invariant("uow_not_active", "unit of work must be active to flush outbox");
    }
    if !orm_conn_active(db.handle) || orm_in_autocommit(db.handle) {
        return 0, kboot_ddd::err_invariant("no_active_tx", "flush_uow_outbox must run inside an active database transaction");
    }
    if uow.outbox_records.len == 0 { return 0, kboot_ddd::ok_err(); }
    let stmt, err = db_prepare(db, """
        INSERT INTO _kboot_outbox
            (event_id, event_type, aggregate_type, aggregate_id, aggregate_version, correlation_id, payload_json, status, attempts, lease_epoch, lease_expires_at_ms, available_at_ms, created_at_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', 0, 0, 0, 0, ?)
        """);
    if kboot_ddd::is_err(err) { return 0, err; }
    defer sqlite_finalize(stmt);

    var written: i64 = 0;
    for i in uow.outbox_records.len {
        let r = uow.outbox_records[i];
        let payload = kboot_ddd::uow_outbox_payload(uow, i);
        let _ = sqlite_reset(stmt);
        let bound = sqlite_bind_text(stmt, 1, r.event_id[..]) == SQLITE_OK &&
                    sqlite_bind_text(stmt, 2, r.event_type[..]) == SQLITE_OK &&
                    sqlite_bind_text(stmt, 3, r.aggregate_type[..]) == SQLITE_OK &&
                    sqlite_bind_text(stmt, 4, r.aggregate_id[..]) == SQLITE_OK &&
                    sqlite_bind_int(stmt, 5, r.aggregate_version) == SQLITE_OK &&
                    sqlite_bind_text(stmt, 6, r.correlation_id[..]) == SQLITE_OK &&
                    sqlite_bind_text(stmt, 7, payload) == SQLITE_OK &&
                    sqlite_bind_int(stmt, 8, r.occurred_at_ms) == SQLITE_OK;
        if !bound || sqlite_step(stmt) != SQLITE_DONE || sqlite_changes(db.handle) != 1 {
            return written, kboot_ddd::err_infra("outbox_insert_failed", "failed inserting domain event into outbox");
        }
        written += 1;
    }
    return written, kboot_ddd::ok_err();
}

// ---------------------------------------------------------------------------
// Transactional Outbox Relay (Lease-Fenced Claim, Publish, Fail, & Reclaim)
// ---------------------------------------------------------------------------

struct ClaimedOutboxEvent {
    event_id: u8[..63] = "",
    event_type: u8[..127] = "",
    aggregate_type: u8[..63] = "",
    aggregate_id: u8[..63] = "",
    aggregate_version: i64 = 0,
    correlation_id: u8[..63] = "",
    attempts: i64 = 0,
    lease_epoch: i64 = 0,
}

// Reclaim outbox rows whose relay worker crashed before completing its lease.
// Dead-letters poison-pill events that reached `max_attempts` atomically inside one transaction.
fn outbox_reclaim_expired_with_max(db: const Db&, now_ms: i64, max_attempts: i64) -> i64, kboot_ddd::DomainError {
    let lim = if max_attempts > 0 { max_attempts } else { 10 };
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }

    let dl, edl = db_prepare(db, """
        UPDATE _kboot_outbox
        SET status = 'dead_letter', lease_expires_at_ms = 0
        WHERE status = 'publishing' AND lease_expires_at_ms > 0 AND lease_expires_at_ms <= ? AND attempts >= ?
        """);
    if kboot_ddd::is_err(edl) {
        let _ = db_rollback(db);
        return 0, edl;
    }
    let _ = sqlite_bind_int(dl, 1, now_ms);
    let _ = sqlite_bind_int(dl, 2, lim);
    let rc_dl = sqlite_step(dl);
    sqlite_finalize(dl);
    if rc_dl != SQLITE_DONE {
        let _ = db_rollback(db);
        return 0, kboot_ddd::err_infra("outbox_reclaim_failed", "failed dead-lettering expired poison outbox events");
    }
    let dead_cnt = sqlite_changes(db.handle);
    let stmt, err = db_prepare(db, """
        UPDATE _kboot_outbox
        SET status = 'pending', lease_expires_at_ms = 0
        WHERE status = 'publishing' AND lease_expires_at_ms > 0 AND lease_expires_at_ms <= ? AND attempts < ?
        """);
    if kboot_ddd::is_err(err) {
        let _ = db_rollback(db);
        return 0, err;
    }
    let _ = sqlite_bind_int(stmt, 1, now_ms);
    let _ = sqlite_bind_int(stmt, 2, lim);
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE {
        let _ = db_rollback(db);
        return 0, kboot_ddd::err_infra("outbox_reclaim_failed", "failed reclaiming expired outbox leases");
    }
    let reclaimed = dead_cnt + sqlite_changes(db.handle);
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    return reclaimed, kboot_ddd::ok_err();
}

fn outbox_reclaim_expired(db: const Db&, now_ms: i64) -> i64, kboot_ddd::DomainError {
    return outbox_reclaim_expired_with_max(db, now_ms, 10);
}

// Atomically claim the next due pending outbox event with a monotonic lease_epoch fence and bounded max_attempts.
fn outbox_claim_next_bounded(db: const Db&, now_ms: i64, lease_ms: i64, max_attempts: i64,
                             out_ev: ClaimedOutboxEvent&, payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    if lease_ms <= 0 {
        return false, kboot_ddd::err_validation("lease_ms", "outbox lease_ms must be positive");
    }
    let lim = if max_attempts > 0 { max_attempts } else { 10 };
    let lease_exp = orm_sat_exp_ms(now_ms, lease_ms);
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }

    // Sweep any pending rows already at/above this relay's max_attempts so mismatched reclaim thresholds never strand rows
    let dlp, edlp = db_prepare(db,
        "UPDATE _kboot_outbox SET status = 'dead_letter', lease_expires_at_ms = 0 WHERE status = 'pending' AND attempts >= ?");
    if kboot_ddd::is_err(edlp) {
        let _ = db_rollback(db);
        return false, edlp;
    }
    let _ = sqlite_bind_int(dlp, 1, lim);
    let rcdlp = sqlite_step(dlp);
    sqlite_finalize(dlp);
    if rcdlp != SQLITE_DONE {
        let _ = db_rollback(db);
        return false, kboot_ddd::err_infra("outbox_dead_letter_failed", "failed dead-lettering exhausted pending outbox events");
    }
    let swept_dead = sqlite_changes(db.handle);

    let sel, es = db_prepare(db, """
        SELECT event_id, event_type, aggregate_type, aggregate_id, aggregate_version,
               correlation_id, payload_json, attempts, lease_epoch
        FROM _kboot_outbox
        WHERE status = 'pending' AND available_at_ms <= ? AND attempts < ?
        ORDER BY created_at_ms ASC, event_id ASC
        LIMIT 1
        """);
    if kboot_ddd::is_err(es) {
        let _ = db_rollback(db);
        return false, es;
    }
    let _ = sqlite_bind_int(sel, 1, now_ms);
    let _ = sqlite_bind_int(sel, 2, lim);
    let src = sqlite_step(sel);
    if src != SQLITE_ROW {
        sqlite_finalize(sel);
        if src == SQLITE_DONE {
            if swept_dead > 0 {
                let ec_dl = db_commit(db);
                if kboot_ddd::is_err(ec_dl) { return false, ec_dl; }
            } else {
                let _ = db_rollback(db);
            }
            return false, kboot_ddd::ok_err();
        }
        let _ = db_rollback(db);
        return false, kboot_ddd::err_infra("outbox_select_failed", "failed selecting pending outbox event");
    }

    var eid: u8[>..] = []; stmt_text(sel, 0, eid);
    var etype: u8[>..] = []; stmt_text(sel, 1, etype);
    var atype: u8[>..] = []; stmt_text(sel, 2, atype);
    var aid: u8[>..] = []; stmt_text(sel, 3, aid);
    let aver = sqlite_col_int(sel, 4);
    var cid: u8[>..] = []; stmt_text(sel, 5, cid);
    payload_out.clear(); stmt_text(sel, 6, payload_out);
    let next_attempts = sqlite_col_int(sel, 7) + 1;
    let cur_epoch = sqlite_col_int(sel, 8);
    let next_epoch = cur_epoch + 1;
    sqlite_finalize(sel);

    let upd, eu = db_prepare(db, """
        UPDATE _kboot_outbox
        SET status = 'publishing', attempts = ?, lease_epoch = ?, lease_expires_at_ms = ?
        WHERE event_id = ? AND status = 'pending' AND lease_epoch = ?
        """);
    if kboot_ddd::is_err(eu) {
        let _ = db_rollback(db);
        return false, eu;
    }
    let _ = sqlite_bind_int(upd, 1, next_attempts);
    let _ = sqlite_bind_int(upd, 2, next_epoch);
    let _ = sqlite_bind_int(upd, 3, lease_exp);
    let _ = sqlite_bind_text(upd, 4, eid[..]);
    let _ = sqlite_bind_int(upd, 5, cur_epoch);
    let urc = sqlite_step(upd);
    sqlite_finalize(upd);
    if urc != SQLITE_DONE {
        let _ = db_rollback(db);
        return false, kboot_ddd::err_infra("outbox_claim_failed", "failed claiming outbox event");
    }

    let changed = sqlite_changes(db.handle);
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) {
        return false, ec;
    }
    if changed == 0 {
        return false, kboot_ddd::ok_err();
    }

    out_ev = ClaimedOutboxEvent {
        event_id: kboot_ddd::clip(eid[..], 63),
        event_type: kboot_ddd::clip(etype[..], 127),
        aggregate_type: kboot_ddd::clip(atype[..], 63),
        aggregate_id: kboot_ddd::clip(aid[..], 63),
        aggregate_version: aver,
        correlation_id: kboot_ddd::clip(cid[..], 63),
        attempts: next_attempts,
        lease_epoch: next_epoch,
    };
    return true, kboot_ddd::ok_err();
}

fn outbox_claim_next(db: const Db&, now_ms: i64, lease_ms: i64,
                     out_ev: ClaimedOutboxEvent&, payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    return outbox_claim_next_bounded(db, now_ms, lease_ms, 10, out_ev, payload_out);
}

// Mark an outbox event published ONLY if caller still owns its fenced lease_epoch.
fn outbox_mark_published(db: const Db&, ev: ClaimedOutboxEvent) -> bool, kboot_ddd::DomainError {
    let stmt, err = db_prepare(db, """
        UPDATE _kboot_outbox
        SET status = 'published', lease_expires_at_ms = 0
        WHERE event_id = ? AND status = 'publishing' AND lease_epoch = ?
        """);
    if kboot_ddd::is_err(err) { return false, err; }
    let _ = sqlite_bind_text(stmt, 1, ev.event_id[..]);
    let _ = sqlite_bind_int(stmt, 2, ev.lease_epoch);
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE {
        return false, kboot_ddd::err_infra("outbox_publish_failed", "failed marking outbox event published");
    }
    return sqlite_changes(db.handle) > 0, kboot_ddd::ok_err();
}

// Fail an outbox publish attempt (fenced by lease_epoch): retries with backoff or dead-letters.
fn outbox_mark_failed(db: const Db&, ev: ClaimedOutboxEvent, max_attempts: i64,
                      now_ms: i64, backoff_ms: i64) -> bool, kboot_ddd::DomainError {
    let eff_max = if max_attempts > 0 { max_attempts } else { 10 };
    let dead = ev.attempts >= eff_max;
    let next_status = if dead { "dead_letter" } else { "pending" };
    let next_avail = if dead { 0 } else if backoff_ms > 0 { orm_sat_exp_ms(now_ms, backoff_ms) } else { now_ms };
    let stmt, err = db_prepare(db, """
        UPDATE _kboot_outbox
        SET status = ?, lease_expires_at_ms = 0, available_at_ms = ?
        WHERE event_id = ? AND status = 'publishing' AND lease_epoch = ?
        """);
    if kboot_ddd::is_err(err) { return false, err; }
    let _ = sqlite_bind_text(stmt, 1, next_status);
    let _ = sqlite_bind_int(stmt, 2, next_avail);
    let _ = sqlite_bind_text(stmt, 3, ev.event_id[..]);
    let _ = sqlite_bind_int(stmt, 4, ev.lease_epoch);
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE {
        return false, kboot_ddd::err_infra("outbox_fail_failed", "failed updating failed outbox event");
    }
    return sqlite_changes(db.handle) > 0, kboot_ddd::ok_err();
}

fn outbox_count_status(db: const Db&, status: const u8[:]) -> i64 {
    let stmt, err = db_prepare(db, "SELECT COUNT(*) FROM _kboot_outbox WHERE status = ?");
    if kboot_ddd::is_err(err) { return 0; }
    defer sqlite_finalize(stmt);
    let _ = sqlite_bind_text(stmt, 1, status);
    return if sqlite_step(stmt) == SQLITE_ROW { sqlite_col_int(stmt, 0) } else { 0 };
}

// ---------------------------------------------------------------------------
// Pure-K PostgreSQL Wire Protocol v3 Driver
// (Startup + Cleartext & SCRAM-SHA-256 Auth + Simple Query + Parameterized Extended Query)
// ---------------------------------------------------------------------------

fn pg_be16(out: u8[>..]&, v: i64) {
    out.push(((v >> 8) & 0xFF) as! u8);
    out.push((v & 0xFF) as! u8);
}

fn pg_be32(out: u8[>..]&, v: i64) {
    out.push(((v >> 24) & 0xFF) as! u8);
    out.push(((v >> 16) & 0xFF) as! u8);
    out.push(((v >> 8) & 0xFF) as! u8);
    out.push((v & 0xFF) as! u8);
}

fn pg_read_be32(data: const u8[:], at: i64) -> i64 {
    return ((data[at] as i64) << 24) | ((data[at + 1] as i64) << 16) |
           ((data[at + 2] as i64) << 8) | data[at + 3];
}

fn pg_has_nul(s: const u8[:]) -> bool {
    for c in s { if c == 0 { return true; } }
    return false;
}

let PG_SHA256_K: u32[64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn pg_sha256_block(h: u32[8]&, blk: const u8[:]) {
    var w: u32[64] = [0; 64];
    for i in 16 {
        let j = i * 4;
        w[i] = ((blk[j] as u32) << 24) | ((blk[j + 1] as u32) << 16) |
               ((blk[j + 2] as u32) << 8) | blk[j + 3];
    }
    for i in 16..64 {
        let s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
        let s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16] + s0 + w[i - 7] + s1;
    }
    var a = h[0]; var b = h[1]; var c = h[2]; var d = h[3];
    var e = h[4]; var f = h[5]; var g = h[6]; var hv = h[7];
    for i in 64 {
        let s1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
        let ch = (e & f) ^ ((~e) & g);
        let t1 = hv + s1 + ch + PG_SHA256_K[i] + w[i];
        let s0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
        let maj = (a & b) ^ (a & c) ^ (b & c);
        let t2 = s0 + maj;
        hv = g; g = f; f = e; e = d + t1;
        d = c; c = b; b = a; a = t1 + t2;
    }
    h[0] += a; h[1] += b; h[2] += c; h[3] += d;
    h[4] += e; h[5] += f; h[6] += g; h[7] += hv;
}

fn pg_sha256(data: const u8[:]) -> u8[32] {
    var h: u32[8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    var pos: i64 = 0;
    while pos + 64 <= data.len {
        pg_sha256_block(h, data[pos..pos + 64]);
        pos += 64;
    }
    var buf: u8[64] = [0; 64];
    var blen: i64 = 0;
    while pos < data.len { buf[blen] = data[pos]; blen += 1; pos += 1; }
    buf[blen] = 0x80; blen += 1;
    if blen > 56 {
        while blen < 64 { buf[blen] = 0; blen += 1; }
        pg_sha256_block(h, buf[..]);
        blen = 0;
    }
    while blen < 56 { buf[blen] = 0; blen += 1; }
    let bits = (data.len as u64) * 8;
    for i in 8 { buf[56 + i] = ((bits >> (((7 - i) * 8) as u64)) & 0xFF) as! u8; }
    pg_sha256_block(h, buf[..]);
    var out: u8[32] = [0; 32];
    for i in 8 {
        let v = h[i];
        out[i * 4] = ((v >> 24) & 0xFF) as! u8;
        out[i * 4 + 1] = ((v >> 16) & 0xFF) as! u8;
        out[i * 4 + 2] = ((v >> 8) & 0xFF) as! u8;
        out[i * 4 + 3] = (v & 0xFF) as! u8;
    }
    return out;
}

fn pg_hmac_sha256(key: const u8[:], data: const u8[:]) -> u8[32] {
    var kb: u8[64] = [0; 64];
    if key.len > 64 {
        let kh = pg_sha256(key);
        for i in 32 { kb[i] = kh[i]; }
    } else {
        for i in key.len { kb[i] = key[i]; }
    }
    var mid: u8[32] = [0; 32];
    if data.len <= 32 {
        var inner_s: u8[96] = [0; 96];
        for i in 64 { inner_s[i] = kb[i] ^ 0x36; }
        for i in data.len { inner_s[64 + i] = data[i]; }
        mid = pg_sha256(inner_s[..64 + data.len]);
    } else {
        var inner: u8[>..] = [];
        for i in 64 { inner.push(kb[i] ^ 0x36); }
        inner.append(data);
        mid = pg_sha256(inner[..]);
    }
    var outer: u8[96] = [0; 96];
    for i in 64 { outer[i] = kb[i] ^ 0x5c; }
    for i in 32 { outer[64 + i] = mid[i]; }
    return pg_sha256(outer[..]);
}

fn pg_ct_eq(a: const u8[:], b: const u8[:]) -> bool {
    if a.len != b.len { return false; }
    var diff: u8 = 0;
    for i in a.len { diff |= a[i] ^ b[i]; }
    return diff == 0;
}

fn pg_pbkdf2_sha256(password: const u8[:], salt: const u8[:], iters: i64) -> u8[32] {
    var msg: u8[>..] = [];
    msg.append(salt);
    msg.push(0); msg.push(0); msg.push(0); msg.push(1);
    var u = pg_hmac_sha256(password, msg[..]);
    var out = u;
    var iter: i64 = 1;
    while iter < iters {
        u = pg_hmac_sha256(password, u[..]);
        for i in 32 { out[i] ^= u[i]; }
        iter += 1;
    }
    return out;
}

fn pg_scram_attr(msg: const u8[:], key: u8, val_out: u8[>..]&) -> bool {
    val_out.clear();
    var pos: i64 = 0;
    while pos <= msg.len {
        let comma = find(msg[pos..], ",");
        let end = if comma < 0 { msg.len } else { pos + comma };
        let part = msg[pos..end];
        if part.len >= 2 && part[0] == key && part[1] == '=' {
            val_out.append(part[2..]);
            return true;
        }
        if comma < 0 { break; }
        pos = end + 1;
    }
    return false;
}

fn pg_build_sasl_initial(mech: const u8[:], client_first: const u8[:], out: u8[>..]&) {
    out.push('p');
    pg_be32(out, 4 + mech.len + 1 + 4 + client_first.len);
    out.append(mech);
    out.push(0);
    pg_be32(out, client_first.len);
    out.append(client_first);
}

fn pg_build_sasl_response(client_final: const u8[:], out: u8[>..]&) {
    out.push('p');
    pg_be32(out, 4 + client_final.len);
    out.append(client_final);
}

fn pg_scram_compute_final(password: const u8[:], c_nonce: const u8[:],
                          client_first_bare: const u8[:], server_first: const u8[:],
                          client_final_out: u8[>..]&, expected_server_sig_b64_out: u8[>..]&) -> bool {
    var full_nonce: u8[>..] = [];
    var salt_b64: u8[>..] = [];
    var iter_s: u8[>..] = [];
    if !pg_scram_attr(server_first, 'r', full_nonce) ||
       !pg_scram_attr(server_first, 's', salt_b64) ||
       !pg_scram_attr(server_first, 'i', iter_s) {
        return false;
    }
    if full_nonce.len <= c_nonce.len || !starts_with(full_nonce[..], c_nonce) { return false; }
    let iters, iok = parse_int(iter_s[..], 10);
    if !iok || iters < 4096 || iters > 600000 { return false; }
    var salt: u8[>..] = [];
    if !base64::decode(salt, salt_b64[..]) || salt.len == 0 { return false; }

    var salted = pg_pbkdf2_sha256(password, salt[..], iters);
    var client_key = pg_hmac_sha256(salted[..], "Client Key");
    var stored_key = pg_sha256(client_key[..]);
    var server_key = pg_hmac_sha256(salted[..], "Server Key");

    var cf_no_proof: u8[>..] = [];
    format(cf_no_proof, "c=biws,r=", full_nonce[..]);

    var auth_msg: u8[>..] = [];
    format(auth_msg, client_first_bare, ",", server_first, ",", cf_no_proof[..]);

    var client_sig = pg_hmac_sha256(stored_key[..], auth_msg[..]);
    var proof: u8[32] = [0; 32];
    for i in 32 { proof[i] = client_key[i] ^ client_sig[i]; }
    var proof_b64: u8[>..] = [];
    base64::encode(proof_b64, proof[..]);

    var server_sig = pg_hmac_sha256(server_key[..], auth_msg[..]);
    expected_server_sig_b64_out.clear();
    base64::encode(expected_server_sig_b64_out, server_sig[..]);

    client_final_out.clear();
    format(client_final_out, cf_no_proof[..], ",p=", proof_b64[..]);

    for i in 32 {
        salted[i] = 0; client_key[i] = 0; stored_key[i] = 0; server_key[i] = 0;
        client_sig[i] = 0; proof[i] = 0; server_sig[i] = 0;
    }
    return true;
}

fn pg_build_startup(user: const u8[:], database: const u8[:], out: u8[>..]&) -> bool {
    if user.len == 0 || database.len == 0 || pg_has_nul(user) || pg_has_nul(database) { return false; }
    var body: u8[>..] = [];
    // Protocol version 3.0 (196608 = 0x00030000)
    pg_be32(body, 196608);
    body.append("user"); body.push(0);
    body.append(user); body.push(0);
    body.append("database"); body.push(0);
    body.append(database); body.push(0);
    body.push(0);
    pg_be32(out, body.len + 4);
    out.append(body[..]);
    return true;
}

fn pg_build_password(password: const u8[:], out: u8[>..]&) {
    out.push('p');
    pg_be32(out, 4 + password.len + 1);
    out.append(password);
    out.push(0);
}

fn pg_build_query(sql: const u8[:], out: u8[>..]&) {
    out.push('Q');
    pg_be32(out, 4 + sql.len + 1);
    out.append(sql);
    out.push(0);
}

// Parse a PostgreSQL backend frame stream; drains until ReadyForQuery ('Z') to avoid stream desync.
// Returns: 1 = ReadyForQuery without error, -2 = ReadyForQuery after ErrorResponse, 0 = incomplete, -1 = framing error.
fn pg_check_ready_inc(buf: const u8[:], pos: i64&, saw_error: bool&) -> i32 {
    while pos + 5 <= buf.len {
        let tag = buf[pos];
        let flen = pg_read_be32(buf, pos + 1);
        if flen < 4 || flen > 16777216 { return -1; }
        if flen > buf.len - pos - 1 { return 0; }
        if tag == 'E' { saw_error = true; }
        pos += 1 + flen;
        if tag == 'Z' { return if saw_error { -2 } else { 1 }; }
    }
    return 0;
}

fn pg_check_ready(buf: const u8[:]) -> i32 {
    var pos: i64 = 0;
    var saw_error = false;
    return pg_check_ready_inc(buf, pos, saw_error);
}

fn pg_has_sasl_mech(payload: const u8[:], mech: const u8[:]) -> bool {
    var i: i64 = 0;
    while i < payload.len {
        var j = i;
        while j < payload.len && payload[j] != 0 { j += 1; }
        if j == i { break; }
        if payload[i..j] == mech { return true; }
        i = j + 1;
    }
    return false;
}

fn pg_connect_ex(host: const u8[:], port: i32, user: const u8[:], password: const u8[:],
                 database: const u8[:], timeout_ms: i32, allow_cleartext: bool) -> i64 {
    let eff_to_i32 = if timeout_ms > 0 { timeout_ms } else { 5000 };
    let sock = net::connect_tcp(host, port, eff_to_i32);
    if sock <= 0 { return -1; }
    let _ = net::set_timeout(sock, eff_to_i32, eff_to_i32);
    var msg: u8[>..] = [];
    if !pg_build_startup(user, database, msg) || !net::write_all(sock, msg[..]) {
        net::close(sock);
        return -1;
    }
    var buf: u8[>..] = [];
    var sent_pw = false;
    var saw_auth_ok = false;
    var scram_stage: i32 = 0; // 0=none, 1=sent_initial, 2=sent_final, 3=verified_server
    var c_nonce: u8[>..] = [];
    var client_first_bare: u8[>..] = [];
    var expected_srv_sig: u8[>..] = [];
    var total_bytes: i64 = 0;
    var total_frames: i64 = 0;
    let deadline_ns = clock_ns() + (eff_to_i32 as i64) * 1000000;

    loop {
        if clock_ns() > deadline_ns || total_bytes > 1048576 || buf.len > 1048576 { net::close(sock); return -1; }
        let n = net::read(sock, buf, 4096);
        if n <= 0 { net::close(sock); return -1; }
        total_bytes += n;
        // Scan all complete frames in `buf` while preserving any partial trailing frame
        var pos: i64 = 0;
        var saw_unsupported_auth = false;
        var need_cleartext = false;
        var need_scram_init = false;
        var server_first: u8[>..] = [];
        var saw_error = false;
        var saw_ready = false;
        while pos + 5 <= buf.len {
            let tag = buf[pos];
            let flen = pg_read_be32(buf, pos + 1);
            if flen < 4 || flen > 1048576 { net::close(sock); return -1; }
            if flen > buf.len - pos - 1 { break; }
            total_frames += 1;
            if total_frames > 1024 { net::close(sock); return -1; }
            if tag == 'E' { saw_error = true; }
            if tag == 'Z' { saw_ready = true; }
            if tag == 'R' {
                if flen < 8 { net::close(sock); return -1; }
                let auth_code = pg_read_be32(buf, pos + 5);
                let payload = buf[pos + 9..pos + 1 + flen];
                if auth_code == 0 {
                    // AuthenticationOk: forbid bypassing SCRAM mutual auth or pending auth challenge
                    if scram_stage == 1 || scram_stage == 2 || need_cleartext || need_scram_init || (!allow_cleartext && scram_stage != 3) {
                        saw_unsupported_auth = true;
                    } else {
                        saw_auth_ok = true;
                    }
                } else if auth_code == 3 {
                    if allow_cleartext && scram_stage == 0 && !sent_pw && !need_scram_init {
                        need_cleartext = true;
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else if auth_code == 10 {
                    if scram_stage == 0 && !sent_pw && !need_cleartext && pg_has_sasl_mech(payload, "SCRAM-SHA-256") {
                        need_scram_init = true;
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else if auth_code == 11 {
                    if scram_stage == 1 && payload.len > 0 && server_first.len == 0 {
                        server_first.append(payload);
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else if auth_code == 12 {
                    // Verify AuthenticationSASLFinal inline so coalesced R(12)+R(0)+Z succeeds cleanly!
                    if scram_stage == 2 && payload.len > 0 {
                        var srv_v: u8[>..] = [];
                        if pg_scram_attr(payload, 'v', srv_v) && pg_ct_eq(srv_v[..], expected_srv_sig[..]) {
                            scram_stage = 3;
                        } else {
                            saw_unsupported_auth = true;
                        }
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else {
                    saw_unsupported_auth = true;
                }
            }
            pos += 1 + flen;
        }
        // Consume only parsed bytes so partial or coalesced frames are never lost
        if pos > 0 {
            let rem = buf.len - pos;
            for i in rem { buf[i] = buf[pos + i]; }
            buf.resize(rem);
        }
        if saw_unsupported_auth || saw_error { net::close(sock); return -1; }
        if need_cleartext {
            if pg_has_nul(password) { net::close(sock); return -1; }
            var pw: u8[>..] = [];
            pg_build_password(password, pw);
            if !net::write_all(sock, pw[..]) { net::close(sock); return -1; }
            sent_pw = true;
            continue;
        }
        if need_scram_init {
            var rnd: u8[18] = [0; 18];
            if !random_bytes(rnd[..]) { net::close(sock); return -1; }
            c_nonce.clear();
            base64::encode(c_nonce, rnd[..]);
            client_first_bare.clear();
            format(client_first_bare, "n=,r=", c_nonce[..]);
            var cf_msg: u8[>..] = [];
            format(cf_msg, "n,,", client_first_bare[..]);
            var wire: u8[>..] = [];
            pg_build_sasl_initial("SCRAM-SHA-256", cf_msg[..], wire);
            if !net::write_all(sock, wire[..]) { net::close(sock); return -1; }
            scram_stage = 1;
            continue;
        }
        if server_first.len > 0 && scram_stage == 1 {
            var cf_final: u8[>..] = [];
            if !pg_scram_compute_final(password, c_nonce[..], client_first_bare[..], server_first[..],
                                       cf_final, expected_srv_sig) {
                net::close(sock);
                return -1;
            }
            var wire: u8[>..] = [];
            pg_build_sasl_response(cf_final[..], wire);
            if !net::write_all(sock, wire[..]) { net::close(sock); return -1; }
            scram_stage = 2;
            continue;
        }
        if saw_ready {
            if !saw_auth_ok || scram_stage == 1 || scram_stage == 2 || (!allow_cleartext && scram_stage != 3) {
                net::close(sock);
                return -1;
            }
            return sock;
        }
    }
    return -1;
}

fn pg_connect(host: const u8[:], port: i32, user: const u8[:], password: const u8[:], database: const u8[:], timeout_ms: i32) -> i64 {
    return pg_connect_ex(host, port, user, password, database, timeout_ms, true);
}

fn pg_connect_scram_only(host: const u8[:], port: i32, user: const u8[:], password: const u8[:], database: const u8[:], timeout_ms: i32) -> i64 {
    return pg_connect_ex(host, port, user, password, database, timeout_ms, false);
}

fn pg_parse_rows_json(buf: const u8[:], rows_json_out: u8[>..]&) -> i64 {
    var col_names: u8[..63][>..<] = [];
    var row_count: i64 = 0;
    rows_json_out.push('[');
    var pos: i64 = 0;
    while pos + 5 <= buf.len {
        let tag = buf[pos];
        let flen = pg_read_be32(buf, pos + 1);
        if flen < 4 || pos + 1 + flen > buf.len { break; }
        let body = buf[pos + 5..pos + 1 + flen];
        if tag == 'T' && body.len >= 2 {
            col_names.clear();
            let ncols = ((body[0] as i64) << 8) | body[1];
            var p: i64 = 2;
            for _ in ncols {
                let nul = find(body[p..], "\0");
                if nul < 0 { break; }
                col_names.push(kboot_ddd::clip(body[p..p + nul], 63));
                p += nul + 1 + 18;
                if p > body.len { break; }
            }
        } else if tag == 'D' && body.len >= 2 {
            if row_count > 0 { rows_json_out.push(','); }
            rows_json_out.push('{');
            let ncols = ((body[0] as i64) << 8) | body[1];
            var p: i64 = 2;
            for c in ncols {
                if c > 0 { rows_json_out.push(','); }
                if c < col_names.len {
                    json::format_key(rows_json_out, col_names[c][..]);
                } else {
                    var cname: u8[>..] = []; format(cname, "c", c);
                    json::format_key(rows_json_out, cname[..]);
                }
                if p + 4 > body.len { rows_json_out.append("null"); break; }
                let raw_len = pg_read_be32(body, p);
                p += 4;
                if raw_len == 4294967295 || raw_len < 0 {
                    rows_json_out.append("null");
                } else if p + raw_len <= body.len {
                    json::format_string(rows_json_out, body[p..p + raw_len]);
                    p += raw_len;
                } else {
                    rows_json_out.append("null");
                    break;
                }
            }
            rows_json_out.push('}');
            row_count += 1;
        }
        pos += 1 + flen;
    }
    rows_json_out.push(']');
    return row_count;
}

fn pg_exec_wire(sock: i64, wire: const u8[:], rows_json_out: u8[>..]&) -> i64 {
    if !net::write_all(sock, wire) { return -1; }
    var buf: u8[>..] = [];
    var scan_pos: i64 = 0;
    var saw_err = false;
    loop {
        if buf.len > 16777216 { return -1; }
        let n = net::read(sock, buf, 16384);
        if n <= 0 { return -1; }
        let st = pg_check_ready_inc(buf[..], scan_pos, saw_err);
        if st < 0 { return -1; }
        if st == 1 { break; }
    }
    return pg_parse_rows_json(buf[..], rows_json_out);
}

// Execute a PostgreSQL v3 Simple Query over an authenticated socket and collect DataRow frames into JSON.
fn pg_exec_simple(sock: i64, sql: const u8[:], rows_json_out: u8[>..]&) -> i64 {
    if sock <= 0 || pg_has_nul(sql) { return -1; }
    var msg: u8[>..] = [];
    pg_build_query(sql, msg);
    return pg_exec_wire(sock, msg[..], rows_json_out);
}

// Build a pipelined PostgreSQL v3 Extended Query batch: Parse ('P') + Bind ('B') + Describe ('D') + Execute ('E') + Sync ('S').
fn pg_build_extended_query(sql: const u8[:], params: const u8[..255][>..<]&, out: u8[>..]&) -> bool {
    if pg_has_nul(sql) || params.len > 32767 { return false; }
    // Parse ('P'): unnamed statement "", sql\0, 0 explicit param type OIDs
    out.push('P');
    pg_be32(out, 4 + 1 + sql.len + 1 + 2);
    out.push(0);
    out.append(sql);
    out.push(0);
    pg_be16(out, 0);

    // Bind ('B'): unnamed portal "", unnamed stmt "", 0 param format codes (all text), nparams, [len+bytes], 0 result format codes
    var bind_body: u8[>..] = [];
    bind_body.push(0);
    bind_body.push(0);
    pg_be16(bind_body, 0);
    pg_be16(bind_body, params.len);
    for i in params.len {
        let pv = params[i][..];
        pg_be32(bind_body, pv.len);
        bind_body.append(pv);
    }
    pg_be16(bind_body, 0);
    out.push('B');
    pg_be32(out, 4 + bind_body.len);
    out.append(bind_body[..]);

    // Describe ('D'): portal ""
    out.push('D');
    pg_be32(out, 4 + 2);
    out.push('P');
    out.push(0);

    // Execute ('E'): portal "", max_rows = 0 (unlimited)
    out.push('E');
    pg_be32(out, 4 + 1 + 4);
    out.push(0);
    pg_be32(out, 0);

    // Sync ('S')
    out.push('S');
    pg_be32(out, 4);
    return true;
}

// Execute a parameterized PostgreSQL v3 Extended Query (`$1, $2, ...`) cleanly without SQL interpolation.
fn pg_exec_params(sock: i64, sql: const u8[:], params: const u8[..255][>..<]&, rows_json_out: u8[>..]&) -> i64 {
    if sock <= 0 { return -1; }
    var wire: u8[>..] = [];
    if !pg_build_extended_query(sql, params, wire) { return -1; }
    return pg_exec_wire(sock, wire[..], rows_json_out);
}

// ---------------------------------------------------------------------------
// Unified PostgreSQL Driver Backend for `Db` / `db_prepare` / `sqlite_*` API
// ---------------------------------------------------------------------------

fn pg_ascii_lower(c: u8) -> u8 {
    return if c >= 'A' && c <= 'Z' { c + 32 } else { c };
}

fn pg_starts_with_ci(s: const u8[:], prefix_lower: const u8[:]) -> bool {
    if s.len < prefix_lower.len { return false; }
    for i in prefix_lower.len {
        if pg_ascii_lower(s[i]) != prefix_lower[i] { return false; }
    }
    return true;
}

fn pg_hex_val(c: u8) -> i32 {
    if c >= '0' && c <= '9' { return (c - '0') as i32; }
    if c >= 'a' && c <= 'f' { return 10 + ((c - 'a') as i32); }
    if c >= 'A' && c <= 'F' { return 10 + ((c - 'A') as i32); }
    return -1;
}

fn pg_url_decode(src: const u8[:], out: u8[>..]&) {
    out.clear();
    var i: i64 = 0;
    while i < src.len {
        if src[i] == '%' && i + 2 < src.len {
            let hi = pg_hex_val(src[i + 1]);
            let lo = pg_hex_val(src[i + 2]);
            if hi >= 0 && lo >= 0 {
                out.push(((hi << 4) | lo) as! u8);
                i += 3;
                continue;
            }
        }
        out.push(src[i]);
        i += 1;
    }
}

fn pg_parse_url(url: const u8[:], host_out: u8[>..]&, port_out: i32&,
                user_out: u8[>..]&, pass_out: u8[>..]&, db_out: u8[>..]&) -> bool {
    host_out.clear();
    user_out.clear();
    pass_out.clear();
    db_out.clear();
    port_out = 5432;

    if !starts_with(url, "postgresql://") && !starts_with(url, "postgres://") {
        return false;
    }
    var rest = if starts_with(url, "postgresql://") { url[13..] } else { url[11..] };
    // Strip optional query string (?sslmode=...)
    let qpos = find(rest, "?");
    if qpos >= 0 { rest = rest[..qpos]; }

    // Split authority and /database
    let slash = find(rest, "/");
    if slash < 0 || slash + 1 >= rest.len { return false; }
    let auth_host = rest[..slash];
    pg_url_decode(rest[slash + 1..], db_out);
    if db_out.len == 0 { return false; }

    // Split user[:pass]@host[:port] using last '@' (passwords may contain '@')
    var at_pos: i64 = -1;
    for i in auth_host.len {
        if auth_host[i] == '@' { at_pos = i; }
    }
    var host_port = auth_host;
    if at_pos >= 0 {
        let user_info = auth_host[..at_pos];
        host_port = auth_host[at_pos + 1..];
        let colon = find(user_info, ":");
        if colon >= 0 {
            pg_url_decode(user_info[..colon], user_out);
            pg_url_decode(user_info[colon + 1..], pass_out);
        } else {
            pg_url_decode(user_info, user_out);
        }
    }
    if user_out.len == 0 { user_out.append("postgres"); }
    if host_port.len == 0 { return false; }

    let hcolon = find(host_port, ":");
    if hcolon >= 0 {
        host_out.append(host_port[..hcolon]);
        let pval, pok = parse_int(host_port[hcolon + 1..], 10);
        if !pok || pval <= 0 || pval > 65535 { return false; }
        port_out = pval as! i32;
    } else {
        host_out.append(host_port);
    }
    return host_out.len > 0;
}

fn pg_parse_url_ssl(url: const u8[:], ssl_mode_out: i32&, ca_path_out: u8[>..]&) -> bool {
    ssl_mode_out = PG_SSL_DISABLE;
    ca_path_out.clear();
    let qpos = find(url, "?");
    if qpos < 0 || qpos + 1 >= url.len { return true; }
    let qs = url[qpos + 1..];
    var p: i64 = 0;
    while p < qs.len {
        var e = p;
        while e < qs.len && qs[e] != '&' { e += 1; }
        let kv = qs[p..e];
        p = e + 1;
        let eq = find(kv, "=");
        if eq <= 0 { continue; }
        let k = kv[..eq];
        let v = kv[eq + 1..];
        if k == "sslmode" {
            if v == "disable" { ssl_mode_out = PG_SSL_DISABLE; }
            else if v == "prefer" || v == "allow" { ssl_mode_out = PG_SSL_PREFER; }
            else if v == "require" || v == "verify-ca" || v == "verify-full" { ssl_mode_out = PG_SSL_REQUIRE; }
            else { return false; }
        } else if k == "sslrootcert" {
            pg_url_decode(v, ca_path_out);
        }
    }
    return true;
}

fn pg_load_pem_cert_der(path: const u8[:], der_out: u8[>..]&) -> bool {
    der_out.clear();
    var pem: u8[>..] = [];
    if !read_file(path, pem) || pem.len == 0 { return false; }
    let hdr = "-----BEGIN CERTIFICATE-----";
    let ftr = "-----END CERTIFICATE-----";
    let s0 = find(pem[..], hdr);
    if s0 < 0 {
        // Raw DER fallback
        der_out.append(pem[..]);
        return der_out.len > 0;
    }
    let body_start = s0 + hdr.len;
    let s1 = find(pem[body_start..], ftr);
    if s1 <= 0 { return false; }
    var b64: u8[>..] = [];
    for i in s1 {
        let ch = pem[body_start + i];
        if ch != '\r' && ch != '\n' && ch != ' ' && ch != '\t' { b64.push(ch); }
    }
    return base64::decode(der_out, b64[..]) && der_out.len > 0;
}

fn pg_translate_sql(sql: const u8[:], out: u8[>..]&) {
    out.clear();
    let trimmed = trim(sql);
    if pg_starts_with_ci(trimmed, "pragma ") {
        out.append("SELECT 1");
        return;
    }
    var src = trimmed;
    var append_do_nothing = false;
    var has_trailing_semi = false;
    if pg_starts_with_ci(src, "insert or ignore into ") {
        out.append("INSERT INTO ");
        src = src[22..];
        append_do_nothing = true;
        if src.len > 0 && src[src.len - 1] == ';' {
            src = src[..src.len - 1];
            has_trailing_semi = true;
        }
    }
    var param_idx: i64 = 0;
    var in_sq = false;
    var in_dq = false;
    var in_line_comment = false;
    var in_block_comment = false;
    var i: i64 = 0;
    while i < src.len {
        let c = src[i];
        if in_line_comment {
            out.push(c);
            if c == '\n' { in_line_comment = false; }
            i += 1;
            continue;
        }
        if in_block_comment {
            out.push(c);
            if c == '*' && i + 1 < src.len && src[i + 1] == '/' {
                out.push('/');
                in_block_comment = false;
                i += 2;
                continue;
            }
            i += 1;
            continue;
        }
        if in_sq {
            out.push(c);
            if c == '\'' {
                if i + 1 < src.len && src[i + 1] == '\'' {
                    out.push('\'');
                    i += 2;
                    continue;
                }
                in_sq = false;
            }
            i += 1;
            continue;
        }
        if in_dq {
            out.push(c);
            if c == '"' {
                if i + 1 < src.len && src[i + 1] == '"' {
                    out.push('"');
                    i += 2;
                    continue;
                }
                in_dq = false;
            }
            i += 1;
            continue;
        }
        if c == '\'' {
            in_sq = true;
            out.push(c);
            i += 1;
            continue;
        }
        if c == '"' {
            in_dq = true;
            out.push(c);
            i += 1;
            continue;
        }
        if c == '-' && i + 1 < src.len && src[i + 1] == '-' {
            in_line_comment = true;
            out.append("--");
            i += 2;
            continue;
        }
        if c == '/' && i + 1 < src.len && src[i + 1] == '*' {
            in_block_comment = true;
            out.append("/*");
            i += 2;
            continue;
        }
        if c == '?' {
            if i + 1 < src.len && src[i + 1] >= '1' && src[i + 1] <= '9' {
                out.push('$');
                i += 1;
                var num: i64 = 0;
                while i < src.len && src[i] >= '0' && src[i] <= '9' {
                    num = num * 10 + (src[i] - '0');
                    out.push(src[i]);
                    i += 1;
                }
                if num > param_idx { param_idx = num; }
                continue;
            }
            param_idx += 1;
            format(out, "$", param_idx);
            i += 1;
            continue;
        }
        out.push(c);
        i += 1;
    }
    if append_do_nothing {
        out.append(" ON CONFLICT DO NOTHING");
        if has_trailing_semi { out.push(';'); }
    }
}

fn pg_parse_f64(s: const u8[:]) -> f64 {
    let t = trim(s);
    if t.len == 0 { return 0.0; }
    var i: i64 = 0;
    var neg = false;
    if t[i] == '-' { neg = true; i += 1; }
    else if t[i] == '+' { i += 1; }
    var val: f64 = 0.0;
    while i < t.len && t[i] >= '0' && t[i] <= '9' {
        val = val * 10.0 + (t[i] - '0');
        i += 1;
    }
    if i < t.len && t[i] == '.' {
        i += 1;
        var scale: f64 = 0.1;
        while i < t.len && t[i] >= '0' && t[i] <= '9' {
            val += (t[i] - '0') * scale;
            scale = scale * 0.1;
            i += 1;
        }
    }
    if i < t.len && (t[i] == 'e' || t[i] == 'E') {
        i += 1;
        var eneg = false;
        if i < t.len && t[i] == '-' { eneg = true; i += 1; }
        else if i < t.len && t[i] == '+' { i += 1; }
        var exp_v: i64 = 0;
        while i < t.len && t[i] >= '0' && t[i] <= '9' {
            exp_v = exp_v * 10 + (t[i] - '0');
            if exp_v > 308 { exp_v = 308; }
            i += 1;
        }
        for _ in exp_v {
            if eneg { val = val / 10.0; } else { val = val * 10.0; }
        }
    }
    return if neg { -val } else { val };
}

fn pg_extract_err_msg(payload: const u8[:], out: u8[>..]&) {
    var msg: u8[>..] = [];
    var detail: u8[>..] = [];
    var i: i64 = 0;
    while i < payload.len && payload[i] != 0 {
        let ftype = payload[i];
        i += 1;
        let start = i;
        while i < payload.len && payload[i] != 0 { i += 1; }
        if ftype == 'M' {
            msg.clear();
            msg.append(payload[start..i]);
        } else if ftype == 'D' {
            detail.clear();
            detail.append(payload[start..i]);
        }
        if i < payload.len { i += 1; }
    }
    if msg.len > 0 {
        out.append(msg[..]);
        if detail.len > 0 {
            out.append(": ");
            out.append(detail[..]);
        }
    }
}

fn pg_parse_cmd_changes(payload: const u8[:]) -> i64 {
    var end = payload.len;
    while end > 0 && payload[end - 1] == 0 { end -= 1; }
    let tag = payload[..end];
    if !starts_with(tag, "INSERT ") && !starts_with(tag, "UPDATE ") &&
       !starts_with(tag, "DELETE ") && !starts_with(tag, "MERGE ") {
        return 0;
    }
    var sp: i64 = -1;
    for i in tag.len {
        if tag[i] == ' ' { sp = i; }
    }
    if sp < 0 || sp + 1 >= tag.len { return 0; }
    let n, ok = parse_int(tag[sp + 1..], 10);
    return if ok && n >= 0 { n } else { 0 };
}

fn pg_conn_reconnect_locked(idx: i64) -> bool {
    if g_orm_pool[idx].pg_tls_active && idx < g_pg_tls.len {
        tls::reset(g_pg_tls[idx]);
        g_orm_pool[idx].pg_tls_active = false;
    }
    if g_orm_pool[idx].pg_sock > 0 {
        net::close(g_orm_pool[idx].pg_sock);
        g_orm_pool[idx].pg_sock = -1;
    }
    g_orm_pool[idx].pg_in_tx = false;
    g_orm_pool[idx].tx_depth = 0;
    var host: u8[..127] = g_orm_pool[idx].pg_host;
    let port = g_orm_pool[idx].pg_port;
    var user: u8[..63] = g_orm_pool[idx].pg_user;
    var pass: u8[..127] = g_orm_pool[idx].pg_pass;
    var dbname: u8[..63] = g_orm_pool[idx].pg_db;
    let ssl_mode = g_orm_pool[idx].pg_ssl_mode;
    var ca_p: u8[..255] = g_orm_pool[idx].pg_ca_path;
    if ssl_mode == PG_SSL_DISABLE {
        let sock = pg_connect_ex(host[..], port, user[..], pass[..], dbname[..], 5000, true);
        if sock <= 0 { return false; }
        g_orm_pool[idx].pg_sock = sock;
        return true;
    }
    var ca_der: u8[>..] = [];
    if ca_p.len > 0 && !pg_load_pem_cert_der(ca_p[..], ca_der) { return false; }
    var tc = PgTlsConn { .. };
    let ok = pg_connect_tls_async(host[..], port, user[..], pass[..], dbname[..], ssl_mode, ca_der[..], 5000, true, tc).join();
    if !ok || tc.sock <= 0 { return false; }
    g_orm_pool[idx].pg_sock = tc.sock;
    g_orm_pool[idx].pg_tls_active = tc.tls_active;
    if idx < g_pg_tls.len { g_pg_tls[idx] = tc.ch; }
    tc.sock = -1;
    tc.tls_active = false;
    return true;
}

// Send a complete PG v3 wire request and read frames until ReadyForQuery ('Z').
// Returns 1 on OK, -2 on SQL ErrorResponse (still synced at 'Z'), -1 on transport/framing error.
fn pg_conn_roundtrip_locked(idx: i64, wire: const u8[:], buf_out: u8[>..]&) -> i32 {
    let allow_retry = !g_orm_pool[idx].pg_in_tx;
    for attempt in 2 {
        if g_orm_pool[idx].pg_sock <= 0 {
            if !pg_conn_reconnect_locked(idx) {
                g_orm_pool[idx].pg_last_err = kboot_ddd::clip("postgresql connection closed", 255);
                return -1;
            }
        }
        buf_out.clear();
        let sock = g_orm_pool[idx].pg_sock;
        let use_tls = g_orm_pool[idx].pg_tls_active && idx < g_pg_tls.len;
        var w_own: u8[>..] = [];
        if use_tls { w_own.append(wire); }
        var ok_io = if use_tls {
            pg_tls_write_all_async(sock, true, g_pg_tls[idx], w_own[..], 5000).join()
        } else {
            net::write_all(sock, wire)
        };
        var scan_pos: i64 = 0;
        var saw_err = false;
        var status: i32 = 0;
        if ok_io {
            loop {
                if buf_out.len > 67108864 { ok_io = false; break; }
                var tls_chunk: u8[>..] = [];
                let n = if use_tls {
                    pg_tls_read_more_async(sock, true, g_pg_tls[idx], tls_chunk, 5000).join()
                } else {
                    net::read(sock, buf_out, 16384)
                };
                if use_tls && n > 0 { buf_out.append(tls_chunk[..]); }
                if n <= 0 { ok_io = false; break; }
                status = pg_check_ready_inc(buf_out[..], scan_pos, saw_err);
                if status == -1 { ok_io = false; break; }
                if status == 1 || status == -2 { break; }
            }
        }
        if ok_io && (status == 1 || status == -2) {
            return status;
        }
        // Transport failure: close broken socket
        if g_orm_pool[idx].pg_tls_active && idx < g_pg_tls.len {
            tls::reset(g_pg_tls[idx]);
            g_orm_pool[idx].pg_tls_active = false;
        }
        if g_orm_pool[idx].pg_sock > 0 {
            net::close(g_orm_pool[idx].pg_sock);
            g_orm_pool[idx].pg_sock = -1;
        }
        g_orm_pool[idx].pg_in_tx = false;
        g_orm_pool[idx].tx_depth = 0;
        if attempt == 0 && allow_retry {
            if pg_conn_reconnect_locked(idx) { continue; }
        }
        g_orm_pool[idx].pg_last_err = kboot_ddd::clip("postgresql transport error", 255);
        return -1;
    }
    return -1;
}

fn pg_conn_exec_simple(idx: i64, sql: const u8[:], err_out: u8[>..]&) -> i32 {
    if idx < 0 || idx >= ORM_POOL_CAP || !g_orm_pool[idx].active || !g_orm_pool[idx].is_pg {
        err_out.append("database closed");
        return 1;
    }
    if pg_has_nul(sql) {
        err_out.append("SQL contains NUL byte");
        return 1;
    }
    let trimmed = trim(sql);
    var eff_sql: u8[>..] = [];
    if pg_starts_with_ci(trimmed, "pragma ") {
        eff_sql.append("SELECT 1;");
    } else if pg_starts_with_ci(trimmed, "insert or ignore into ") {
        pg_translate_sql(trimmed, eff_sql);
    } else {
        eff_sql.append(sql);
    }

    var wire: u8[>..] = [];
    pg_build_query(eff_sql[..], wire);

    let mu = g_orm_pool[idx].mu;
    if mu != 0 { ffi::mutex_lock(mu); }
    var buf: u8[>..] = [];
    var st = pg_conn_roundtrip_locked(idx, wire[..], buf);
    var err_msg: u8[>..] = [];
    var changes: i64 = 0;
    let is_commit_cmd = pg_starts_with_ci(trimmed, "commit");
    if st == 1 || st == -2 {
        var pos: i64 = 0;
        while pos + 5 <= buf.len {
            let tag = buf[pos];
            let flen = pg_read_be32(buf[..], pos + 1);
            if flen < 4 || pos + 1 + flen > buf.len { break; }
            let body = buf[pos + 5..pos + 1 + flen];
            if tag == 'E' && err_msg.len == 0 {
                pg_extract_err_msg(body, err_msg);
            } else if tag == 'C' {
                if is_commit_cmd && pg_starts_with_ci(body, "rollback") {
                    st = -2;
                    if err_msg.len == 0 { err_msg.append("transaction aborted and rolled back by PostgreSQL"); }
                }
                changes += pg_parse_cmd_changes(body);
            } else if tag == 'Z' && body.len >= 1 {
                g_orm_pool[idx].pg_in_tx = (body[0] != 'I');
            }
            pos += 1 + flen;
        }
        g_orm_pool[idx].pg_changes = changes;
    }
    if st != 1 {
        if err_msg.len > 0 {
            g_orm_pool[idx].pg_last_err = kboot_ddd::clip(err_msg[..], 255);
            err_out.append(err_msg[..]);
        } else if g_orm_pool[idx].pg_last_err.len > 0 {
            err_out.append(g_orm_pool[idx].pg_last_err[..]);
        } else {
            err_out.append("postgresql query failed");
        }
    } else {
        g_orm_pool[idx].pg_last_err = "";
    }
    if mu != 0 { ffi::mutex_unlock(mu); }
    return if st == 1 { SQLITE_OK } else { 1 };
}

fn pg_stmt_slot_idx_locked(stmt: u64) -> i64 {
    if (stmt & PG_STMT_TAG) == 0 || g_pg_slots.len == 0 { return -1; }
    let raw = (stmt & (~PG_STMT_TAG)) as i64;
    if raw <= 0 || raw > PG_STMT_CAP { return -1; }
    let sidx = raw - 1;
    if !g_pg_slots[sidx].active { return -1; }
    return sidx;
}

fn pg_arena_append_locked(src: const u8[:]) -> i64 {
    if src.len == 0 { return 0; }
    if g_pg_arena_used + src.len > g_pg_arena.len {
        pg_pool_compact_force_locked();
        if g_pg_arena_used + src.len > g_pg_arena.len { return -1; }
    }
    let off = g_pg_arena_used;
    for i in src.len {
        g_pg_arena[off + i] = src[i];
    }
    g_pg_arena_used = off + src.len;
    return off;
}

fn pg_col_push_locked(name: u8[..63], oid: i64) -> bool {
    if g_pg_col_used >= PG_COL_CAP {
        pg_pool_compact_force_locked();
        if g_pg_col_used >= PG_COL_CAP { return false; }
    }
    let idx = g_pg_col_used;
    g_pg_col_names[idx] = name;
    g_pg_col_oids[idx] = oid;
    g_pg_col_used = idx + 1;
    return true;
}

fn pg_row_push_locked(off: i64) -> bool {
    if g_pg_row_used >= PG_ROW_CAP {
        pg_pool_compact_force_locked();
        if g_pg_row_used >= PG_ROW_CAP { return false; }
    }
    let idx = g_pg_row_used;
    g_pg_row_offsets[idx] = off;
    g_pg_row_used = idx + 1;
    return true;
}

fn pg_pool_compact_force_locked() {
    if g_pg_active <= 0 {
        g_pg_arena_used = 0;
        g_pg_col_used = 0;
        g_pg_row_used = 0;
        return;
    }
    var new_arena: u8[>..] = [];
    var new_cnames: u8[..63][>..<] = [];
    var new_coids: i64[>..] = [];
    var new_roffs: i64[>..] = [];
    for i in PG_STMT_CAP {
        if !g_pg_slots[i].active { continue; }
        let so = g_pg_slots[i].sql_off;
        let sl = g_pg_slots[i].sql_len;
        let nso = new_arena.len;
        if sl > 0 { new_arena.append(g_pg_arena[so..so + sl]); }
        g_pg_slots[i].sql_off = nso;

        let pc = g_pg_slots[i].param_count;
        for p in pc {
            if !g_pg_slots[i].params[p].is_null && g_pg_slots[i].params[p].len > 0 {
                let po = g_pg_slots[i].params[p].off;
                let pl = g_pg_slots[i].params[p].len;
                let npo = new_arena.len;
                new_arena.append(g_pg_arena[po..po + pl]);
                g_pg_slots[i].params[p].off = npo;
            }
        }
        let wo = g_pg_slots[i].wire_off;
        let wl = g_pg_slots[i].wire_len;
        let nwo = new_arena.len;
        if wl > 0 { new_arena.append(g_pg_arena[wo..wo + wl]); }
        g_pg_slots[i].wire_off = nwo;

        let nc = g_pg_slots[i].num_cols;
        let cs = g_pg_slots[i].col_start;
        let ncs = new_cnames.len;
        for c in nc {
            new_cnames.push(g_pg_col_names[cs + c]);
            new_coids.push(g_pg_col_oids[cs + c]);
        }
        g_pg_slots[i].col_start = ncs;

        let rc = g_pg_slots[i].row_count;
        let rs = g_pg_slots[i].row_start;
        let nrs = new_roffs.len;
        for r in rc {
            new_roffs.push(g_pg_row_offsets[rs + r]);
        }
        g_pg_slots[i].row_start = nrs;
    }
    let alen = if new_arena.len > PG_ARENA_CAP { PG_ARENA_CAP } else { new_arena.len };
    for i in alen { g_pg_arena[i] = new_arena[i]; }
    g_pg_arena_used = alen;
    let clen = if new_cnames.len > PG_COL_CAP { PG_COL_CAP } else { new_cnames.len };
    for i in clen { g_pg_col_names[i] = new_cnames[i]; g_pg_col_oids[i] = new_coids[i]; }
    g_pg_col_used = clen;
    let rlen = if new_roffs.len > PG_ROW_CAP { PG_ROW_CAP } else { new_roffs.len };
    for i in rlen { g_pg_row_offsets[i] = new_roffs[i]; }
    g_pg_row_used = rlen;
}

fn pg_pool_compact_locked() {
    if g_pg_active <= 0 {
        g_pg_arena_used = 0;
        g_pg_col_used = 0;
        g_pg_row_used = 0;
        return;
    }
    if g_pg_arena_used > (PG_ARENA_CAP / 2) || g_pg_col_used > (PG_COL_CAP / 2) || g_pg_row_used > (PG_ROW_CAP / 2) {
        pg_pool_compact_force_locked();
    }
}

fn pg_stmt_prepare(db_idx: i64, sql: const u8[:]) -> u64 {
    if db_idx < 0 || db_idx >= ORM_POOL_CAP || !g_orm_pool[db_idx].active || !g_orm_pool[db_idx].is_pg {
        return 0;
    }
    if pg_has_nul(sql) {
        g_orm_pool[db_idx].pg_last_err = kboot_ddd::clip("SQL contains NUL byte", 255);
        return 0;
    }
    var translated: u8[>..] = [];
    pg_translate_sql(sql, translated);

    orm_lock_acquire();
    var sidx: i64 = -1;
    for i in PG_STMT_CAP {
        if !g_pg_slots[i].active {
            let so = pg_arena_append_locked(translated[..]);
            if so < 0 { break; }
            g_pg_slots[i] = PgStmtMeta {
                active: true,
                db_idx: db_idx,
                sql_off: so,
                sql_len: translated.len,
                ..
            };
            g_pg_active += 1;
            sidx = i;
            break;
        }
    }
    orm_lock_release();
    if sidx < 0 {
        g_orm_pool[db_idx].pg_last_err = kboot_ddd::clip("postgresql statement pool full", 255);
        return 0;
    }
    return PG_STMT_TAG | ((sidx + 1) as u64);
}

fn pg_stmt_bind_text(stmt: u64, idx: i32, val: const u8[:]) -> i32 {
    if idx < 1 || idx > 64 { return 1; }
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx < 0 { orm_lock_release(); return 1; }
    let p_idx = (idx - 1) as i64;
    if idx > g_pg_slots[sidx].param_count {
        var k = g_pg_slots[sidx].param_count;
        while k < idx {
            g_pg_slots[sidx].params[k] = PgParamSpan { is_null: true, off: 0, len: 0 };
            k += 1;
        }
        g_pg_slots[sidx].param_count = idx;
    }
    let off = if val.len > 0 { pg_arena_append_locked(val) } else { 0 };
    if off < 0 { orm_lock_release(); return 1; }
    g_pg_slots[sidx].params[p_idx] = PgParamSpan { is_null: false, off: off, len: val.len };
    orm_lock_release();
    return SQLITE_OK;
}

fn pg_stmt_bind_int(stmt: u64, idx: i32, val: i64) -> i32 {
    var tmp: u8[>..] = [];
    format(tmp, val);
    return pg_stmt_bind_text(stmt, idx, tmp[..]);
}

fn pg_stmt_bind_real(stmt: u64, idx: i32, val: f64) -> i32 {
    var tmp: u8[>..] = [];
    format(tmp, val);
    return pg_stmt_bind_text(stmt, idx, tmp[..]);
}

fn pg_stmt_bind_null(stmt: u64, idx: i32) -> i32 {
    if idx < 1 || idx > 64 { return 1; }
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx < 0 { orm_lock_release(); return 1; }
    let p_idx = (idx - 1) as i64;
    if idx > g_pg_slots[sidx].param_count {
        var k = g_pg_slots[sidx].param_count;
        while k < idx {
            g_pg_slots[sidx].params[k] = PgParamSpan { is_null: true, off: 0, len: 0 };
            k += 1;
        }
        g_pg_slots[sidx].param_count = idx;
    }
    g_pg_slots[sidx].params[p_idx] = PgParamSpan { is_null: true, off: 0, len: 0 };
    orm_lock_release();
    return SQLITE_OK;
}

fn pg_stmt_step(stmt: u64) -> i32 {
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx < 0 { orm_lock_release(); return 1; }
    let already_exec = g_pg_slots[sidx].executed;
    var db_idx: i64 = -1;
    var wire: u8[>..] = [];
    if !already_exec {
        db_idx = g_pg_slots[sidx].db_idx;
        let so = g_pg_slots[sidx].sql_off;
        let sl = g_pg_slots[sidx].sql_len;
        // Build Parse ('P') + Bind ('B') + Describe ('D') + Execute ('E') + Sync ('S')
        wire.push('P');
        pg_be32(wire, 4 + 1 + sl + 1 + 2);
        wire.push(0);
        if sl > 0 { wire.append(g_pg_arena[so..so + sl]); }
        wire.push(0);
        pg_be16(wire, 0);

        var bind_body: u8[>..] = [];
        bind_body.push(0);
        bind_body.push(0);
        pg_be16(bind_body, 0);
        let np = g_pg_slots[sidx].param_count;
        pg_be16(bind_body, np);
        for i in np {
            let ps = g_pg_slots[sidx].params[i];
            if ps.is_null {
                pg_be32(bind_body, 4294967295);
            } else {
                pg_be32(bind_body, ps.len);
                if ps.len > 0 { bind_body.append(g_pg_arena[ps.off..ps.off + ps.len]); }
            }
        }
        pg_be16(bind_body, 0);
        wire.push('B');
        pg_be32(wire, 4 + bind_body.len);
        wire.append(bind_body[..]);

        wire.push('D');
        pg_be32(wire, 6);
        wire.push('P');
        wire.push(0);

        wire.push('E');
        pg_be32(wire, 9);
        wire.push(0);
        pg_be32(wire, 0);

        wire.push('S');
        pg_be32(wire, 4);
    }
    orm_lock_release();

    if !already_exec {
        if db_idx < 0 || db_idx >= ORM_POOL_CAP || !g_orm_pool[db_idx].active || !g_orm_pool[db_idx].is_pg {
            orm_lock_acquire();
            if pg_stmt_slot_idx_locked(stmt) == sidx {
                g_pg_slots[sidx].executed = true;
                g_pg_slots[sidx].failed = true;
            }
            orm_lock_release();
            return 1;
        }
        var resp_buf: u8[>..] = [];
        let mu = g_orm_pool[db_idx].mu;
        if mu != 0 { ffi::mutex_lock(mu); }
        let st = pg_conn_roundtrip_locked(db_idx, wire[..], resp_buf);
        var err_msg: u8[>..] = [];
        var changes: i64 = 0;
        var local_cnames: u8[..63][>..<] = [];
        var local_coids: i64[>..] = [];
        var local_roffs: i64[>..] = [];
        if st == 1 || st == -2 {
            var pos: i64 = 0;
            while pos + 5 <= resp_buf.len {
                let tag = resp_buf[pos];
                let flen = pg_read_be32(resp_buf[..], pos + 1);
                if flen < 4 || pos + 1 + flen > resp_buf.len { break; }
                let body_start = pos + 5;
                let body_end = pos + 1 + flen;
                if tag == 'T' && body_end - body_start >= 2 {
                    local_cnames.clear();
                    local_coids.clear();
                    let ncols = ((resp_buf[body_start] as i64) << 8) | resp_buf[body_start + 1];
                    var p = body_start + 2;
                    for _ in ncols {
                        let nul = find(resp_buf[p..body_end], "\0");
                        if nul < 0 || p + nul + 1 + 18 > body_end { break; }
                        local_cnames.push(kboot_ddd::clip(resp_buf[p..p + nul], 63));
                        let oid = pg_read_be32(resp_buf[..], p + nul + 1 + 6);
                        local_coids.push(oid);
                        p += nul + 1 + 18;
                    }
                } else if tag == 'D' && body_end - body_start >= 2 {
                    local_roffs.push(pos);
                } else if tag == 'C' {
                    changes += pg_parse_cmd_changes(resp_buf[body_start..body_end]);
                } else if tag == 'E' && err_msg.len == 0 {
                    pg_extract_err_msg(resp_buf[body_start..body_end], err_msg);
                } else if tag == 'Z' && body_end - body_start >= 1 {
                    g_orm_pool[db_idx].pg_in_tx = (resp_buf[body_start] != 'I');
                }
                pos += 1 + flen;
            }
            g_orm_pool[db_idx].pg_changes = changes;
        }
        if st != 1 {
            if err_msg.len > 0 {
                g_orm_pool[db_idx].pg_last_err = kboot_ddd::clip(err_msg[..], 255);
            }
        } else {
            g_orm_pool[db_idx].pg_last_err = "";
        }
        if mu != 0 { ffi::mutex_unlock(mu); }

        orm_lock_acquire();
        if pg_stmt_slot_idx_locked(stmt) != sidx { orm_lock_release(); return 1; }
        let wo = if resp_buf.len > 0 { pg_arena_append_locked(resp_buf[..]) } else { 0 };
        var store_ok = (wo >= 0);
        if store_ok {
            g_pg_slots[sidx].wire_off = wo;
            g_pg_slots[sidx].wire_len = resp_buf.len;

            if g_pg_col_used + local_cnames.len > PG_COL_CAP { pg_pool_compact_force_locked(); }
            let cs = g_pg_col_used;
            for i in local_cnames.len {
                if !pg_col_push_locked(local_cnames[i], local_coids[i]) { store_ok = false; break; }
            }
            g_pg_slots[sidx].col_start = cs;
            g_pg_slots[sidx].num_cols = if store_ok { local_cnames.len as! i32 } else { 0 };

            if store_ok {
                if g_pg_row_used + local_roffs.len > PG_ROW_CAP { pg_pool_compact_force_locked(); }
                let rs = g_pg_row_used;
                for i in local_roffs.len {
                    if !pg_row_push_locked(local_roffs[i]) { store_ok = false; break; }
                }
                g_pg_slots[sidx].row_start = rs;
                g_pg_slots[sidx].row_count = if store_ok { local_roffs.len } else { 0 };
            }
        }
        g_pg_slots[sidx].failed = (st != 1) || !store_ok;
        g_pg_slots[sidx].executed = true;
        g_pg_slots[sidx].row_cursor = -1;
        orm_lock_release();
    }

    orm_lock_acquire();
    let s2 = pg_stmt_slot_idx_locked(stmt);
    if s2 < 0 || g_pg_slots[s2].failed { orm_lock_release(); return 1; }
    g_pg_slots[s2].row_cursor += 1;
    let has_row = g_pg_slots[s2].row_cursor < g_pg_slots[s2].row_count;
    orm_lock_release();
    return if has_row { SQLITE_ROW } else { SQLITE_DONE };
}

fn pg_stmt_cell_locked(sidx: i64, col: i32, start_out: i64&, len_out: i64&) -> bool {
    let rc = g_pg_slots[sidx].row_cursor;
    if rc < 0 || rc >= g_pg_slots[sidx].row_count || col < 0 { return false; }
    let wo = g_pg_slots[sidx].wire_off;
    let wl = g_pg_slots[sidx].wire_len;
    let rel_pos = g_pg_row_offsets[g_pg_slots[sidx].row_start + rc];
    if rel_pos < 0 || rel_pos + 5 > wl { return false; }
    let pos = wo + rel_pos;
    let flen = pg_read_be32(g_pg_arena[..], pos + 1);
    let body_start = pos + 5;
    let body_end = pos + 1 + flen;
    if body_end > wo + wl || body_end - body_start < 2 { return false; }
    let ncols = ((g_pg_arena[body_start] as i64) << 8) | g_pg_arena[body_start + 1];
    if col >= ncols { return false; }
    var p = body_start + 2;
    for c in ncols {
        if p + 4 > body_end { return false; }
        let raw_len = pg_read_be32(g_pg_arena[..], p);
        p += 4;
        if c == col {
            if raw_len == 4294967295 || raw_len < 0 || p + raw_len > body_end { return false; }
            start_out = p;
            len_out = raw_len;
            return true;
        }
        if raw_len != 4294967295 && raw_len >= 0 {
            p += raw_len;
        }
    }
    return false;
}

fn pg_stmt_col_count(stmt: u64) -> i32 {
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    let nc = if sidx < 0 { 0 } else { g_pg_slots[sidx].num_cols };
    orm_lock_release();
    return nc;
}

fn pg_stmt_col_type(stmt: u64, col: i32) -> i32 {
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx < 0 { orm_lock_release(); return SQLITE_TYPE_NULL; }
    var st: i64 = 0;
    var ln: i64 = 0;
    if !pg_stmt_cell_locked(sidx, col, st, ln) { orm_lock_release(); return SQLITE_TYPE_NULL; }
    var res = SQLITE_TYPE_TEXT;
    if col >= 0 && col < g_pg_slots[sidx].num_cols {
        let oid = g_pg_col_oids[g_pg_slots[sidx].col_start + col];
        if oid == 20 || oid == 21 || oid == 23 || oid == 16 { res = SQLITE_TYPE_INT; }
        else if oid == 700 || oid == 701 || oid == 1700 { res = SQLITE_TYPE_FLOAT; }
    }
    orm_lock_release();
    return res;
}

fn pg_stmt_col_int(stmt: u64, col: i32) -> i64 {
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx < 0 { orm_lock_release(); return 0; }
    var st: i64 = 0;
    var ln: i64 = 0;
    if !pg_stmt_cell_locked(sidx, col, st, ln) || ln == 0 { orm_lock_release(); return 0; }
    let cell = g_pg_arena[st..st + ln];
    var res: i64 = 0;
    if cell == "t" || cell == "true" { res = 1; }
    else if cell == "f" || cell == "false" { res = 0; }
    else {
        let v, ok = parse_int(cell, 10);
        res = if ok { v } else { 0 };
    }
    orm_lock_release();
    return res;
}

fn pg_stmt_col_real(stmt: u64, col: i32) -> f64 {
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx < 0 { orm_lock_release(); return 0.0; }
    var st: i64 = 0;
    var ln: i64 = 0;
    if !pg_stmt_cell_locked(sidx, col, st, ln) || ln == 0 { orm_lock_release(); return 0.0; }
    let res = pg_parse_f64(g_pg_arena[st..st + ln]);
    orm_lock_release();
    return res;
}

fn pg_stmt_col_text(stmt: u64, col: i32, out: u8[>..]&) -> i32 {
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx < 0 { orm_lock_release(); return 0; }
    var st: i64 = 0;
    var ln: i64 = 0;
    if !pg_stmt_cell_locked(sidx, col, st, ln) { orm_lock_release(); return 0; }
    if ln > 0 { out.append(g_pg_arena[st..st + ln]); }
    orm_lock_release();
    return 1;
}

fn pg_stmt_col_name(stmt: u64, col: i32, out: u8[>..]&) -> i32 {
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx < 0 || col < 0 || col >= g_pg_slots[sidx].num_cols { orm_lock_release(); return 0; }
    out.append(g_pg_col_names[g_pg_slots[sidx].col_start + col][..]);
    orm_lock_release();
    return 1;
}

fn pg_stmt_reset(stmt: u64) -> i32 {
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx < 0 { orm_lock_release(); return 1; }
    g_pg_slots[sidx].param_count = 0;
    g_pg_slots[sidx].executed = false;
    g_pg_slots[sidx].failed = false;
    g_pg_slots[sidx].row_cursor = -1;
    g_pg_slots[sidx].num_cols = 0;
    g_pg_slots[sidx].row_count = 0;
    g_pg_slots[sidx].wire_len = 0;
    orm_lock_release();
    return SQLITE_OK;
}

fn pg_stmt_finalize(stmt: u64) {
    orm_lock_acquire();
    let sidx = pg_stmt_slot_idx_locked(stmt);
    if sidx >= 0 {
        g_pg_slots[sidx].active = false;
        g_pg_slots[sidx].sql_len = 0;
        g_pg_slots[sidx].param_count = 0;
        g_pg_slots[sidx].num_cols = 0;
        g_pg_slots[sidx].row_count = 0;
        g_pg_slots[sidx].wire_len = 0;
        g_pg_active -= 1;
        pg_pool_compact_locked();
    }
    orm_lock_release();
}

// ---------------------------------------------------------------------------
// Compile-Time Declarative Model ORM (`@Table`/`@Column`/`@PrimaryKey`/`@Indexed`)
// Auto-migrates `namespace kboot_models`, zero-SQL inserts/upserts/lookups/pagination.
// ---------------------------------------------------------------------------

fn stmt_bind_val(stmt: u64, idx: i32, v: i64) { let _ = sqlite_bind_int(stmt, idx, v); }
fn stmt_bind_val(stmt: u64, idx: i32, v: i32) { let _ = sqlite_bind_int(stmt, idx, v); }
fn stmt_bind_val(stmt: u64, idx: i32, v: u64) { let _ = sqlite_bind_int(stmt, idx, v as! i64); }
fn stmt_bind_val(stmt: u64, idx: i32, v: u32) { let _ = sqlite_bind_int(stmt, idx, v); }
fn stmt_bind_val(stmt: u64, idx: i32, v: bool) { let _ = sqlite_bind_int(stmt, idx, if v { 1 } else { 0 }); }
fn stmt_bind_val(stmt: u64, idx: i32, v: f64) { let _ = sqlite_bind_real(stmt, idx, v); }
fn stmt_bind_val(stmt: u64, idx: i32, v: f32) { let _ = sqlite_bind_real(stmt, idx, v); }
fn stmt_bind_val(stmt: u64, idx: i32, v: const u8[:]) { let _ = sqlite_bind_text(stmt, idx, v); }

fn create_indexes_sql<T>(out: u8[>..]&) {
    let tbl = decorator_metadata<Table, T>();
    const for <IN, IA, IM> in decorated<Indexed, T> {
        const for <CN, CA, CM> in decorated<Column, T> {
            const if CN == IN {
                format(out, "CREATE INDEX IF NOT EXISTS idx_", tbl.name, "_", CM.name,
                       " ON ", tbl.name, "(", CM.name, ");\n");
            }
        }
    }
}

// Auto-discover and create tables + indexes for every `@Table` struct in `namespace kboot_models`.
fn auto_migrate_models(db: const Db&) -> i64, kboot_ddd::DomainError {
    var migrated: i64 = 0;
    const for <Name, MType, Meta> in decorated<Table, namespace kboot_models> {
        var ddl: u8[>..] = [];
        create_table_sql<MType>(ddl);
        ddl.push('\n');
        create_indexes_sql<MType>(ddl);
        let err = db_exec(db, ddl[..]);
        if kboot_ddd::is_err(err) { return migrated, err; }
        migrated += 1;
    }
    return migrated, kboot_ddd::ok_err();
}

fn insert_model_impl<T>(db: const Db&, model: T, or_replace: bool) -> kboot_ddd::DomainError {
    let tbl = decorator_metadata<Table, T>();
    var sql: u8[>..] = [];
    var pk: u8[>..] = [];
    let has_pk = model_pk_col<T>(pk);
    if or_replace && !has_pk {
        format(sql, "INSERT OR REPLACE INTO ", tbl.name, " (");
    } else {
        format(sql, "INSERT INTO ", tbl.name, " (");
    }
    var cols: i64 = 0;
    const for <FN, FA, CM> in decorated<Column, T> {
        if cols > 0 { sql.append(", "); }
        sql.append(CM.name);
        cols += 1;
    }
    if cols == 0 {
        return kboot_ddd::err_invariant("no_columns", "model has no @Column fields");
    }
    sql.append(") VALUES (");
    for i in cols {
        if i > 0 { sql.append(", "); }
        sql.push('?');
    }
    sql.push(')');
    if or_replace && has_pk {
        format(sql, " ON CONFLICT(", pk[..], ") DO UPDATE SET ");
        var ucols: i64 = 0;
        const for <FN, FA, CM> in decorated<Column, T> {
            if !is_pk_field<T>(FN) {
                if ucols > 0 { sql.append(", "); }
                format(sql, CM.name, " = excluded.", CM.name);
                ucols += 1;
            }
        }
        if ucols == 0 {
            sql.clear();
            format(sql, "INSERT INTO ", tbl.name, " (");
            var c2: i64 = 0;
            const for <FN, FA, CM> in decorated<Column, T> {
                if c2 > 0 { sql.append(", "); }
                sql.append(CM.name);
                c2 += 1;
            }
            sql.append(") VALUES (");
            for i in c2 {
                if i > 0 { sql.append(", "); }
                sql.push('?');
            }
            format(sql, ") ON CONFLICT(", pk[..], ") DO NOTHING");
        }
    }

    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return err; }
    defer sqlite_finalize(stmt);
    var bidx: i32 = 1;
    const for <FN, FA, CM> in decorated<Column, T> {
        stmt_bind_val(stmt, bidx, model.FA);
        bidx += 1;
    }
    if sqlite_step(stmt) != SQLITE_DONE {
        return kboot_ddd::err_conflict("model_insert_conflict", "insert failed (constraint violation)");
    }
    return kboot_ddd::ok_err();
}

fn insert_model<T>(db: const Db&, model: T) -> kboot_ddd::DomainError {
    return insert_model_impl(db, model, false);
}

fn upsert_model<T>(db: const Db&, model: T) -> kboot_ddd::DomainError {
    return insert_model_impl(db, model, true);
}

fn model_pk_col<T>(out: u8[>..]&) -> bool {
    const for <PN, PA, PM> in decorated<PrimaryKey, T> {
        const for <CN, CA, CM> in decorated<Column, T> {
            const if CN == PN {
                out.append(CM.name);
                return true;
            }
        }
        out.append(PN);
        return true;
    }
    return false;
}

fn find_by_id_json<T>(db: const Db&, id: const u8[:], out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    let tbl = decorator_metadata<Table, T>();
    var pk: u8[>..] = [];
    if !model_pk_col<T>(pk) {
        return false, kboot_ddd::err_invariant("no_primary_key", "model has no @PrimaryKey field");
    }
    var sql: u8[>..] = [];
    format(sql, "SELECT * FROM ", tbl.name, " WHERE ", pk[..], " = ? LIMIT 1");
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return false, err; }
    defer sqlite_finalize(stmt);
    let _ = sqlite_bind_text(stmt, 1, id);
    let rc = sqlite_step(stmt);
    if rc != SQLITE_ROW {
        if rc != SQLITE_DONE { return false, kboot_ddd::err_infra("model_find_failed", "select by id failed"); }
        return false, kboot_ddd::ok_err();
    }
    row_to_json(stmt, out);
    return true, kboot_ddd::ok_err();
}

fn delete_by_id<T>(db: const Db&, id: const u8[:]) -> bool, kboot_ddd::DomainError {
    let tbl = decorator_metadata<Table, T>();
    var pk: u8[>..] = [];
    if !model_pk_col<T>(pk) {
        return false, kboot_ddd::err_invariant("no_primary_key", "model has no @PrimaryKey field");
    }
    var sql: u8[>..] = [];
    format(sql, "DELETE FROM ", tbl.name, " WHERE ", pk[..], " = ?");
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return false, err; }
    let _ = sqlite_bind_text(stmt, 1, id);
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE { return false, kboot_ddd::err_infra("model_delete_failed", "delete statement failed"); }
    return sqlite_changes(db.handle) > 0, kboot_ddd::ok_err();
}

fn paginate_model_json<T>(db: const Db&, order_col: const u8[:], desc: bool,
                          page: i64, per_page: i64, out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    let tbl = decorator_metadata<Table, T>();
    var qb = QueryBuilder { .. };
    qb_from(qb, tbl.name);
    if order_col.len > 0 { qb_order_by(qb, order_col, desc); }
    return qb_paginate_json(db, qb, page, per_page, out);
}

fn models_manifest_json(out: u8[>..]&) {
    out.push('[');
    var count: i64 = 0;
    const for <Name, MType, Meta> in decorated<Table, namespace kboot_models> {
        if count > 0 { out.push(','); }
        out.append("{\"model\":"); json::format_string(out, Name);
        out.append(",\"table\":"); json::format_string(out, Meta.name);
        out.push('}');
        count += 1;
    }
    out.push(']');
}

// ---------------------------------------------------------------------------
// Typed Model Hydration, Update, Count & Automatic Transactions (v0.5.0)
// ---------------------------------------------------------------------------

fn stmt_read_val(stmt: u64, col: i32, target: i64&) { target = sqlite_col_int(stmt, col); }
fn stmt_read_val(stmt: u64, col: i32, target: i32&) { target = sqlite_col_int(stmt, col) as! i32; }
fn stmt_read_val(stmt: u64, col: i32, target: u64&) { target = sqlite_col_int(stmt, col) as! u64; }
fn stmt_read_val(stmt: u64, col: i32, target: u32&) { target = sqlite_col_int(stmt, col) as! u32; }
fn stmt_read_val(stmt: u64, col: i32, target: bool&) { target = sqlite_col_int(stmt, col) != 0; }
fn stmt_read_val(stmt: u64, col: i32, target: f64&) { target = sqlite_col_real(stmt, col); }
fn stmt_read_val(stmt: u64, col: i32, target: f32&) { target = sqlite_col_real(stmt, col) as f32; }
fn stmt_read_val<S>(stmt: u64, col: i32, target: S&) {
    var tmp: u8[>..] = [];
    stmt_text(stmt, col, tmp);
    target.clear();
    let lim = if target.cap > 0 && tmp.len > target.cap { target.cap } else { tmp.len };
    target.append(tmp[..lim]);
}

// Hydrate a `@Table` row directly into a strongly-typed K struct `target` by `@PrimaryKey`.
fn find_by_id<T>(db: const Db&, id: const u8[:], target: T&) -> bool, kboot_ddd::DomainError {
    let tbl = decorator_metadata<Table, T>();
    var pk: u8[>..] = [];
    if !model_pk_col<T>(pk) {
        return false, kboot_ddd::err_invariant("no_primary_key", "model has no @PrimaryKey field");
    }
    var sql: u8[>..] = [];
    sql.append("SELECT ");
    var cols: i64 = 0;
    const for <FN, FA, CM> in decorated<Column, T> {
        if cols > 0 { sql.append(", "); }
        sql.append(CM.name);
        cols += 1;
    }
    if cols == 0 {
        return false, kboot_ddd::err_invariant("no_columns", "model has no @Column fields");
    }
    format(sql, " FROM ", tbl.name, " WHERE ", pk[..], " = ? LIMIT 1");
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return false, err; }
    defer sqlite_finalize(stmt);
    let _ = sqlite_bind_text(stmt, 1, id);
    let rc = sqlite_step(stmt);
    if rc != SQLITE_ROW {
        if rc != SQLITE_DONE { return false, kboot_ddd::err_infra("model_find_failed", "select by id failed"); }
        return false, kboot_ddd::ok_err();
    }
    var cidx: i32 = 0;
    const for <FN, FA, CM> in decorated<Column, T> {
        stmt_read_val(stmt, cidx, target.FA);
        cidx += 1;
    }
    return true, kboot_ddd::ok_err();
}

// Update all non-primary-key `@Column` fields of a `@Table` struct by its `@PrimaryKey`.
fn update_model<T>(db: const Db&, model: T) -> bool, kboot_ddd::DomainError {
    let tbl = decorator_metadata<Table, T>();
    var pk: u8[>..] = [];
    if !model_pk_col<T>(pk) {
        return false, kboot_ddd::err_invariant("no_primary_key", "model has no @PrimaryKey field");
    }
    var sql: u8[>..] = [];
    format(sql, "UPDATE ", tbl.name, " SET ");
    var set_cols: i64 = 0;
    const for <FN, FA, CM> in decorated<Column, T> {
        if !is_pk_field<T>(FN) {
            if set_cols > 0 { sql.append(", "); }
            format(sql, CM.name, " = ?");
            set_cols += 1;
        }
    }
    if set_cols == 0 {
        return false, kboot_ddd::err_invariant("no_updatable_columns", "model has no non-PK columns");
    }
    format(sql, " WHERE ", pk[..], " = ?");
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return false, err; }
    var bidx: i32 = 1;
    const for <FN, FA, CM> in decorated<Column, T> {
        if !is_pk_field<T>(FN) {
            stmt_bind_val(stmt, bidx, model.FA);
            bidx += 1;
        }
    }
    var bound_pk = false;
    const for <PN, PA, PM> in decorated<PrimaryKey, T> {
        if !bound_pk {
            stmt_bind_val(stmt, bidx, model.PA);
            bound_pk = true;
        }
    }
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE {
        return false, kboot_ddd::err_infra("model_update_failed", "update statement failed");
    }
    return sqlite_changes(db.handle) > 0, kboot_ddd::ok_err();
}

fn count_models<T>(db: const Db&) -> i64, kboot_ddd::DomainError {
    let tbl = decorator_metadata<Table, T>();
    var qb = QueryBuilder { .. };
    qb_from(qb, tbl.name);
    return qb_count(db, qb);
}

// Execute `Op` inside a BEGIN IMMEDIATE transaction: auto-commits on ok, auto-rolls back on error.
fn db_transaction<Op>(db: const Db&) -> kboot_ddd::DomainError {
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }
    let err = Op();
    if kboot_ddd::is_err(err) {
        let _ = db_rollback(db);
        return err;
    }
    return db_commit(db);
}

// ---------------------------------------------------------------------------
// Durable TTL Cache Store & Atomic Lease-Fenced Distributed Locks
// Formally verified by `specs/tla/DistributedLock.tla`.
// ---------------------------------------------------------------------------

fn init_cache_and_lock_tables(db: const Db&) -> kboot_ddd::DomainError {
    return db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_cache (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            expires_at_ms BIGINT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS _kboot_locks (
            name TEXT PRIMARY KEY,
            owner_token TEXT NOT NULL,
            lease_epoch BIGINT NOT NULL DEFAULT 1,
            expires_at_ms BIGINT NOT NULL
        );
        """);
}

fn cache_put(db: const Db&, key: const u8[:], value: const u8[:], ttl_ms: i64, now_ms: i64) -> kboot_ddd::DomainError {
    let exp = if ttl_ms > 0 { orm_sat_exp_ms(now_ms, ttl_ms) } else { 0 };
    if sqlite_cache_put_fast(db.handle, key, value, exp) != 0 {
        return kboot_ddd::err_infra("cache_put_failed", "failed writing cache entry");
    }
    return kboot_ddd::ok_err();
}

fn cache_get(db: const Db&, key: const u8[:], now_ms: i64, out: u8[>..]&) -> bool {
    return sqlite_cache_get_fast(db.handle, key, now_ms, out) != 0;
}

fn cache_forget(db: const Db&, key: const u8[:]) -> bool {
    let stmt, err = db_prepare(db, "DELETE FROM _kboot_cache WHERE key = ?");
    if kboot_ddd::is_err(err) { return false; }
    let _ = sqlite_bind_text(stmt, 1, key);
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE { return false; }
    return sqlite_changes(db.handle) > 0;
}

fn cache_prune_expired(db: const Db&, now_ms: i64) -> i64 {
    let stmt, err = db_prepare(db, "DELETE FROM _kboot_cache WHERE expires_at_ms > 0 AND expires_at_ms <= ?");
    if kboot_ddd::is_err(err) { return 0; }
    let _ = sqlite_bind_int(stmt, 1, now_ms);
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE { return 0; }
    return sqlite_changes(db.handle);
}

fn cache_increment(db: const Db&, key: const u8[:], delta: i64, ttl_ms: i64, now_ms: i64) -> i64, kboot_ddd::DomainError {
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }
    var cur_s: u8[>..] = [];
    var cur_val: i64 = 0;
    if cache_get(db, key, now_ms, cur_s) {
        let parsed, ok = parse_int(trim(cur_s[..]), 10);
        if ok { cur_val = parsed; }
    }
    let next_val = cur_val + delta;
    var next_s: u8[>..] = [];
    format(next_s, next_val);
    let ep = cache_put(db, key, next_s[..], ttl_ms, now_ms);
    if kboot_ddd::is_err(ep) {
        let _ = db_rollback(db);
        return 0, ep;
    }
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    return next_val, kboot_ddd::ok_err();
}

struct DistributedLock {
    name: u8[..127] = "",
    owner_token: u8[..63] = "",
    lease_epoch: i64 = 0,
    expires_at_ms: i64 = 0,
}

fn lock_acquire(db: const Db&, name: const u8[:], ttl_ms: i64, now_ms: i64,
                lock_out: DistributedLock&) -> bool, kboot_ddd::DomainError {
    if name.len == 0 || name.len > 127 {
        return false, kboot_ddd::err_validation("name", "lock name must be 1..127 bytes");
    }
    if ttl_ms <= 0 {
        return false, kboot_ddd::err_validation("ttl_ms", "lock TTL must be positive");
    }
    let tok = kboot_ddd::entity_id_new("lck").raw;
    let exp = orm_sat_exp_ms(now_ms, ttl_ms);
    let epoch = sqlite_lock_acquire_fast(db.handle, name, tok[..], exp, now_ms);
    if epoch < 0 {
        return false, kboot_ddd::err_infra("lock_acquire_failed", "failed acquiring distributed lock");
    }
    if epoch == 0 { return false, kboot_ddd::ok_err(); }
    lock_out = DistributedLock {
        name: name,
        owner_token: tok,
        lease_epoch: epoch,
        expires_at_ms: exp,
    };
    return true, kboot_ddd::ok_err();
}

// Renew an active lock lease (fenced by owner_token + lease_epoch + unexpired check).
fn lock_renew(db: const Db&, lock: DistributedLock&, ttl_ms: i64, now_ms: i64) -> bool, kboot_ddd::DomainError {
    if ttl_ms <= 0 {
        return false, kboot_ddd::err_validation("ttl_ms", "lock TTL must be positive");
    }
    let new_exp = orm_sat_exp_ms(now_ms, ttl_ms);
    let upd, eu = db_prepare(db, """
        UPDATE _kboot_locks
        SET expires_at_ms = ?
        WHERE name = ? AND owner_token = ? AND lease_epoch = ? AND expires_at_ms > ?
        """);
    if kboot_ddd::is_err(eu) { return false, eu; }
    let _ = sqlite_bind_int(upd, 1, new_exp);
    let _ = sqlite_bind_text(upd, 2, lock.name[..]);
    let _ = sqlite_bind_text(upd, 3, lock.owner_token[..]);
    let _ = sqlite_bind_int(upd, 4, lock.lease_epoch);
    let _ = sqlite_bind_int(upd, 5, now_ms);
    let urc = sqlite_step(upd);
    sqlite_finalize(upd);
    if urc != SQLITE_DONE {
        return false, kboot_ddd::err_infra("lock_renew_failed", "failed renewing distributed lock");
    }
    if sqlite_changes(db.handle) > 0 {
        lock.expires_at_ms = new_exp;
        return true, kboot_ddd::ok_err();
    }
    return false, kboot_ddd::ok_err();
}

// Release a lock ONLY if still owned by this exact (owner_token, lease_epoch).
// Preserves the lock row and `lease_epoch` (setting `expires_at_ms = 0`, `owner_token = ''`)
// so subsequent acquisitions strictly advance the Kleppmann fencing epoch (`epoch + 1`).
fn lock_release(db: const Db&, lock: const DistributedLock&) -> bool, kboot_ddd::DomainError {
    return sqlite_lock_release_fast(db.handle, lock.name[..], lock.owner_token[..], lock.lease_epoch) != 0, kboot_ddd::ok_err();
}

// RAII guard for fenced distributed locks (`using var lk = kboot_orm::lock_acquire_guard(...)`).
// Automatically releases `(owner_token, lease_epoch)` on scope exit, early return, or async cancel.
struct DistributedLockGuard {
    db: Db = Db { .. },
    lock: DistributedLock = DistributedLock { .. },
    active: bool = false,
    err: kboot_ddd::DomainError = kboot_ddd::DomainError { .. },
}

fn lock_acquire_guard(db: Db, name: const u8[:], ttl_ms: i64, now_ms: i64) -> DistributedLockGuard {
    var lk = DistributedLock { .. };
    let acquired, err = lock_acquire(db, name, ttl_ms, now_ms, lk);
    return DistributedLockGuard { db: db, lock: lk, active: acquired && err.is_ok(), err: err };
}

fn dispose(g: DistributedLockGuard&) {
    if g.active && g.db.handle != 0 {
        let _, _ = lock_release(g.db, g.lock);
        g.active = false;
    }
}

// Verify whether a holder still owns an active, unexpired lease at `now_ms`.
fn lock_fence_check(db: const Db&, lock: const DistributedLock&, now_ms: i64) -> bool {
    let sel, es = db_prepare(db,
        "SELECT 1 FROM _kboot_locks WHERE name = ? AND owner_token = ? AND lease_epoch = ? AND expires_at_ms > ? LIMIT 1");
    if kboot_ddd::is_err(es) { return false; }
    defer sqlite_finalize(sel);
    let _ = sqlite_bind_text(sel, 1, lock.name[..]);
    let _ = sqlite_bind_text(sel, 2, lock.owner_token[..]);
    let _ = sqlite_bind_int(sel, 3, lock.lease_epoch);
    let _ = sqlite_bind_int(sel, 4, now_ms);
    return sqlite_step(sel) == SQLITE_ROW;
}

// ---------------------------------------------------------------------------
// Kense OS Production Multi-Connection Pool with Tenant RLS Reset & Fencing
// (Formally verified by specs/tla/TenantPoolIsolation.tla)
// ---------------------------------------------------------------------------

const POOL_SLOT_EMPTY: i32 = 0;
const POOL_SLOT_IDLE: i32 = 1;
const POOL_SLOT_CHECKED_OUT: i32 = 2;
const POOL_SLOT_RESETTING: i32 = 3;

struct DbPoolConfig {
    url: u8[..255] = "",
    max_conns: i32 = 8,
    acquire_timeout_ms: i32 = 5000,
    reset_on_release: bool = true,
}

struct DbPool {
    ptr: u64 = 0,
    is_pg: bool = false,
    url: u8[..255] = "",
}

struct PooledConn {
    pool_ptr: u64 = 0,
    slot_idx: i32 = -1,
    lease_gen: i64 = 0,
    db: Db = Db { .. },
    tenant_bound: bool = false,
    tenant_org: u8[..63] = "",
    tenant_project: u8[..63] = "",
}

struct DbPoolStats {
    max_conns: i32 = 0,
    active_conns: i64 = 0,
    idle_conns: i64 = 0,
    total_checkouts: i64 = 0,
    total_resets: i64 = 0,
    evicted_dirty_conns: i64 = 0,
    rejected_stale_releases: i64 = 0,
}

// Process-shared heap layout (allocated via ffi::alloc so all OS threads share identical pool state):
// Header (10 x i64 = 80B):
//   0: active (1/0), 1: mu, 2: cv, 3: max_conns, 4: acquire_timeout_ms,
//   5: reset_on_release, 6: total_checkouts, 7: total_resets, 8: evicted_dirty_conns, 9: rejected_stale_releases
// Slots (32 x 4 x i64 = 1024B starting at byte offset 80):
//   +0: state (EMPTY=0, IDLE=1, CHECKED_OUT=2, RESETTING=3)
//   +8: lease_gen (strictly monotonic per-slot fencing token)
//   +16: db_handle (u64 stored as i64)
//   +24: last_used_ms
const POOL_HDR_BYTES: i64 = 80;
const POOL_SLOT_STRIDE: i64 = 32;
const POOL_TOTAL_BYTES: i64 = 80 + 32 * 32;

fn pool_ld(base: u64, off: i64) -> i64 { return ffi::atomic_load_i64(base + (off as u64)); }
fn pool_st(base: u64, off: i64, v: i64) { ffi::atomic_store_i64(base + (off as u64), v); }
fn pool_slot_off(slot_idx: i32, field_off: i64) -> i64 { return POOL_HDR_BYTES + (slot_idx * POOL_SLOT_STRIDE) + field_off; }

fn db_pool_open(cfg: DbPoolConfig) -> DbPool, kboot_ddd::DomainError {
    if cfg.url.len == 0 {
        return DbPool { .. }, kboot_ddd::err_validation("url", "database pool URL is required");
    }
    let eff_max = if cfg.max_conns <= 0 { 8 } else if cfg.max_conns > 32 { 32 } else { cfg.max_conns };
    let eff_to = if cfg.acquire_timeout_ms <= 0 { 5000 } else { cfg.acquire_timeout_ms };

    let ptr = ffi::alloc(POOL_TOTAL_BYTES);
    if ptr == 0 {
        return DbPool { .. }, kboot_ddd::err_infra("db_pool_oom", "failed allocating shared DbPool block");
    }
    let mu = ffi::mutex_new();
    let cv = ffi::cond_new();
    if mu == 0 || cv == 0 {
        if mu != 0 { ffi::mutex_free(mu); }
        if cv != 0 { ffi::cond_free(cv); }
        ffi::free(ptr);
        return DbPool { .. }, kboot_ddd::err_infra("db_pool_sync_failed", "failed initializing DbPool mutex/condvar");
    }

    for i in (POOL_TOTAL_BYTES / 8) {
        pool_st(ptr, i * 8, 0);
    }
    pool_st(ptr, 0, 1);
    pool_st(ptr, 8, mu as! i64);
    pool_st(ptr, 16, cv as! i64);
    pool_st(ptr, 24, eff_max);
    pool_st(ptr, 32, eff_to);
    pool_st(ptr, 40, if cfg.reset_on_release { 1 } else { 0 });

    let is_pg = starts_with(cfg.url[..], "postgres://") || starts_with(cfg.url[..], "postgresql://");
    // Pre-warm all `eff_max` pool connections on the owning thread so every spawned OS worker thread
    // inherits valid underlying driver handles while sharing the process-wide pool checkout table.
    let now = kboot_ddd::now_ms();
    for i in eff_max {
        var d, e = db_open_url(cfg.url[..]);
        if kboot_ddd::is_err(e) {
            for j in i {
                let h = pool_ld(ptr, pool_slot_off(j, 16)) as! u64;
                if h != 0 {
                    var cd = Db { handle: h, driver: if is_pg { "postgres" } else { "sqlite" } };
                    db_close(cd);
                }
            }
            ffi::cond_free(cv);
            ffi::mutex_free(mu);
            ffi::free(ptr);
            return DbPool { .. }, e;
        }
        pool_st(ptr, pool_slot_off(i, 0), POOL_SLOT_IDLE);
        pool_st(ptr, pool_slot_off(i, 8), 0);
        pool_st(ptr, pool_slot_off(i, 16), d.handle as! i64);
        pool_st(ptr, pool_slot_off(i, 24), now);
    }
    return DbPool { ptr: ptr, is_pg: is_pg, url: cfg.url }, kboot_ddd::ok_err();
}

fn db_pool_acquire(pool: const DbPool&, conn_out: PooledConn&) -> kboot_ddd::DomainError {
    if pool.ptr == 0 {
        return kboot_ddd::err_infra("db_pool_invalid", "invalid DbPool handle");
    }
    let ptr = pool.ptr;
    let mu = pool_ld(ptr, 8) as! u64;
    let cv = pool_ld(ptr, 16) as! u64;
    let max_c = pool_ld(ptr, 24) as! i32;
    let to_ms = pool_ld(ptr, 32);
    let deadline = kboot_ddd::now_ms() + to_ms;
    let drv = if pool.is_pg { "postgres" } else { "sqlite" };

    ffi::mutex_lock(mu);
    while true {
        if pool_ld(ptr, 0) == 0 {
            ffi::mutex_unlock(mu);
            return kboot_ddd::err_infra("db_pool_closed", "DbPool is closed");
        }
        // Pass 1: reuse an already-clean POOL_SLOT_IDLE connection
        var found_slot: i32 = -1;
        var lease_gen: i64 = 0;
        var db_h: u64 = 0;
        for i in max_c {
            if pool_ld(ptr, pool_slot_off(i, 0)) == POOL_SLOT_IDLE {
                let ng = pool_ld(ptr, pool_slot_off(i, 8)) + 1;
                pool_st(ptr, pool_slot_off(i, 0), POOL_SLOT_CHECKED_OUT);
                pool_st(ptr, pool_slot_off(i, 8), ng);
                pool_st(ptr, pool_slot_off(i, 24), kboot_ddd::now_ms());
                pool_st(ptr, 48, pool_ld(ptr, 48) + 1);
                found_slot = i;
                lease_gen = ng;
                db_h = pool_ld(ptr, pool_slot_off(i, 16)) as! u64;
                break;
            }
        }
        if found_slot >= 0 {
            ffi::mutex_unlock(mu);
            conn_out = PooledConn {
                pool_ptr: ptr,
                slot_idx: found_slot,
                lease_gen: lease_gen,
                db: Db { handle: db_h, driver: drv },
                tenant_bound: false,
                tenant_org: "",
                tenant_project: "",
            };
            return kboot_ddd::ok_err();
        }
        // Pass 2: if a slot was evicted to EMPTY after a dirty reset, dial a replacement connection
        for i in max_c {
            if pool_ld(ptr, pool_slot_off(i, 0)) == POOL_SLOT_EMPTY {
                let ng = pool_ld(ptr, pool_slot_off(i, 8)) + 1;
                pool_st(ptr, pool_slot_off(i, 0), POOL_SLOT_CHECKED_OUT);
                pool_st(ptr, pool_slot_off(i, 8), ng);
                pool_st(ptr, 48, pool_ld(ptr, 48) + 1);
                found_slot = i;
                lease_gen = ng;
                break;
            }
        }
        if found_slot >= 0 {
            ffi::mutex_unlock(mu);
            let fresh_db, oe = db_open_url(pool.url[..]);
            if kboot_ddd::is_err(oe) {
                ffi::mutex_lock(mu);
                if pool_ld(ptr, pool_slot_off(found_slot, 8)) == lease_gen {
                    pool_st(ptr, pool_slot_off(found_slot, 0), POOL_SLOT_EMPTY);
                    pool_st(ptr, pool_slot_off(found_slot, 16), 0);
                }
                ffi::cond_signal(cv);
                ffi::mutex_unlock(mu);
                return oe;
            }
            ffi::mutex_lock(mu);
            pool_st(ptr, pool_slot_off(found_slot, 16), fresh_db.handle as! i64);
            pool_st(ptr, pool_slot_off(found_slot, 24), kboot_ddd::now_ms());
            ffi::mutex_unlock(mu);
            conn_out = PooledConn {
                pool_ptr: ptr,
                slot_idx: found_slot,
                lease_gen: lease_gen,
                db: fresh_db,
                tenant_bound: false,
                tenant_org: "",
                tenant_project: "",
            };
            return kboot_ddd::ok_err();
        }

        let rem = deadline - kboot_ddd::now_ms();
        if rem <= 0 {
            ffi::mutex_unlock(mu);
            return kboot_ddd::err_infra("db_pool_timeout", "timed out waiting for database pool connection");
        }
        let wait_ms = if rem > 25 { 25 } else { rem };
        let _ = ffi::cond_timedwait_ms(cv, mu, wait_ms);
    }
    ffi::mutex_unlock(mu);
    return kboot_ddd::err_infra("db_pool_timeout", "timed out waiting for database pool connection");
}

// Bind a validated Kense OS tenant scope to this checked-out connection.
// On PostgreSQL, applies transaction-local RLS GUC variables (`app.org_id`, `app.project_id`, `app.actor_id`).
fn db_pool_bind_tenant(conn: PooledConn&, scope: const kboot_ddd::ProjectScope&) -> kboot_ddd::DomainError {
    let ve = kboot_ddd::project_scope_validate(scope);
    if kboot_ddd::is_err(ve) { return ve; }
    if conn.db.handle == 0 || conn.pool_ptr == 0 || conn.slot_idx < 0 {
        return kboot_ddd::err_infra("db_pool_conn_invalid", "pooled connection is not active");
    }
    if conn.db.driver[..] == "postgres" {
        let st, pe = db_prepare(conn.db,
            "SELECT set_config('app.org_id', ?, true), set_config('app.project_id', ?, true), set_config('app.actor_id', ?, true)");
        if kboot_ddd::is_err(pe) { return pe; }
        let _ = sqlite_bind_text(st, 1, scope.org_id[..]);
        let _ = sqlite_bind_text(st, 2, scope.project_id[..]);
        let _ = sqlite_bind_text(st, 3, scope.actor_id[..]);
        let rc = sqlite_step(st);
        sqlite_finalize(st);
        if rc != SQLITE_ROW && rc != SQLITE_DONE {
            return kboot_ddd::err_infra("db_rls_bind_failed", "failed setting PostgreSQL RLS tenant session variables");
        }
    }
    conn.tenant_bound = true;
    conn.tenant_org = scope.org_id;
    conn.tenant_project = scope.project_id;
    return kboot_ddd::ok_err();
}

// Cleanly scrub any uncommitted transaction and tenant session state before returning a connection to idle.
// Returns false if scrubbing fails, signaling `db_pool_release` to evict the poisoned connection instead.
fn db_pool_reset_session(conn: PooledConn&, full_discard: bool) -> bool {
    if conn.db.handle == 0 || !orm_conn_active(conn.db.handle) {
        return false;
    }
    if !orm_in_autocommit(conn.db.handle) {
        let rb = db_rollback(conn.db);
        if kboot_ddd::is_err(rb) { return false; }
    }
    if conn.db.driver[..] == "postgres" {
        let sql = if full_discard {
            "DISCARD ALL;"
        } else {
            "SELECT set_config('app.org_id', '', false), set_config('app.project_id', '', false), set_config('app.actor_id', '', false);"
        };
        let re = db_exec(conn.db, sql);
        if kboot_ddd::is_err(re) { return false; }
    }
    conn.tenant_bound = false;
    conn.tenant_org = "";
    conn.tenant_project = "";
    return true;
}

// Release a checked-out connection back to the pool with lease-generation fencing and mandatory session reset.
// Stale/duplicate releases are rejected; connections failing reset are evicted/closed and never returned to idle.
fn db_pool_release(pool: const DbPool&, conn: PooledConn&) -> bool {
    if pool.ptr == 0 || conn.pool_ptr != pool.ptr || conn.slot_idx < 0 || conn.slot_idx >= 32 {
        return false;
    }
    let ptr = pool.ptr;
    let mu = pool_ld(ptr, 8) as! u64;
    let cv = pool_ld(ptr, 16) as! u64;
    let sidx = conn.slot_idx;

    ffi::mutex_lock(mu);
    if pool_ld(ptr, 0) == 0 ||
       pool_ld(ptr, pool_slot_off(sidx, 0)) != POOL_SLOT_CHECKED_OUT ||
       pool_ld(ptr, pool_slot_off(sidx, 8)) != conn.lease_gen {
        if pool_ld(ptr, 0) != 0 {
            pool_st(ptr, 72, pool_ld(ptr, 72) + 1);
        }
        ffi::mutex_unlock(mu);
        return false;
    }
    // Transition to RESETTING under lock so no other worker can touch this slot while scrubbing.
    pool_st(ptr, pool_slot_off(sidx, 0), POOL_SLOT_RESETTING);
    let full_discard = pool_ld(ptr, 40) != 0;
    ffi::mutex_unlock(mu);

    let clean = db_pool_reset_session(conn, full_discard);

    ffi::mutex_lock(mu);
    if clean && pool_ld(ptr, 0) != 0 {
        pool_st(ptr, pool_slot_off(sidx, 0), POOL_SLOT_IDLE);
        pool_st(ptr, pool_slot_off(sidx, 24), kboot_ddd::now_ms());
        pool_st(ptr, 56, pool_ld(ptr, 56) + 1);
    } else {
        // Poisoned / broken connection: evict & close immediately, never leak dirty session to idle!
        db_close(conn.db);
        pool_st(ptr, pool_slot_off(sidx, 0), POOL_SLOT_EMPTY);
        pool_st(ptr, pool_slot_off(sidx, 16), 0);
        pool_st(ptr, 64, pool_ld(ptr, 64) + 1);
    }
    ffi::cond_signal(cv);
    ffi::mutex_unlock(mu);

    conn.db.handle = 0;
    conn.lease_gen = 0;
    return clean;
}

// Scoped multi-tenant runner: acquires pooled conn -> BEGIN -> binds RLS tenant scope -> runs Body(db) ->
// COMMIT/ROLLBACK -> guaranteed fenced release & session reset via defer.
fn db_pool_with_tenant<Body>(pool: const DbPool&, scope: const kboot_ddd::ProjectScope&) -> kboot_ddd::DomainError {
    let ve = kboot_ddd::project_scope_validate(scope);
    if kboot_ddd::is_err(ve) { return ve; }
    var pc = PooledConn { .. };
    let ae = db_pool_acquire(pool, pc);
    if kboot_ddd::is_err(ae) { return ae; }
    defer { let _ = db_pool_release(pool, pc); };

    let eb = db_begin(pc.db);
    if kboot_ddd::is_err(eb) { return eb; }
    let tb = db_pool_bind_tenant(pc, scope);
    if kboot_ddd::is_err(tb) {
        let _ = db_rollback(pc.db);
        return tb;
    }
    let res = Body(pc.db);
    if kboot_ddd::is_err(res) {
        let _ = db_rollback(pc.db);
        return res;
    }
    return db_commit(pc.db);
}

fn db_pool_stats(pool: const DbPool&, out: DbPoolStats&) -> bool {
    if pool.ptr == 0 { return false; }
    let ptr = pool.ptr;
    let mu = pool_ld(ptr, 8) as! u64;
    ffi::mutex_lock(mu);
    if pool_ld(ptr, 0) == 0 {
        ffi::mutex_unlock(mu);
        return false;
    }
    let max_c = pool_ld(ptr, 24) as! i32;
    var active: i64 = 0;
    var idle: i64 = 0;
    for i in max_c {
        let st = pool_ld(ptr, pool_slot_off(i, 0));
        if st == POOL_SLOT_CHECKED_OUT || st == POOL_SLOT_RESETTING { active += 1; }
        else if st == POOL_SLOT_IDLE { idle += 1; }
    }
    out = DbPoolStats {
        max_conns: max_c,
        active_conns: active,
        idle_conns: idle,
        total_checkouts: pool_ld(ptr, 48),
        total_resets: pool_ld(ptr, 56),
        evicted_dirty_conns: pool_ld(ptr, 64),
        rejected_stale_releases: pool_ld(ptr, 72),
    };
    ffi::mutex_unlock(mu);
    return true;
}

fn db_pool_close(pool: DbPool&) {
    if pool.ptr == 0 { return; }
    let ptr = pool.ptr;
    let mu = pool_ld(ptr, 8) as! u64;
    let cv = pool_ld(ptr, 16) as! u64;
    let drv = if pool.is_pg { "postgres" } else { "sqlite" };
    ffi::mutex_lock(mu);
    pool_st(ptr, 0, 0);
    let max_c = pool_ld(ptr, 24) as! i32;
    for i in max_c {
        let h = pool_ld(ptr, pool_slot_off(i, 16)) as! u64;
        if h != 0 {
            var d = Db { handle: h, driver: drv };
            db_close(d);
            pool_st(ptr, pool_slot_off(i, 16), 0);
            pool_st(ptr, pool_slot_off(i, 0), POOL_SLOT_EMPTY);
        }
    }
    ffi::cond_broadcast(cv);
    ffi::mutex_unlock(mu);
    ffi::cond_free(cv);
    ffi::mutex_free(mu);
    ffi::free(ptr);
    pool.ptr = 0;
}

// ---------------------------------------------------------------------------
// Kense OS Governance Tables: Hash-Chained Audit Log, Idempotent Usage Metering,
// Migration Checksum Verification & pgvector Formatting
// ---------------------------------------------------------------------------

fn orm_sha256_hex(data: const u8[:], out: u8[>..]&) {
    let lut = "0123456789abcdef";
    let digest = pg_sha256(data);
    for i in 32 {
        let b = digest[i];
        out.push(lut[(b >> 4) & 0x0f]);
        out.push(lut[b & 0x0f]);
    }
}

fn init_governance_tables(db: const Db&) -> kboot_ddd::DomainError {
    let e1 = db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_audit_log (
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            org_id TEXT NOT NULL,
            project_id TEXT NOT NULL,
            actor_id TEXT NOT NULL,
            request_id TEXT NOT NULL,
            action TEXT NOT NULL,
            resource_type TEXT NOT NULL,
            resource_id TEXT NOT NULL,
            detail_json TEXT NOT NULL,
            prev_hash TEXT NOT NULL,
            entry_hash TEXT NOT NULL,
            created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_audit_tenant ON _kboot_audit_log(org_id, project_id, seq);
        CREATE TABLE IF NOT EXISTS _kboot_meter_receipts (
            dedup_key TEXT PRIMARY KEY,
            org_id TEXT NOT NULL,
            project_id TEXT NOT NULL,
            actor_id TEXT NOT NULL,
            request_id TEXT NOT NULL,
            metric TEXT NOT NULL,
            resource_id TEXT NOT NULL,
            generation INTEGER NOT NULL,
            units INTEGER NOT NULL,
            subject_version INTEGER NOT NULL,
            payload_hash TEXT NOT NULL,
            occurred_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_meter_tenant ON _kboot_meter_receipts(org_id, project_id, occurred_at_ms);
        """);
    return e1;
}

fn audit_compute_entry_hash(prev_hash: const u8[:], org_id: const u8[:], project_id: const u8[:],
                            actor_id: const u8[:], request_id: const u8[:], action: const u8[:],
                            resource_type: const u8[:], resource_id: const u8[:],
                            detail_json: const u8[:], created_at_ms: i64, out: u8[>..]&) {
    var raw: u8[>..] = [];
    raw.append(prev_hash); raw.push('|');
    raw.append(org_id); raw.push('|');
    raw.append(project_id); raw.push('|');
    raw.append(actor_id); raw.push('|');
    raw.append(request_id); raw.push('|');
    raw.append(action); raw.push('|');
    raw.append(resource_type); raw.push('|');
    raw.append(resource_id); raw.push('|');
    raw.append(detail_json); raw.push('|');
    format(raw, created_at_ms);
    orm_sha256_hex(raw[..], out);
}

// Append an immutable, tenant-scoped SHA-256 hash-chained audit record (`KAudit` compatible).
fn audit_append_chained(db: const Db&, scope: const kboot_ddd::ProjectScope&,
                        action: const u8[:], resource_type: const u8[:],
                        resource_id: const u8[:], detail_json: const u8[:],
                        hash_out: u8[>..]&) -> kboot_ddd::DomainError {
    let ve = kboot_ddd::project_scope_validate(scope);
    if kboot_ddd::is_err(ve) { return ve; }
    if action.len == 0 { return kboot_ddd::err_validation("action", "audit action is required"); }

    var prev_hash: u8[>..] = [];
    let sel, es = db_prepare(db,
        "SELECT entry_hash FROM _kboot_audit_log WHERE org_id = ? AND project_id = ? ORDER BY seq DESC LIMIT 1");
    if kboot_ddd::is_err(es) { return es; }
    let _ = sqlite_bind_text(sel, 1, scope.org_id[..]);
    let _ = sqlite_bind_text(sel, 2, scope.project_id[..]);
    if sqlite_step(sel) == SQLITE_ROW {
        stmt_text(sel, 0, prev_hash);
    } else {
        prev_hash.append("0000000000000000000000000000000000000000000000000000000000000000");
    }
    sqlite_finalize(sel);

    let now = kboot_ddd::now_ms();
    var entry_hash: u8[>..] = [];
    audit_compute_entry_hash(prev_hash[..], scope.org_id[..], scope.project_id[..],
        scope.actor_id[..], scope.request_id[..], action, resource_type, resource_id,
        detail_json, now, entry_hash);

    let ins, ei = db_prepare(db, """
        INSERT INTO _kboot_audit_log
            (org_id, project_id, actor_id, request_id, action, resource_type, resource_id, detail_json, prev_hash, entry_hash, created_at_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """);
    if kboot_ddd::is_err(ei) { return ei; }
    let _ = sqlite_bind_text(ins, 1, scope.org_id[..]);
    let _ = sqlite_bind_text(ins, 2, scope.project_id[..]);
    let _ = sqlite_bind_text(ins, 3, scope.actor_id[..]);
    let _ = sqlite_bind_text(ins, 4, scope.request_id[..]);
    let _ = sqlite_bind_text(ins, 5, action);
    let _ = sqlite_bind_text(ins, 6, resource_type);
    let _ = sqlite_bind_text(ins, 7, resource_id);
    let _ = sqlite_bind_text(ins, 8, detail_json);
    let _ = sqlite_bind_text(ins, 9, prev_hash[..]);
    let _ = sqlite_bind_text(ins, 10, entry_hash[..]);
    let _ = sqlite_bind_int(ins, 11, now);
    let irc = sqlite_step(ins);
    sqlite_finalize(ins);
    if irc != SQLITE_DONE {
        return kboot_ddd::err_infra("audit_insert_failed", "failed inserting chained audit entry");
    }
    hash_out.append(entry_hash[..]);
    return kboot_ddd::ok_err();
}

// Verify integrity of the entire SHA-256 hash chain for a given (org_id, project_id).
fn audit_verify_chain(db: const Db&, org_id: const u8[:], project_id: const u8[:]) -> bool, i64 {
    let sel, es = db_prepare(db, """
        SELECT actor_id, request_id, action, resource_type, resource_id, detail_json, prev_hash, entry_hash, created_at_ms
        FROM _kboot_audit_log WHERE org_id = ? AND project_id = ? ORDER BY seq ASC
        """);
    if kboot_ddd::is_err(es) { return false, 0; }
    defer sqlite_finalize(sel);
    let _ = sqlite_bind_text(sel, 1, org_id);
    let _ = sqlite_bind_text(sel, 2, project_id);

    var expected_prev: u8[..64] = "0000000000000000000000000000000000000000000000000000000000000000";
    var count: i64 = 0;
    while sqlite_step(sel) == SQLITE_ROW {
        var actor: u8[>..] = [];
        var req_id: u8[>..] = [];
        var action: u8[>..] = [];
        var rtype: u8[>..] = [];
        var rid: u8[>..] = [];
        var detail: u8[>..] = [];
        var prev_h: u8[>..] = [];
        var ent_h: u8[>..] = [];
        stmt_text(sel, 0, actor);
        stmt_text(sel, 1, req_id);
        stmt_text(sel, 2, action);
        stmt_text(sel, 3, rtype);
        stmt_text(sel, 4, rid);
        stmt_text(sel, 5, detail);
        stmt_text(sel, 6, prev_h);
        stmt_text(sel, 7, ent_h);
        let ts = sqlite_col_int(sel, 8);

        if prev_h[..] != expected_prev[..] { return false, count; }
        var recomputed: u8[>..] = [];
        audit_compute_entry_hash(prev_h[..], org_id, project_id, actor[..], req_id[..],
            action[..], rtype[..], rid[..], detail[..], ts, recomputed);
        if recomputed[..] != ent_h[..] { return false, count; }
        expected_prev = kboot_ddd::clip(ent_h[..], 64);
        count += 1;
    }
    return true, count;
}

const METER_RECORDED: i32 = 1;
const METER_DUPLICATE: i32 = 2;
const METER_CONFLICT: i32 = -1;

// Idempotently record a Kense OS usage meter receipt (`KMeter` / `MTR-02` compatible).
// Same dedup_key + identical payload -> METER_DUPLICATE (no double charge).
// Same dedup_key + mismatched units/resource/subject_version -> METER_CONFLICT (hard stop).
fn meter_record_idempotent(db: const Db&, r: const kboot_ddd::MeterReceipt&) -> i32, kboot_ddd::DomainError {
    let ve = kboot_ddd::meter_receipt_validate(r);
    if kboot_ddd::is_err(ve) { return 0, ve; }

    var dkey: u8[>..] = [];
    kboot_ddd::meter_receipt_dedup_key(r, dkey);

    var payload_raw: u8[>..] = [];
    payload_raw.append(r.resource_id[..]); payload_raw.push('|');
    format(payload_raw, r.units, "|", r.subject_version);
    var phash: u8[>..] = [];
    orm_sha256_hex(payload_raw[..], phash);

    let sel, es = db_prepare(db, "SELECT payload_hash FROM _kboot_meter_receipts WHERE dedup_key = ? LIMIT 1");
    if kboot_ddd::is_err(es) { return 0, es; }
    let _ = sqlite_bind_text(sel, 1, dkey[..]);
    if sqlite_step(sel) == SQLITE_ROW {
        var existing_h: u8[>..] = [];
        stmt_text(sel, 0, existing_h);
        sqlite_finalize(sel);
        if existing_h[..] == phash[..] {
            return METER_DUPLICATE, kboot_ddd::ok_err();
        }
        return METER_CONFLICT, kboot_ddd::err_concurrency("meter receipt dedup_key conflict: payload mismatch");
    }
    sqlite_finalize(sel);

    let ts = if r.occurred_at_ms > 0 { r.occurred_at_ms } else { kboot_ddd::now_ms() };
    let ins, ei = db_prepare(db, """
        INSERT INTO _kboot_meter_receipts
            (dedup_key, org_id, project_id, actor_id, request_id, metric, resource_id, generation, units, subject_version, payload_hash, occurred_at_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """);
    if kboot_ddd::is_err(ei) { return 0, ei; }
    let _ = sqlite_bind_text(ins, 1, dkey[..]);
    let _ = sqlite_bind_text(ins, 2, r.org_id[..]);
    let _ = sqlite_bind_text(ins, 3, r.project_id[..]);
    let _ = sqlite_bind_text(ins, 4, r.actor_id[..]);
    let _ = sqlite_bind_text(ins, 5, r.request_id[..]);
    let _ = sqlite_bind_text(ins, 6, r.metric[..]);
    let _ = sqlite_bind_text(ins, 7, r.resource_id[..]);
    let _ = sqlite_bind_int(ins, 8, r.generation);
    let _ = sqlite_bind_int(ins, 9, r.units);
    let _ = sqlite_bind_int(ins, 10, r.subject_version);
    let _ = sqlite_bind_text(ins, 11, phash[..]);
    let _ = sqlite_bind_int(ins, 12, ts);
    let irc = sqlite_step(ins);
    sqlite_finalize(ins);
    if irc != SQLITE_DONE {
        // Handle concurrent race on PRIMARY KEY cleanly by re-checking existing payload hash
        let sel2, es2 = db_prepare(db, "SELECT payload_hash FROM _kboot_meter_receipts WHERE dedup_key = ? LIMIT 1");
        if !kboot_ddd::is_err(es2) {
            let _ = sqlite_bind_text(sel2, 1, dkey[..]);
            if sqlite_step(sel2) == SQLITE_ROW {
                var ex2: u8[>..] = [];
                stmt_text(sel2, 0, ex2);
                sqlite_finalize(sel2);
                if ex2[..] == phash[..] { return METER_DUPLICATE, kboot_ddd::ok_err(); }
                return METER_CONFLICT, kboot_ddd::err_concurrency("meter receipt dedup_key conflict: payload mismatch");
            }
            sqlite_finalize(sel2);
        }
        return 0, kboot_ddd::err_infra("meter_insert_failed", "failed recording meter receipt");
    }
    return METER_RECORDED, kboot_ddd::ok_err();
}

// Format a dense embedding vector as PostgreSQL `pgvector` literal (`[0.125,-0.5,...]`) for KBase.
fn pg_format_vector(vals: const f64[:], out: u8[>..]&) -> bool {
    if vals.len == 0 { return false; }
    out.push('[');
    for i in vals.len {
        let v = vals[i];
        if v != v { return false; } // reject NaN
        if i > 0 { out.push(','); }
        format(out, v);
    }
    out.push(']');
    return true;
}

// ---------------------------------------------------------------------------
// Spring-Grade Nested Transaction Propagation (Savepoints), Rollback-Only,
// Auto-Rollback Test Fixture, and SHA-256 Directory Migration Runner
// (Formally verified by NestedTxSavepoint.tla & MigrationLedger.tla)
// ---------------------------------------------------------------------------

struct TxScope {
    db: Db = Db { .. },
    depth: i32 = 0,
    rollback_only: bool = false,
}

fn tx_scope_new(db: Db) -> TxScope {
    return TxScope { db: db, depth: 0, rollback_only: false };
}

fn tx_mark_rollback_only(tx: TxScope&) {
    tx.rollback_only = true;
}

// Execute `Body(tx)` inside a transaction (depth 0 -> BEGIN/COMMIT/ROLLBACK;
// depth > 0 -> SAVEPOINT/RELEASE/ROLLBACK TO SAVEPOINT). Works on SQLite3 & PostgreSQL 16.
fn db_tx_nested<Body>(tx: TxScope&) -> kboot_ddd::DomainError {
    if tx.depth == 0 {
        let eb = db_begin(tx.db);
        if kboot_ddd::is_err(eb) { return eb; }
        tx.depth = 1;
        tx.rollback_only = false;
        let res = Body(tx);
        tx.depth = 0;
        if kboot_ddd::is_err(res) {
            let _ = db_rollback(tx.db);
            return res;
        }
        if tx.rollback_only {
            let _ = db_rollback(tx.db);
            return kboot_ddd::err_concurrency("transaction marked rollback-only");
        }
        return db_commit(tx.db);
    }

    let sp_id = tx.depth;
    var sp_sql: u8[>..] = [];
    format(sp_sql, "SAVEPOINT kb_sp_", sp_id);
    let esp = db_exec(tx.db, sp_sql[..]);
    if kboot_ddd::is_err(esp) { return esp; }

    tx.depth = sp_id + 1;
    let prev_ro = tx.rollback_only;
    let res = Body(tx);
    tx.depth = sp_id;

    if kboot_ddd::is_err(res) || (!prev_ro && tx.rollback_only) {
        var rb_sql: u8[>..] = [];
        format(rb_sql, "ROLLBACK TO SAVEPOINT kb_sp_", sp_id);
        let _ = db_exec(tx.db, rb_sql[..]);
        var rel_sql: u8[>..] = [];
        format(rel_sql, "RELEASE SAVEPOINT kb_sp_", sp_id);
        let _ = db_exec(tx.db, rel_sql[..]);
        if kboot_ddd::is_err(res) { return res; }
        return kboot_ddd::err_concurrency("nested savepoint marked rollback-only");
    }

    var rel_ok: u8[>..] = [];
    format(rel_ok, "RELEASE SAVEPOINT kb_sp_", sp_id);
    return db_exec(tx.db, rel_ok[..]);
}

// Spring @Transactional-style test fixture: runs `Body(db)` in a transaction and ALWAYS rolls back.
fn db_test_rollback_scope<Body>(db: const Db&) -> kboot_ddd::DomainError {
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }
    defer { let _ = db_rollback(db); };
    return Body(db);
}

const MIG_SKIPPED:     i32 = 0;
const MIG_APPLIED:     i32 = 1;
const MIG_DRY_PENDING: i32 = 2;

// SHA-256 drift-verified migration wrapper supporting `--dry-run` preview.
fn run_migration_sha256(db: const Db&, version: const u8[:], name: const u8[:],
                        sql: const u8[:], dry_run: bool) -> i32, kboot_ddd::DomainError {
    var sha: u8[>..] = [];
    orm_sha256_hex(sql, sha);
    if dry_run {
        let e0 = init_framework_tables(db);
        if kboot_ddd::is_err(e0) { return 0, e0; }
        let e_tbl = db_exec(db, """
            CREATE TABLE IF NOT EXISTS _kboot_migration_checksums (
                version TEXT PRIMARY KEY,
                checksum TEXT NOT NULL
            );
            """);
        if kboot_ddd::is_err(e_tbl) { return 0, e_tbl; }
        if migration_applied(db, version) {
            let _, echk = run_migration_checked(db, version, name, sql, sha[..]);
            if kboot_ddd::is_err(echk) { return 0, echk; }
            return MIG_SKIPPED, kboot_ddd::ok_err();
        }
        return MIG_DRY_PENDING, kboot_ddd::ok_err();
    }
    let applied, err = run_migration_checked(db, version, name, sql, sha[..]);
    if kboot_ddd::is_err(err) { return 0, err; }
    return if applied { MIG_APPLIED } else { MIG_SKIPPED }, kboot_ddd::ok_err();
}

fn parse_migration_filename(fname: const u8[:], ver_out: u8[>..]&, name_out: u8[>..]&) -> bool {
    ver_out.clear(); name_out.clear();
    if fname.len < 8 || fname[0] != 'V' || !ends_with(fname, ".sql") { return false; }
    let sep = find(fname, "__");
    if sep <= 1 || sep + 2 >= fname.len - 4 { return false; }
    for i in 1..sep {
        if fname[i] < '0' || fname[i] > '9' { return false; }
    }
    ver_out.append(fname[1..sep]);
    name_out.append(fname[sep + 2..fname.len - 4]);
    return true;
}

fn orm_str_gt(a: const u8[:], b: const u8[:]) -> bool {
    let n = if a.len < b.len { a.len } else { b.len };
    for i in n {
        if a[i] != b[i] { return a[i] > b[i]; }
    }
    return a.len > b.len;
}

// Discover & apply sorted `V<digits>__<name>.sql` migrations from `dir_path` with SHA-256 drift checks.
fn run_migration_dir(db: const Db&, dir_path: const u8[:], dry_run: bool,
                     applied_out: i64&, skipped_out: i64&, report_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    applied_out = 0; skipped_out = 0;
    var listing: u8[>..] = [];
    if !list_dir(dir_path, listing) {
        return false, kboot_ddd::err_not_found("migrations_dir", "failed listing migrations directory");
    }
    var files: u8[..127][>..<] = [];
    var pos: i64 = 0;
    while pos < listing.len {
        let nl = find(listing[pos..], "\n");
        let end = if nl < 0 { listing.len } else { pos + nl };
        let entry = trim(listing[pos..end]);
        var tv: u8[>..] = []; var tn: u8[>..] = [];
        if parse_migration_filename(entry, tv, tn) {
            files.push(kboot_ddd::clip(entry, 127));
        }
        if nl < 0 { break; }
        pos = end + 1;
    }
    // Insertion-sort filenames lexicographically so V001 < V002 < ...
    for i in 1..files.len {
        let key = files[i];
        var j = i - 1;
        while j >= 0 && orm_str_gt(files[j][..], key[..]) {
            files[j + 1] = files[j];
            j -= 1;
        }
        files[j + 1] = key;
    }

    for i in files.len {
        let fname = files[i][..];
        var ver: u8[>..] = []; var mname: u8[>..] = [];
        let _ = parse_migration_filename(fname, ver, mname);
        var full: u8[>..] = [];
        format(full, dir_path, "/", fname);
        var sql: u8[>..] = [];
        if !read_file(full[..], sql) {
            return false, kboot_ddd::err_infra("migration_read_failed", "failed reading migration SQL file");
        }
        let st, err = run_migration_sha256(db, ver[..], mname[..], sql[..], dry_run);
        if kboot_ddd::is_err(err) { return false, err; }
        if st == MIG_APPLIED {
            applied_out += 1;
            format(report_out, "[applied] V", ver[..], "__", mname[..], "\n");
        } else if st == MIG_DRY_PENDING {
            applied_out += 1;
            format(report_out, "[pending] V", ver[..], "__", mname[..], "\n");
        } else {
            skipped_out += 1;
            format(report_out, "[ok]      V", ver[..], "__", mname[..], "\n");
        }
    }
    return true, kboot_ddd::ok_err();
}

// ---------------------------------------------------------------------------
// P1: Distributed Migration Lease Lock, Cross-Service Expand/Verify/Contract
// Upgrade & Safe Rollback, Receipt Journal & Snapshot Seal, Audit Retention Seal,
// and P3 Two-Phase Quota Reservation Ledger (SQLite3 + PostgreSQL 16 Compatible)
// (Formally verified by UpgradeRollback.tla & QuotaReservation.tla)
// ---------------------------------------------------------------------------

fn init_upgrade_tables(db: const Db&) -> kboot_ddd::DomainError {
    let e1 = db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_migration_lock (
            lock_id BIGINT PRIMARY KEY,
            holder_id TEXT NOT NULL DEFAULT '',
            lease_epoch BIGINT NOT NULL DEFAULT 0,
            expires_at_ms BIGINT NOT NULL DEFAULT 0
        );
        """);
    if kboot_ddd::is_err(e1) { return e1; }
    let e2 = db_exec(db, """
        INSERT INTO _kboot_migration_lock (lock_id, holder_id, lease_epoch, expires_at_ms)
        VALUES (1, '', 0, 0) ON CONFLICT(lock_id) DO NOTHING;
        """);
    if kboot_ddd::is_err(e2) { return e2; }
    return db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_schema_upgrades (
            app_name TEXT PRIMARY KEY,
            active_version BIGINT NOT NULL,
            target_version BIGINT NOT NULL,
            min_reader_version BIGINT NOT NULL,
            phase TEXT NOT NULL DEFAULT 'idle',
            epoch BIGINT NOT NULL DEFAULT 1,
            updated_at_ms BIGINT NOT NULL DEFAULT 0
        );
        """);
}

// Acquire the single-writer distributed migration lease lock. Returns monotonic `lease_epoch_out > 0` on win.
fn migration_lock_acquire(db: const Db&, holder_id: const u8[:], now_ms: i64, ttl_ms: i64,
                          lease_epoch_out: i64&) -> bool, kboot_ddd::DomainError {
    lease_epoch_out = 0;
    if holder_id.len == 0 || ttl_ms <= 0 {
        return false, kboot_ddd::err_validation("migration_lock", "holder_id and positive ttl_ms required");
    }
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    let up, eu = db_prepare(db, """
        UPDATE _kboot_migration_lock
        SET holder_id = ?, lease_epoch = lease_epoch + 1, expires_at_ms = ?
        WHERE lock_id = 1 AND (holder_id = '' OR expires_at_ms <= ? OR holder_id = ?)
        """);
    if kboot_ddd::is_err(eu) { let _ = db_rollback(db); return false, eu; }
    let _ = sqlite_bind_text(up, 1, holder_id);
    let _ = sqlite_bind_int(up, 2, now_ms + ttl_ms);
    let _ = sqlite_bind_int(up, 3, now_ms);
    let _ = sqlite_bind_text(up, 4, holder_id);
    let urc = sqlite_step(up);
    sqlite_finalize(up);
    if urc != SQLITE_DONE || sqlite_changes(db.handle) <= 0 {
        let _ = db_rollback(db);
        return false, kboot_ddd::ok_err();
    }
    let sel, es = db_prepare(db, "SELECT lease_epoch FROM _kboot_migration_lock WHERE lock_id = 1 LIMIT 1");
    if kboot_ddd::is_err(es) { let _ = db_rollback(db); return false, es; }
    if sqlite_step(sel) == SQLITE_ROW {
        lease_epoch_out = sqlite_col_int(sel, 0);
    }
    sqlite_finalize(sel);
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { lease_epoch_out = 0; return false, ec; }
    return lease_epoch_out > 0, kboot_ddd::ok_err();
}

fn migration_lock_renew(db: const Db&, holder_id: const u8[:], lease_epoch: i64,
                        now_ms: i64, ttl_ms: i64) -> bool, kboot_ddd::DomainError {
    if holder_id.len == 0 || lease_epoch <= 0 || ttl_ms <= 0 { return false, kboot_ddd::ok_err(); }
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    let up, eu = db_prepare(db, """
        UPDATE _kboot_migration_lock
        SET expires_at_ms = ?
        WHERE lock_id = 1 AND holder_id = ? AND lease_epoch = ? AND expires_at_ms > ?
        """);
    if kboot_ddd::is_err(eu) { let _ = db_rollback(db); return false, eu; }
    let _ = sqlite_bind_int(up, 1, now_ms + ttl_ms);
    let _ = sqlite_bind_text(up, 2, holder_id);
    let _ = sqlite_bind_int(up, 3, lease_epoch);
    let _ = sqlite_bind_int(up, 4, now_ms);
    let urc = sqlite_step(up);
    sqlite_finalize(up);
    let won = urc == SQLITE_DONE && sqlite_changes(db.handle) > 0;
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return false, ec; }
    return won, kboot_ddd::ok_err();
}

fn migration_lock_release(db: const Db&, holder_id: const u8[:], lease_epoch: i64) -> bool, kboot_ddd::DomainError {
    if holder_id.len == 0 || lease_epoch <= 0 { return false, kboot_ddd::ok_err(); }
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    let up, eu = db_prepare(db, """
        UPDATE _kboot_migration_lock
        SET holder_id = '', expires_at_ms = 0
        WHERE lock_id = 1 AND holder_id = ? AND lease_epoch = ?
        """);
    if kboot_ddd::is_err(eu) { let _ = db_rollback(db); return false, eu; }
    let _ = sqlite_bind_text(up, 1, holder_id);
    let _ = sqlite_bind_int(up, 2, lease_epoch);
    let urc = sqlite_step(up);
    sqlite_finalize(up);
    let ok = urc == SQLITE_DONE && sqlite_changes(db.handle) > 0;
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return false, ec; }
    return ok, kboot_ddd::ok_err();
}

// Begin an Expand/Verify/Contract rolling upgrade keeping `min_reader_version <= active_version` compatible.
fn upgrade_begin_expand(db: const Db&, app_name: const u8[:], active_ver: i64,
                        target_ver: i64, now_ms: i64) -> kboot_ddd::DomainError {
    if app_name.len == 0 || active_ver < 1 || target_ver <= active_ver {
        return kboot_ddd::err_validation("upgrade", "valid app_name and target_ver > active_ver required");
    }
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return eb; }
    let sel, es = db_prepare(db, "SELECT active_version, phase FROM _kboot_schema_upgrades WHERE app_name = ? LIMIT 1");
    if kboot_ddd::is_err(es) { let _ = db_rollback(db); return es; }
    let _ = sqlite_bind_text(sel, 1, app_name);
    if sqlite_step(sel) == SQLITE_ROW {
        let cur_act = sqlite_col_int(sel, 0);
        var ph: u8[>..] = []; stmt_text(sel, 1, ph);
        sqlite_finalize(sel);
        if (ph[..] != "idle" && ph[..] != "rolled_back") || cur_act != active_ver {
            let _ = db_rollback(db);
            return kboot_ddd::err_concurrency("upgrade already in progress or active_version mismatch");
        }
        let up, eu = db_prepare(db, """
            UPDATE _kboot_schema_upgrades
            SET target_version = ?, min_reader_version = ?, phase = 'expanding', epoch = epoch + 1, updated_at_ms = ?
            WHERE app_name = ?
            """);
        if kboot_ddd::is_err(eu) { let _ = db_rollback(db); return eu; }
        let _ = sqlite_bind_int(up, 1, target_ver);
        let _ = sqlite_bind_int(up, 2, active_ver);
        let _ = sqlite_bind_int(up, 3, now_ms);
        let _ = sqlite_bind_text(up, 4, app_name);
        let _ = sqlite_step(up);
        sqlite_finalize(up);
        return db_commit(db);
    }
    sqlite_finalize(sel);
    let ins, ei = db_prepare(db, """
        INSERT INTO _kboot_schema_upgrades (app_name, active_version, target_version, min_reader_version, phase, epoch, updated_at_ms)
        VALUES (?, ?, ?, ?, 'expanding', 1, ?)
        """);
    if kboot_ddd::is_err(ei) { let _ = db_rollback(db); return ei; }
    let _ = sqlite_bind_text(ins, 1, app_name);
    let _ = sqlite_bind_int(ins, 2, active_ver);
    let _ = sqlite_bind_int(ins, 3, target_ver);
    let _ = sqlite_bind_int(ins, 4, active_ver);
    let _ = sqlite_bind_int(ins, 5, now_ms);
    let _ = sqlite_step(ins);
    sqlite_finalize(ins);
    return db_commit(db);
}

fn upgrade_verify_ready(db: const Db&, app_name: const u8[:], now_ms: i64) -> bool, kboot_ddd::DomainError {
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    let up, eu = db_prepare(db, """
        UPDATE _kboot_schema_upgrades SET phase = 'verified', updated_at_ms = ?
        WHERE app_name = ? AND phase = 'expanding'
        """);
    if kboot_ddd::is_err(eu) { let _ = db_rollback(db); return false, eu; }
    let _ = sqlite_bind_int(up, 1, now_ms);
    let _ = sqlite_bind_text(up, 2, app_name);
    let urc = sqlite_step(up);
    sqlite_finalize(up);
    let ok = urc == SQLITE_DONE && sqlite_changes(db.handle) > 0;
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return false, ec; }
    return ok, kboot_ddd::ok_err();
}

// Contract phase: allowed ONLY from `verified`; promotes active_version & min_reader_version to target_version.
fn upgrade_contract(db: const Db&, app_name: const u8[:], now_ms: i64) -> bool, kboot_ddd::DomainError {
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    let up, eu = db_prepare(db, """
        UPDATE _kboot_schema_upgrades
        SET active_version = target_version, min_reader_version = target_version, phase = 'idle', epoch = epoch + 1, updated_at_ms = ?
        WHERE app_name = ? AND phase = 'verified'
        """);
    if kboot_ddd::is_err(eu) { let _ = db_rollback(db); return false, eu; }
    let _ = sqlite_bind_int(up, 1, now_ms);
    let _ = sqlite_bind_text(up, 2, app_name);
    let urc = sqlite_step(up);
    sqlite_finalize(up);
    let ok = urc == SQLITE_DONE && sqlite_changes(db.handle) > 0;
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return false, ec; }
    return ok, kboot_ddd::ok_err();
}

// Safe rollback: reverts `expanding` or `verified` upgrade back to `active_version` without data loss.
fn upgrade_rollback_safe(db: const Db&, app_name: const u8[:], now_ms: i64) -> bool, kboot_ddd::DomainError {
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
    let up, eu = db_prepare(db, """
        UPDATE _kboot_schema_upgrades
        SET target_version = active_version, min_reader_version = active_version, phase = 'rolled_back', epoch = epoch + 1, updated_at_ms = ?
        WHERE app_name = ? AND phase IN ('expanding', 'verified')
        """);
    if kboot_ddd::is_err(eu) { let _ = db_rollback(db); return false, eu; }
    let _ = sqlite_bind_int(up, 1, now_ms);
    let _ = sqlite_bind_text(up, 2, app_name);
    let urc = sqlite_step(up);
    sqlite_finalize(up);
    let ok = urc == SQLITE_DONE && sqlite_changes(db.handle) > 0;
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return false, ec; }
    return ok, kboot_ddd::ok_err();
}

fn upgrade_check_reader_compat(db: const Db&, app_name: const u8[:], reader_version: i64) -> bool {
    let sel, es = db_prepare(db, "SELECT min_reader_version, target_version FROM _kboot_schema_upgrades WHERE app_name = ? LIMIT 1");
    if kboot_ddd::is_err(es) { return false; }
    defer sqlite_finalize(sel);
    let _ = sqlite_bind_text(sel, 1, app_name);
    if sqlite_step(sel) != SQLITE_ROW { return true; }
    let min_v = sqlite_col_int(sel, 0);
    let max_v = sqlite_col_int(sel, 1);
    return reader_version >= min_v && reader_version <= max_v;
}

// Receipt Journal & Snapshot Seal (REC-06c4 / MTR-03c-06/07 tamper-evident recovery manifest)
fn init_journal_tables(db: const Db&) -> kboot_ddd::DomainError {
    let e1 = db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_receipt_journal (
            stream TEXT NOT NULL,
            seq BIGINT NOT NULL,
            receipt_id TEXT NOT NULL,
            payload_hash TEXT NOT NULL,
            chain_hash TEXT NOT NULL,
            recorded_at_ms BIGINT NOT NULL,
            PRIMARY KEY (stream, seq),
            UNIQUE (stream, receipt_id)
        );
        """);
    if kboot_ddd::is_err(e1) { return e1; }
    return db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_journal_seals (
            checkpoint_id TEXT PRIMARY KEY,
            stream TEXT NOT NULL,
            receipt_count BIGINT NOT NULL,
            root_hash TEXT NOT NULL,
            sealed_at_ms BIGINT NOT NULL
        );
        """);
}

fn journal_append_receipt(db: const Db&, stream: const u8[:], receipt_id: const u8[:],
                          payload: const u8[:], chain_hash_out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    chain_hash_out.clear();
    if stream.len == 0 || receipt_id.len == 0 {
        return 0, kboot_ddd::err_validation("journal", "stream and receipt_id required");
    }
    var phash: u8[>..] = [];
    orm_sha256_hex(payload, phash);

    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }
    // Idempotent check on existing receipt_id
    let dup, ed = db_prepare(db, "SELECT seq, payload_hash, chain_hash FROM _kboot_receipt_journal WHERE stream = ? AND receipt_id = ? LIMIT 1");
    if kboot_ddd::is_err(ed) { let _ = db_rollback(db); return 0, ed; }
    let _ = sqlite_bind_text(dup, 1, stream);
    let _ = sqlite_bind_text(dup, 2, receipt_id);
    if sqlite_step(dup) == SQLITE_ROW {
        let ex_seq = sqlite_col_int(dup, 0);
        var ex_ph: u8[>..] = []; stmt_text(dup, 1, ex_ph);
        var ex_ch: u8[>..] = []; stmt_text(dup, 2, ex_ch);
        sqlite_finalize(dup);
        let _ = db_rollback(db);
        if ex_ph[..] != phash[..] {
            return 0, kboot_ddd::err_concurrency("receipt_id payload_hash conflict");
        }
        chain_hash_out.append(ex_ch[..]);
        return ex_seq, kboot_ddd::ok_err();
    }
    sqlite_finalize(dup);

    var prev_seq: i64 = 0;
    var prev_hash: u8[>..] = [];
    let psel, eps = db_prepare(db, "SELECT seq, chain_hash FROM _kboot_receipt_journal WHERE stream = ? ORDER BY seq DESC LIMIT 1");
    if kboot_ddd::is_err(eps) { let _ = db_rollback(db); return 0, eps; }
    let _ = sqlite_bind_text(psel, 1, stream);
    if sqlite_step(psel) == SQLITE_ROW {
        prev_seq = sqlite_col_int(psel, 0);
        stmt_text(psel, 1, prev_hash);
    } else {
        prev_hash.append("0000000000000000000000000000000000000000000000000000000000000000");
    }
    sqlite_finalize(psel);

    let next_seq = prev_seq + 1;
    var preimg: u8[>..] = [];
    format(preimg, prev_hash[..], "|", stream, "|", next_seq, "|", receipt_id, "|", phash[..]);
    orm_sha256_hex(preimg[..], chain_hash_out);

    let ins, ei = db_prepare(db, """
        INSERT INTO _kboot_receipt_journal (stream, seq, receipt_id, payload_hash, chain_hash, recorded_at_ms)
        VALUES (?, ?, ?, ?, ?, ?)
        """);
    if kboot_ddd::is_err(ei) { let _ = db_rollback(db); return 0, ei; }
    let _ = sqlite_bind_text(ins, 1, stream);
    let _ = sqlite_bind_int(ins, 2, next_seq);
    let _ = sqlite_bind_text(ins, 3, receipt_id);
    let _ = sqlite_bind_text(ins, 4, phash[..]);
    let _ = sqlite_bind_text(ins, 5, chain_hash_out[..]);
    let _ = sqlite_bind_int(ins, 6, kboot_ddd::now_ms());
    let irc = sqlite_step(ins);
    sqlite_finalize(ins);
    if irc != SQLITE_DONE { let _ = db_rollback(db); return 0, kboot_ddd::err_infra("journal_insert", "failed inserting journal receipt"); }
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    return next_seq, kboot_ddd::ok_err();
}

fn journal_verify_manifest(db: const Db&, stream: const u8[:], expected_count: i64,
                           expected_root_hash: const u8[:], actual_count_out: i64&,
                           actual_root_out: u8[>..]&) -> bool {
    actual_count_out = 0; actual_root_out.clear();
    let sel, es = db_prepare(db, "SELECT seq, receipt_id, payload_hash, chain_hash FROM _kboot_receipt_journal WHERE stream = ? ORDER BY seq ASC");
    if kboot_ddd::is_err(es) { return false; }
    defer sqlite_finalize(sel);
    let _ = sqlite_bind_text(sel, 1, stream);
    var prev: u8[>..] = [];
    prev.append("0000000000000000000000000000000000000000000000000000000000000000");
    var count: i64 = 0;
    while sqlite_step(sel) == SQLITE_ROW {
        count += 1;
        let seq = sqlite_col_int(sel, 0);
        if seq != count { return false; } // gap or out-of-order detected!
        var rid: u8[>..] = []; stmt_text(sel, 1, rid);
        var ph: u8[>..] = []; stmt_text(sel, 2, ph);
        var ch: u8[>..] = []; stmt_text(sel, 3, ch);
        var preimg: u8[>..] = [];
        format(preimg, prev[..], "|", stream, "|", seq, "|", rid[..], "|", ph[..]);
        var calc: u8[>..] = [];
        orm_sha256_hex(preimg[..], calc);
        if calc[..] != ch[..] { return false; } // tamper detected!
        prev.clear(); prev.append(ch[..]);
    }
    actual_count_out = count;
    actual_root_out.append(prev[..]);
    if expected_count >= 0 && count != expected_count { return false; }
    if expected_root_hash.len > 0 && prev[..] != expected_root_hash { return false; }
    return true;
}

fn journal_seal_checkpoint(db: const Db&, stream: const u8[:], checkpoint_id: const u8[:],
                           count_out: i64&, root_hash_out: u8[>..]&) -> kboot_ddd::DomainError {
    if stream.len == 0 || checkpoint_id.len == 0 {
        return kboot_ddd::err_validation("journal_seal", "stream and checkpoint_id required");
    }
    if !journal_verify_manifest(db, stream, -1, "", count_out, root_hash_out) {
        return kboot_ddd::err_invariant("journal_corrupt", "refusing to seal corrupted receipt journal");
    }
    let ins, ei = db_prepare(db, """
        INSERT INTO _kboot_journal_seals (checkpoint_id, stream, receipt_count, root_hash, sealed_at_ms)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(checkpoint_id) DO UPDATE SET receipt_count = excluded.receipt_count, root_hash = excluded.root_hash, sealed_at_ms = excluded.sealed_at_ms
        """);
    if kboot_ddd::is_err(ei) { return ei; }
    defer sqlite_finalize(ins);
    let _ = sqlite_bind_text(ins, 1, checkpoint_id);
    let _ = sqlite_bind_text(ins, 2, stream);
    let _ = sqlite_bind_int(ins, 3, count_out);
    let _ = sqlite_bind_text(ins, 4, root_hash_out[..]);
    let _ = sqlite_bind_int(ins, 5, kboot_ddd::now_ms());
    if sqlite_step(ins) != SQLITE_DONE { return kboot_ddd::err_infra("seal_write", "failed writing journal seal"); }
    return kboot_ddd::ok_err();
}

// Cross-service tamper-evident Audit Retention Export (refuses to export if raw credential markers leaked).
fn audit_export_sealed_json(db: const Db&, org_id: const u8[:], project_id: const u8[:],
                            from_ms: i64, to_ms: i64, out: u8[>..]&, manifest_sha_out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    out.clear(); manifest_sha_out.clear();
    let chain_ok, _ = audit_verify_chain(db, org_id, project_id);
    if !chain_ok {
        return 0, kboot_ddd::err_invariant("audit_chain_corrupt", "refusing to export tampered audit chain");
    }
    let sel, es = db_prepare(db, """
        SELECT seq, actor_id, request_id, action, resource_type, resource_id, detail_json, entry_hash, created_at_ms
        FROM _kboot_audit_log
        WHERE org_id = ? AND project_id = ? AND created_at_ms >= ? AND created_at_ms <= ?
        ORDER BY seq ASC
        """);
    if kboot_ddd::is_err(es) { return 0, es; }
    defer sqlite_finalize(sel);
    let _ = sqlite_bind_text(sel, 1, org_id);
    let _ = sqlite_bind_text(sel, 2, project_id);
    let _ = sqlite_bind_int(sel, 3, from_ms);
    let _ = sqlite_bind_int(sel, 4, to_ms);
    var entries_json: u8[>..] = [];
    entries_json.push('[');
    var cnt: i64 = 0;
    while sqlite_step(sel) == SQLITE_ROW {
        var det: u8[>..] = []; stmt_text(sel, 6, det);
        // Zero-secret audit policy (OPS-01 / KAudit)
        if find(det[..], "BEGIN PRIVATE KEY") >= 0 || find(det[..], "Bearer ") >= 0 {
            return 0, kboot_ddd::err_invariant("audit_secret_leak", "audit entry contains unredacted credential");
        }
        if cnt > 0 { entries_json.push(','); }
        var act_id: u8[>..] = []; stmt_text(sel, 1, act_id);
        var req_id: u8[>..] = []; stmt_text(sel, 2, req_id);
        var act: u8[>..] = []; stmt_text(sel, 3, act);
        var rk: u8[>..] = []; stmt_text(sel, 4, rk);
        var rid: u8[>..] = []; stmt_text(sel, 5, rid);
        var eh: u8[>..] = []; stmt_text(sel, 7, eh);
        entries_json.append("{\"seq\":"); format(entries_json, sqlite_col_int(sel, 0));
        entries_json.append(",\"actor_id\":"); json::format_string(entries_json, act_id[..]);
        entries_json.append(",\"request_id\":"); json::format_string(entries_json, req_id[..]);
        entries_json.append(",\"action\":"); json::format_string(entries_json, act[..]);
        entries_json.append(",\"resource_kind\":"); json::format_string(entries_json, rk[..]);
        entries_json.append(",\"resource_id\":"); json::format_string(entries_json, rid[..]);
        entries_json.append(",\"entry_hash\":"); json::format_string(entries_json, eh[..]);
        entries_json.append(",\"created_at_ms\":"); format(entries_json, sqlite_col_int(sel, 8));
        entries_json.push('}');
        cnt += 1;
    }
    entries_json.push(']');
    orm_sha256_hex(entries_json[..], manifest_sha_out);
    out.append("{\"org_id\":"); json::format_string(out, org_id);
    out.append(",\"project_id\":"); json::format_string(out, project_id);
    out.append(",\"count\":"); format(out, cnt);
    out.append(",\"manifest_sha256\":"); json::format_string(out, manifest_sha_out[..]);
    out.append(",\"entries\":"); out.append(entries_json[..]);
    out.push('}');
    return cnt, kboot_ddd::ok_err();
}

// ---------------------------------------------------------------------------
// P3: Two-Phase Quota Reservation Ledger (`reserve -> settle / release / reclaim`)
// Aligns with Kense OS INF-02 (zero oversell under multi-process contention).
// Formally verified by `specs/tla/QuotaReservation.tla`.
// ---------------------------------------------------------------------------

const QUOTA_OK:           i32 = 1;
const QUOTA_REPLAYED:     i32 = 2;
const QUOTA_INSUFFICIENT: i32 = 3;
const QUOTA_NOT_FOUND:    i32 = 4;

fn init_quota_tables(db: const Db&) -> kboot_ddd::DomainError {
    let e1 = db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_quota_accounts (
            account_key TEXT PRIMARY KEY,
            period_id TEXT NOT NULL DEFAULT 'default',
            total_limit BIGINT NOT NULL,
            used_units BIGINT NOT NULL DEFAULT 0,
            reserved_units BIGINT NOT NULL DEFAULT 0,
            updated_at_ms BIGINT NOT NULL DEFAULT 0
        );
        """);
    if kboot_ddd::is_err(e1) { return e1; }
    return db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_quota_reservations (
            res_id TEXT PRIMARY KEY,
            account_key TEXT NOT NULL,
            reserved_units BIGINT NOT NULL,
            settled_units BIGINT NOT NULL DEFAULT 0,
            state TEXT NOT NULL DEFAULT 'reserved',
            expires_at_ms BIGINT NOT NULL DEFAULT 0,
            updated_at_ms BIGINT NOT NULL DEFAULT 0
        );
        """);
}

fn quota_set_limit(db: const Db&, account_key: const u8[:], period_id: const u8[:],
                   total_limit: i64, now_ms: i64) -> kboot_ddd::DomainError {
    if account_key.len == 0 || total_limit < 0 {
        return kboot_ddd::err_validation("quota", "account_key and non-negative total_limit required");
    }
    let st, es = db_prepare(db, """
        INSERT INTO _kboot_quota_accounts (account_key, period_id, total_limit, used_units, reserved_units, updated_at_ms)
        VALUES (?, ?, ?, 0, 0, ?)
        ON CONFLICT(account_key) DO UPDATE SET period_id = excluded.period_id, total_limit = excluded.total_limit, updated_at_ms = excluded.updated_at_ms
        """);
    if kboot_ddd::is_err(es) { return es; }
    defer sqlite_finalize(st);
    let _ = sqlite_bind_text(st, 1, account_key);
    let _ = sqlite_bind_text(st, 2, if period_id.len > 0 { period_id } else { "default" });
    let _ = sqlite_bind_int(st, 3, total_limit);
    let _ = sqlite_bind_int(st, 4, now_ms);
    if sqlite_step(st) != SQLITE_DONE { return kboot_ddd::err_infra("quota_init", "failed setting quota limit"); }
    return kboot_ddd::ok_err();
}

// Atomically reserve `units` for `res_id`. Idempotent on duplicate `res_id`; fails closed if insufficient.
fn quota_reserve(db: const Db&, account_key: const u8[:], res_id: const u8[:],
                 units: i64, now_ms: i64, ttl_ms: i64) -> i32, kboot_ddd::DomainError {
    if account_key.len == 0 || res_id.len == 0 || units <= 0 || ttl_ms <= 0 {
        return 0, kboot_ddd::err_validation("quota_reserve", "valid account_key, res_id, positive units & ttl required");
    }
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }
    let dup, ed = db_prepare(db, "SELECT reserved_units, state FROM _kboot_quota_reservations WHERE res_id = ? LIMIT 1");
    if kboot_ddd::is_err(ed) { let _ = db_rollback(db); return 0, ed; }
    let _ = sqlite_bind_text(dup, 1, res_id);
    if sqlite_step(dup) == SQLITE_ROW {
        let ex_u = sqlite_col_int(dup, 0);
        sqlite_finalize(dup);
        let _ = db_rollback(db);
        if ex_u == units { return QUOTA_REPLAYED, kboot_ddd::ok_err(); }
        return 0, kboot_ddd::err_concurrency("quota res_id reused with different units");
    }
    sqlite_finalize(dup);

    let up, eu = db_prepare(db, """
        UPDATE _kboot_quota_accounts
        SET reserved_units = reserved_units + ?, updated_at_ms = ?
        WHERE account_key = ? AND (used_units + reserved_units + ?) <= total_limit
        """);
    if kboot_ddd::is_err(eu) { let _ = db_rollback(db); return 0, eu; }
    let _ = sqlite_bind_int(up, 1, units);
    let _ = sqlite_bind_int(up, 2, now_ms);
    let _ = sqlite_bind_text(up, 3, account_key);
    let _ = sqlite_bind_int(up, 4, units);
    let urc = sqlite_step(up);
    sqlite_finalize(up);
    if urc != SQLITE_DONE || sqlite_changes(db.handle) <= 0 {
        let _ = db_rollback(db);
        return QUOTA_INSUFFICIENT, kboot_ddd::err_concurrency("insufficient quota for reservation");
    }

    let ins, ei = db_prepare(db, """
        INSERT INTO _kboot_quota_reservations (res_id, account_key, reserved_units, settled_units, state, expires_at_ms, updated_at_ms)
        VALUES (?, ?, ?, 0, 'reserved', ?, ?)
        """);
    if kboot_ddd::is_err(ei) { let _ = db_rollback(db); return 0, ei; }
    let _ = sqlite_bind_text(ins, 1, res_id);
    let _ = sqlite_bind_text(ins, 2, account_key);
    let _ = sqlite_bind_int(ins, 3, units);
    let _ = sqlite_bind_int(ins, 4, now_ms + ttl_ms);
    let _ = sqlite_bind_int(ins, 5, now_ms);
    let irc = sqlite_step(ins);
    sqlite_finalize(ins);
    if irc != SQLITE_DONE { let _ = db_rollback(db); return 0, kboot_ddd::err_infra("quota_res_ins", "failed recording reservation"); }
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    return QUOTA_OK, kboot_ddd::ok_err();
}

// Atomically settle a reservation with `actual_units` (0 <= actual_units <= reserved_units), refunding unused hold.
fn quota_settle(db: const Db&, res_id: const u8[:], actual_units: i64, now_ms: i64) -> i32, kboot_ddd::DomainError {
    if res_id.len == 0 || actual_units < 0 {
        return 0, kboot_ddd::err_validation("quota_settle", "res_id and non-negative actual_units required");
    }
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }
    let sel, es = db_prepare(db, "SELECT account_key, reserved_units, settled_units, state FROM _kboot_quota_reservations WHERE res_id = ? LIMIT 1");
    if kboot_ddd::is_err(es) { let _ = db_rollback(db); return 0, es; }
    let _ = sqlite_bind_text(sel, 1, res_id);
    if sqlite_step(sel) != SQLITE_ROW {
        sqlite_finalize(sel);
        let _ = db_rollback(db);
        return QUOTA_NOT_FOUND, kboot_ddd::err_not_found("reservation", "quota reservation not found");
    }
    var akey: u8[>..] = []; stmt_text(sel, 0, akey);
    let res_u = sqlite_col_int(sel, 1);
    let set_u = sqlite_col_int(sel, 2);
    var st: u8[>..] = []; stmt_text(sel, 3, st);
    sqlite_finalize(sel);

    if st[..] == "settled" {
        let _ = db_rollback(db);
        if set_u == actual_units { return QUOTA_REPLAYED, kboot_ddd::ok_err(); }
        return 0, kboot_ddd::err_concurrency("reservation already settled with different amount");
    }
    if st[..] != "reserved" {
        let _ = db_rollback(db);
        return 0, kboot_ddd::err_concurrency("cannot settle released reservation");
    }
    if actual_units > res_u {
        let _ = db_rollback(db);
        return QUOTA_INSUFFICIENT, kboot_ddd::err_validation("actual_units", "actual_units exceeds reserved_units");
    }

    let ur, eur = db_prepare(db, """
        UPDATE _kboot_quota_reservations SET settled_units = ?, state = 'settled', updated_at_ms = ?
        WHERE res_id = ? AND state = 'reserved'
        """);
    if kboot_ddd::is_err(eur) { let _ = db_rollback(db); return 0, eur; }
    let _ = sqlite_bind_int(ur, 1, actual_units);
    let _ = sqlite_bind_int(ur, 2, now_ms);
    let _ = sqlite_bind_text(ur, 3, res_id);
    let urc = sqlite_step(ur);
    sqlite_finalize(ur);
    if urc != SQLITE_DONE || sqlite_changes(db.handle) <= 0 {
        let _ = db_rollback(db);
        return 0, kboot_ddd::err_concurrency("concurrent reservation state transition");
    }

    let ua, eua = db_prepare(db, """
        UPDATE _kboot_quota_accounts
        SET reserved_units = reserved_units - ?, used_units = used_units + ?, updated_at_ms = ?
        WHERE account_key = ?
        """);
    if kboot_ddd::is_err(eua) { let _ = db_rollback(db); return 0, eua; }
    let _ = sqlite_bind_int(ua, 1, res_u);
    let _ = sqlite_bind_int(ua, 2, actual_units);
    let _ = sqlite_bind_int(ua, 3, now_ms);
    let _ = sqlite_bind_text(ua, 4, akey[..]);
    let _ = sqlite_step(ua);
    sqlite_finalize(ua);
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    return QUOTA_OK, kboot_ddd::ok_err();
}

// Atomically release an unsettled reservation back to available pool (idempotent on replay; rejects settled).
fn quota_release(db: const Db&, res_id: const u8[:], now_ms: i64) -> i32, kboot_ddd::DomainError {
    if res_id.len == 0 { return 0, kboot_ddd::err_validation("res_id", "res_id required"); }
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return 0, eb; }
    let sel, es = db_prepare(db, "SELECT account_key, reserved_units, state FROM _kboot_quota_reservations WHERE res_id = ? LIMIT 1");
    if kboot_ddd::is_err(es) { let _ = db_rollback(db); return 0, es; }
    let _ = sqlite_bind_text(sel, 1, res_id);
    if sqlite_step(sel) != SQLITE_ROW {
        sqlite_finalize(sel);
        let _ = db_rollback(db);
        return QUOTA_NOT_FOUND, kboot_ddd::err_not_found("reservation", "quota reservation not found");
    }
    var akey: u8[>..] = []; stmt_text(sel, 0, akey);
    let res_u = sqlite_col_int(sel, 1);
    var st: u8[>..] = []; stmt_text(sel, 2, st);
    sqlite_finalize(sel);
    if st[..] == "released" { let _ = db_rollback(db); return QUOTA_REPLAYED, kboot_ddd::ok_err(); }
    if st[..] != "reserved" { let _ = db_rollback(db); return 0, kboot_ddd::err_concurrency("cannot release settled reservation"); }

    let ur, eur = db_prepare(db, "UPDATE _kboot_quota_reservations SET state = 'released', updated_at_ms = ? WHERE res_id = ? AND state = 'reserved'");
    if kboot_ddd::is_err(eur) { let _ = db_rollback(db); return 0, eur; }
    let _ = sqlite_bind_int(ur, 1, now_ms);
    let _ = sqlite_bind_text(ur, 2, res_id);
    let urc = sqlite_step(ur);
    sqlite_finalize(ur);
    if urc != SQLITE_DONE || sqlite_changes(db.handle) <= 0 {
        let _ = db_rollback(db);
        return 0, kboot_ddd::err_concurrency("concurrent release race");
    }
    let ua, eua = db_prepare(db, "UPDATE _kboot_quota_accounts SET reserved_units = reserved_units - ?, updated_at_ms = ? WHERE account_key = ?");
    if kboot_ddd::is_err(eua) { let _ = db_rollback(db); return 0, eua; }
    let _ = sqlite_bind_int(ua, 1, res_u);
    let _ = sqlite_bind_int(ua, 2, now_ms);
    let _ = sqlite_bind_text(ua, 3, akey[..]);
    let _ = sqlite_step(ua);
    sqlite_finalize(ua);
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) { return 0, ec; }
    return QUOTA_OK, kboot_ddd::ok_err();
}

// Reclaim all expired `reserved` holds whose TTL elapsed (worker crash recovery). Returns count reclaimed.
fn quota_reclaim_expired(db: const Db&, now_ms: i64) -> i64 {
    var ids: u8[..127][>..<] = [];
    let sel, es = db_prepare(db, "SELECT res_id FROM _kboot_quota_reservations WHERE state = 'reserved' AND expires_at_ms <= ?");
    if kboot_ddd::is_err(es) { return 0; }
    let _ = sqlite_bind_int(sel, 1, now_ms);
    while sqlite_step(sel) == SQLITE_ROW && ids.len < 256 {
        var r: u8[>..] = []; stmt_text(sel, 0, r);
        ids.push(kboot_ddd::clip(r[..], 127));
    }
    sqlite_finalize(sel);
    var reclaimed: i64 = 0;
    for i in ids.len {
        let st, err = quota_release(db, ids[i][..], now_ms);
        if !kboot_ddd::is_err(err) && st == QUOTA_OK { reclaimed += 1; }
    }
    return reclaimed;
}

fn quota_balance(db: const Db&, account_key: const u8[:], limit_out: i64&,
                 used_out: i64&, reserved_out: i64&, avail_out: i64&) -> bool {
    let sel, es = db_prepare(db, "SELECT total_limit, used_units, reserved_units FROM _kboot_quota_accounts WHERE account_key = ? LIMIT 1");
    if kboot_ddd::is_err(es) { return false; }
    defer sqlite_finalize(sel);
    let _ = sqlite_bind_text(sel, 1, account_key);
    if sqlite_step(sel) != SQLITE_ROW { return false; }
    limit_out = sqlite_col_int(sel, 0);
    used_out = sqlite_col_int(sel, 1);
    reserved_out = sqlite_col_int(sel, 2);
    avail_out = limit_out - used_out - reserved_out;
    return true;
}

// ---------------------------------------------------------------------------
// Idiomatic K `using` / `dispose()` Guards for DB, DbPool, PooledConn,
// Transactions, Prepared Statements, and Migration Lease Locks
// (Safe across normal exit, early return, and async task cancellation!)
// ---------------------------------------------------------------------------

// Direct `using var db = ...;` and `using var pool = ...;` support
fn dispose(db: Db&) {
    if db.handle != 0 {
        db_close(db);
        db.handle = 0;
    }
}

fn dispose(pool: DbPool&) {
    if pool.ptr != 0 {
        db_pool_close(pool);
    }
}

// Single-value disposable PoolLease (`using var lease = pool_lease_acquire(pool);`)
// Automatically releases with `lease_gen` fencing & PG RLS session scrubbing on scope exit or async cancel!
struct PoolLease {
    pool: DbPool = DbPool { .. },
    conn: PooledConn = PooledConn { .. },
    active: bool = false,
}

fn pool_lease_acquire(pool: const DbPool&) -> PoolLease {
    var l = PoolLease { pool: pool, .. };
    let e = db_pool_acquire(pool, l.conn);
    l.active = !kboot_ddd::is_err(e);
    return l;
}

fn dispose(l: PoolLease&) {
    if l.active {
        l.active = false;
        let _ = db_pool_release(l.pool, l.conn);
    }
}

// Single-value disposable Transaction Guard (`using var tx = tx_guard_begin(db);`)
// Automatically rolls back on scope exit, early return, or async cancellation unless `tx_guard_commit` succeeded!
struct TxGuard {
    db: Db = Db { .. },
    active: bool = false,
    committed: bool = false,
}

fn tx_guard_begin(db: Db) -> TxGuard {
    let e = db_begin(db);
    return TxGuard { db: db, active: !kboot_ddd::is_err(e), committed: false };
}

fn tx_guard_commit(g: TxGuard&) -> kboot_ddd::DomainError {
    if !g.active || g.committed {
        return kboot_ddd::err_concurrency("tx_guard not active or already committed");
    }
    let e = db_commit(g.db);
    if !kboot_ddd::is_err(e) {
        g.committed = true;
        g.active = false;
    }
    return e;
}

fn dispose(g: TxGuard&) {
    if g.active && !g.committed {
        g.active = false;
        let _ = db_rollback(g.db);
    }
}

// Single-value disposable SQLite/PG Statement Guard (`using var st = stmt_guard(stmt);`)
struct StmtGuard {
    stmt: u64 = 0,
}

fn stmt_guard(stmt: u64) -> StmtGuard {
    return StmtGuard { stmt: stmt };
}

fn dispose(s: StmtGuard&) {
    if s.stmt != 0 {
        sqlite_finalize(s.stmt);
        s.stmt = 0;
    }
}

// Single-value disposable Distributed Migration Lock Guard (`using var lk = migration_lock_guard_acquire(...);`)
struct MigrationLockGuard {
    db: Db = Db { .. },
    holder_id: u8[..63] = "",
    lease_epoch: i64 = 0,
    active: bool = false,
}

fn migration_lock_guard_acquire(db: Db, holder_id: const u8[:], now_ms: i64, ttl_ms: i64) -> MigrationLockGuard {
    var ep: i64 = 0;
    let won, err = migration_lock_acquire(db, holder_id, now_ms, ttl_ms, ep);
    return MigrationLockGuard {
        db: db,
        holder_id: kboot_ddd::clip(holder_id, 63),
        lease_epoch: ep,
        active: won && !kboot_ddd::is_err(err),
    };
}

fn dispose(g: MigrationLockGuard&) {
    if g.active && g.lease_epoch > 0 {
        g.active = false;
        let _ = migration_lock_release(g.db, g.holder_id[..], g.lease_epoch);
    }
}

// Single-value disposable tenant-scoped transaction helper using LIFO `using` (inner TxGuard disposes before outer PoolLease!)
fn db_pool_with_tenant_using<Body>(pool: const DbPool&, scope: const kboot_ddd::ProjectScope&) -> kboot_ddd::DomainError {
    let ve = kboot_ddd::project_scope_validate(scope);
    if kboot_ddd::is_err(ve) { return ve; }
    using var lease = pool_lease_acquire(pool);
    if !lease.active { return kboot_ddd::err_infra("pool_acquire", "failed acquiring pooled connection"); }
    using var tx = tx_guard_begin(lease.conn.db);
    if !tx.active { return kboot_ddd::err_infra("tx_begin", "failed starting transaction"); }
    let tb = db_pool_bind_tenant(lease.conn, scope);
    if kboot_ddd::is_err(tb) { return tb; } // `using` rolls back tx AND releases+resets lease automatically!
    let res = Body(tx.db);
    if kboot_ddd::is_err(res) { return res; }
    return tx_guard_commit(tx);
}

// Single-value `using` openers so callers can write `using var db = kboot_orm::db_open_using(path);` directly!
fn db_open_using(path_or_url: const u8[:]) -> Db {
    let db, err = db_open_url(path_or_url);
    if kboot_ddd::is_err(err) { return Db { .. }; }
    return db;
}

fn db_pool_open_using(cfg: const DbPoolConfig&) -> DbPool {
    let pool, err = db_pool_open(cfg);
    if kboot_ddd::is_err(err) { return DbPool { .. }; }
    return pool;
}

fn db_stmt_using(db: const Db&, sql: const u8[:]) -> StmtGuard {
    let st, err = db_prepare(db, sql);
    if kboot_ddd::is_err(err) { return StmtGuard { stmt: 0 }; }
    return StmtGuard { stmt: st };
}

// ---------------------------------------------------------------------------
// Native Async-First PostgreSQL v3 Wire Client (`using var pg = await pg_connect_async(...)`)
// Zero blocking OS I/O; full SCRAM-SHA-256 mutual auth + non-blocking cancellable queries.
// ---------------------------------------------------------------------------

struct PgAsyncConn {
    sock: i64 = -1,
}

fn pg_async_valid(c: const PgAsyncConn&) -> bool {
    return c.sock > 0;
}

fn dispose(c: PgAsyncConn&) {
    if c.sock > 0 {
        let term: u8[5] = ['X', 0, 0, 0, 4];
        let _ = net::write_all(c.sock, term[..]);
        net::close(c.sock);
        c.sock = -1;
    }
}

async fn pg_connect_ex_async(host: const u8[:], port: i32, user: const u8[:], password: const u8[:],
                             database: const u8[:], timeout_ms: i32, allow_cleartext: bool) -> PgAsyncConn {
    let eff_to = if timeout_ms > 0 { timeout_ms } else { 5000 };
    let fd = await net::connect_tcp_async(host, port, eff_to);
    if fd <= 0 { return PgAsyncConn { sock: -1 }; }
    var sock_owned = true;
    defer { if sock_owned { net::close(fd); } };

    var msg: u8[>..] = [];
    if !pg_build_startup(user, database, msg) { return PgAsyncConn { sock: -1 }; }
    if (await net::write_async(fd, msg[..], eff_to)) != msg.len { return PgAsyncConn { sock: -1 }; }

    var buf: u8[>..] = [];
    var sent_pw = false;
    var saw_auth_ok = false;
    var scram_stage: i32 = 0;
    var c_nonce: u8[>..] = [];
    var client_first_bare: u8[>..] = [];
    var expected_srv_sig: u8[>..] = [];
    var total_bytes: i64 = 0;
    var total_frames: i64 = 0;
    let deadline_ns = clock_ns() + (eff_to as i64) * 1000000;

    loop {
        if clock_ns() > deadline_ns || total_bytes > 1048576 || buf.len > 1048576 { return PgAsyncConn { sock: -1 }; }
        let n = await net::read_async(fd, buf, 4096, eff_to);
        if n <= 0 { return PgAsyncConn { sock: -1 }; }
        total_bytes += n;

        var pos: i64 = 0;
        var saw_unsupported_auth = false;
        var need_cleartext = false;
        var need_scram_init = false;
        var server_first: u8[>..] = [];
        var saw_error = false;
        var saw_ready = false;
        while pos + 5 <= buf.len {
            let tag = buf[pos];
            let flen = pg_read_be32(buf, pos + 1);
            if flen < 4 || flen > 1048576 { return PgAsyncConn { sock: -1 }; }
            if flen > buf.len - pos - 1 { break; }
            total_frames += 1;
            if total_frames > 1024 { return PgAsyncConn { sock: -1 }; }
            if tag == 'E' { saw_error = true; }
            if tag == 'Z' { saw_ready = true; }
            if tag == 'R' {
                if flen < 8 { return PgAsyncConn { sock: -1 }; }
                let auth_code = pg_read_be32(buf, pos + 5);
                let payload = buf[pos + 9..pos + 1 + flen];
                if auth_code == 0 {
                    if scram_stage == 1 || scram_stage == 2 || need_cleartext || need_scram_init || (!allow_cleartext && scram_stage != 3) {
                        saw_unsupported_auth = true;
                    } else {
                        saw_auth_ok = true;
                    }
                } else if auth_code == 3 {
                    if allow_cleartext && scram_stage == 0 && !sent_pw && !need_scram_init {
                        need_cleartext = true;
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else if auth_code == 10 {
                    if scram_stage == 0 && !sent_pw && !need_cleartext && pg_has_sasl_mech(payload, "SCRAM-SHA-256") {
                        need_scram_init = true;
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else if auth_code == 11 {
                    if scram_stage == 1 && payload.len > 0 && server_first.len == 0 {
                        server_first.append(payload);
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else if auth_code == 12 {
                    if scram_stage == 2 && payload.len > 0 {
                        var srv_v: u8[>..] = [];
                        if pg_scram_attr(payload, 'v', srv_v) && pg_ct_eq(srv_v[..], expected_srv_sig[..]) {
                            scram_stage = 3;
                        } else {
                            saw_unsupported_auth = true;
                        }
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else {
                    saw_unsupported_auth = true;
                }
            }
            pos += 1 + flen;
        }
        if pos > 0 {
            let rem = buf.len - pos;
            for i in rem { buf[i] = buf[pos + i]; }
            buf.resize(rem);
        }
        if saw_unsupported_auth || saw_error { return PgAsyncConn { sock: -1 }; }
        if need_cleartext {
            if pg_has_nul(password) { return PgAsyncConn { sock: -1 }; }
            var pw: u8[>..] = [];
            pg_build_password(password, pw);
            if (await net::write_async(fd, pw[..], eff_to)) != pw.len { return PgAsyncConn { sock: -1 }; }
            sent_pw = true;
            continue;
        }
        if need_scram_init {
            var rnd: u8[18] = [0; 18];
            if !random_bytes(rnd[..]) { return PgAsyncConn { sock: -1 }; }
            c_nonce.clear();
            base64::encode(c_nonce, rnd[..]);
            client_first_bare.clear();
            format(client_first_bare, "n=,r=", c_nonce[..]);
            var cf_msg: u8[>..] = [];
            format(cf_msg, "n,,", client_first_bare[..]);
            var wire: u8[>..] = [];
            pg_build_sasl_initial("SCRAM-SHA-256", cf_msg[..], wire);
            if (await net::write_async(fd, wire[..], eff_to)) != wire.len { return PgAsyncConn { sock: -1 }; }
            scram_stage = 1;
            continue;
        }
        if server_first.len > 0 && scram_stage == 1 {
            var cf_final: u8[>..] = [];
            if !pg_scram_compute_final(password, c_nonce[..], client_first_bare[..], server_first[..],
                                       cf_final, expected_srv_sig) {
                return PgAsyncConn { sock: -1 };
            }
            var wire: u8[>..] = [];
            pg_build_sasl_response(cf_final[..], wire);
            if (await net::write_async(fd, wire[..], eff_to)) != wire.len { return PgAsyncConn { sock: -1 }; }
            scram_stage = 2;
            continue;
        }
        if saw_ready {
            if !saw_auth_ok || scram_stage == 1 || scram_stage == 2 || (!allow_cleartext && scram_stage != 3) {
                return PgAsyncConn { sock: -1 };
            }
            sock_owned = false;
            return PgAsyncConn { sock: fd };
        }
    }
    return PgAsyncConn { sock: -1 };
}

async fn pg_connect_async(host: const u8[:], port: i32, user: const u8[:], password: const u8[:],
                          database: const u8[:], timeout_ms: i32 = 5000) -> PgAsyncConn {
    return await pg_connect_ex_async(host, port, user, password, database, timeout_ms, true);
}

async fn pg_connect_scram_only_async(host: const u8[:], port: i32, user: const u8[:], password: const u8[:],
                                     database: const u8[:], timeout_ms: i32 = 5000) -> PgAsyncConn {
    return await pg_connect_ex_async(host, port, user, password, database, timeout_ms, false);
}

// ---------------------------------------------------------------------------
// Compile-Time Typed SQL Query Mapper (`query_as<T>`, `query_one_as<T>`) &
// Transactional Batch Insert (`insert_batch<T>`) — Zero Runtime Reflection!
// Works on both SQLite3 and PostgreSQL statements; maps any flat DTO/projection
// struct by column name (honoring `@Column("col")` when present, else field name).
// ---------------------------------------------------------------------------

fn stmt_hydrate_struct<T>(stmt: u64, row_out: T&) {
    let ncols = sqlite_col_count(stmt);
    var cname: u8[>..] = [];
    for ci in ncols {
        cname.clear();
        let _ = sqlite_col_name(stmt, ci as! i32, cname);
        if cname.len == 0 { continue; }
        const for <FN, FA> in fields<T> {
            var matched = false;
            var has_col = false;
            const for <CN, CA, CM> in decorated<Column, T> {
                const if CN == FN {
                    has_col = true;
                    if cname[..] == CM.name { matched = true; }
                }
            }
            if !has_col && cname[..] == FN { matched = true; }
            if matched {
                stmt_read_val(stmt, ci as! i32, row_out.FA);
            }
        }
    }
}

fn query_as_stmt<T>(stmt: u64, rows_out: T[>..<]&) -> i64, kboot_ddd::DomainError {
    var count: i64 = 0;
    loop {
        let rc = sqlite_step(stmt);
        if rc == SQLITE_ROW {
            var row = T { .. };
            stmt_hydrate_struct(stmt, row);
            rows_out.push(row);
            count += 1;
        } else if rc == SQLITE_DONE {
            break;
        } else {
            return count, kboot_ddd::err_infra("query_as_failed", "typed query step failed");
        }
    }
    return count, kboot_ddd::ok_err();
}

fn query_as<T>(db: const Db&, sql: const u8[:], rows_out: T[>..<]&) -> i64, kboot_ddd::DomainError {
    let stmt, err = db_prepare(db, sql);
    if !err.is_ok() { return 0, err; }
    defer sqlite_finalize(stmt);
    return query_as_stmt(stmt, rows_out);
}

fn query_as_p1<T>(db: const Db&, sql: const u8[:], p1: const u8[:], rows_out: T[>..<]&) -> i64, kboot_ddd::DomainError {
    let stmt, err = db_prepare(db, sql);
    if !err.is_ok() { return 0, err; }
    defer sqlite_finalize(stmt);
    let _ = sqlite_bind_text(stmt, 1, p1);
    return query_as_stmt(stmt, rows_out);
}

fn query_as_p2<T>(db: const Db&, sql: const u8[:], p1: const u8[:], p2: const u8[:], rows_out: T[>..<]&) -> i64, kboot_ddd::DomainError {
    let stmt, err = db_prepare(db, sql);
    if !err.is_ok() { return 0, err; }
    defer sqlite_finalize(stmt);
    let _ = sqlite_bind_text(stmt, 1, p1);
    let _ = sqlite_bind_text(stmt, 2, p2);
    return query_as_stmt(stmt, rows_out);
}

fn query_one_as<T>(db: const Db&, sql: const u8[:], row_out: T&) -> bool, kboot_ddd::DomainError {
    let stmt, err = db_prepare(db, sql);
    if !err.is_ok() { return false, err; }
    defer sqlite_finalize(stmt);
    let rc = sqlite_step(stmt);
    if rc == SQLITE_ROW {
        row_out = T { .. };
        stmt_hydrate_struct(stmt, row_out);
        return true, kboot_ddd::ok_err();
    }
    if rc == SQLITE_DONE { return false, kboot_ddd::ok_err(); }
    return false, kboot_ddd::err_infra("query_one_as_failed", "typed single-row query failed");
}

fn query_one_as_p1<T>(db: const Db&, sql: const u8[:], p1: const u8[:], row_out: T&) -> bool, kboot_ddd::DomainError {
    let stmt, err = db_prepare(db, sql);
    if !err.is_ok() { return false, err; }
    defer sqlite_finalize(stmt);
    let _ = sqlite_bind_text(stmt, 1, p1);
    let rc = sqlite_step(stmt);
    if rc == SQLITE_ROW {
        row_out = T { .. };
        stmt_hydrate_struct(stmt, row_out);
        return true, kboot_ddd::ok_err();
    }
    if rc == SQLITE_DONE { return false, kboot_ddd::ok_err(); }
    return false, kboot_ddd::err_infra("query_one_as_failed", "typed single-row query failed");
}

// Atomic compile-time batch insert using a single prepared statement inside one ACID transaction.
fn insert_batch<T>(db: const Db&, rows: const T[:]) -> i64, kboot_ddd::DomainError {
    if rows.len == 0 { return 0, kboot_ddd::ok_err(); }
    let tbl = decorator_metadata<Table, T>();
    var sql: u8[>..] = [];
    format(sql, "INSERT INTO ", tbl.name, " (");
    var cols: i64 = 0;
    const for <FN, FA, CM> in decorated<Column, T> {
        if cols > 0 { sql.append(", "); }
        sql.append(CM.name);
        cols += 1;
    }
    if cols == 0 { return 0, kboot_ddd::err_invariant("no_columns", "model has no @Column fields"); }
    sql.append(") VALUES (");
    for i in cols {
        if i > 0 { sql.append(", "); }
        sql.push('?');
    }
    sql.push(')');

    let already_in_tx = !orm_in_autocommit(db.handle);
    if !already_in_tx {
        let eb = db_begin(db);
        if !eb.is_ok() { return 0, eb; }
    }
    let stmt, ep = db_prepare(db, sql[..]);
    if !ep.is_ok() {
        if !already_in_tx { let _ = db_rollback(db); }
        return 0, ep;
    }
    var inserted: i64 = 0;
    for ri in rows.len {
        let item = rows[ri];
        var bidx: i32 = 1;
        const for <FN, FA, CM> in decorated<Column, T> {
            stmt_bind_val(stmt, bidx, item.FA);
            bidx += 1;
        }
        let rc = sqlite_step(stmt);
        let _ = sqlite_reset(stmt);
        if rc != SQLITE_DONE {
            sqlite_finalize(stmt);
            if !already_in_tx { let _ = db_rollback(db); }
            return inserted, kboot_ddd::err_conflict("batch_insert_failed", "insert_batch failed and rolled back");
        }
        inserted += 1;
    }
    sqlite_finalize(stmt);
    if !already_in_tx {
        let ec = db_commit(db);
        if !ec.is_ok() { return 0, ec; }
    }
    return inserted, kboot_ddd::ok_err();
}

// ---------------------------------------------------------------------------
// Cancel-Safe, Generation-Fenced Async PostgreSQL Connection Pool (`PgAsyncPool`)
// (Formally verified by specs/tla/PgAsyncPool.tla)
// ---------------------------------------------------------------------------

const PG_ASYNC_POOL_MAX_CAP: i32 = 32;
const PG_ASYNC_SLOT_EMPTY: i64 = 0;
const PG_ASYNC_SLOT_IDLE: i64 = 1;
const PG_ASYNC_SLOT_BUSY: i64 = 2;

// Slab layout (all i64 words):
// Header (8 words): [0]=lock, [1]=closed, [2]=max_conns, [3]=active_count,
//                   [4]=idle_count, [5]=total_checkouts, [6]=stale_rejected, [7]=wait_timeouts
// Slots (32 * 4 words starting at word 8): [0]=state, [1]=sock, [2]=lease_gen, [3]=reserved
const PG_ASYNC_HDR_WORDS: u64 = 8;
const PG_ASYNC_SLOT_WORDS: u64 = 4;

fn pg_ap_hdr(ptr: u64, idx: u64) -> u64 { return ptr + idx * 8; }
fn pg_ap_slot(ptr: u64, slot: i32, field: u64) -> u64 {
    return ptr + (PG_ASYNC_HDR_WORDS + (slot as u64) * PG_ASYNC_SLOT_WORDS + field) * 8;
}

fn pg_ap_lock(ptr: u64) {
    var spins: i64 = 0;
    while !ffi::atomic_cas_i64(pg_ap_hdr(ptr, 0), 0, 1) {
        spins += 1;
        if spins > 64 { sleep_ms(0); spins = 0; }
    }
}

fn pg_ap_unlock(ptr: u64) {
    ffi::atomic_store_i64(pg_ap_hdr(ptr, 0), 0);
}

struct PgAsyncPool {
    ptr: u64 = 0,
    host: u8[..127] = "",
    port: i32 = 5432,
    user: u8[..63] = "",
    password: u8[..127] = "",
    database: u8[..63] = "",
    max_conns: i32 = 8,
    scram_only: bool = true,
}

struct PgAsyncLease {
    pool_ptr: u64 = 0,
    slot_idx: i32 = -1,
    lease_gen: i64 = 0,
    conn: PgAsyncConn = PgAsyncConn { sock: -1 },
    active: bool = false,
    broken: bool = false,
}

fn pg_async_pool_open(host: const u8[:], port: i32, user: const u8[:], password: const u8[:],
                      database: const u8[:], max_conns: i32 = 8, scram_only: bool = true) -> PgAsyncPool {
    let cap = if max_conns < 1 { 1 } else if max_conns > PG_ASYNC_POOL_MAX_CAP { PG_ASYNC_POOL_MAX_CAP } else { max_conns };
    let words = PG_ASYNC_HDR_WORDS + (PG_ASYNC_POOL_MAX_CAP as u64) * PG_ASYNC_SLOT_WORDS;
    let p = ffi::alloc((words * 8) as i64);
    if p == 0 { return PgAsyncPool { .. }; }
    for w in words {
        ffi::atomic_store_i64(p + w * 8, 0);
    }
    ffi::atomic_store_i64(pg_ap_hdr(p, 2), cap);
    return PgAsyncPool {
        ptr: p,
        host: kboot_ddd::clip(host, 127),
        port: if port > 0 { port } else { 5432 },
        user: kboot_ddd::clip(user, 63),
        password: kboot_ddd::clip(password, 127),
        database: kboot_ddd::clip(database, 63),
        max_conns: cap,
        scram_only: scram_only,
    };
}

// Inject a pre-connected idle socket into an empty slot (used for deterministic loopback tests & pre-warming).
fn pg_async_pool_add_idle_sock(pool: const PgAsyncPool&, sock: i64) -> bool {
    if pool.ptr == 0 || sock <= 0 { return false; }
    pg_ap_lock(pool.ptr);
    if ffi::atomic_load_i64(pg_ap_hdr(pool.ptr, 1)) != 0 {
        pg_ap_unlock(pool.ptr);
        return false;
    }
    let cap = ffi::atomic_load_i64(pg_ap_hdr(pool.ptr, 2)) as! i32;
    for s in cap {
        if ffi::atomic_load_i64(pg_ap_slot(pool.ptr, s, 0)) == PG_ASYNC_SLOT_EMPTY {
            ffi::atomic_store_i64(pg_ap_slot(pool.ptr, s, 0), PG_ASYNC_SLOT_IDLE);
            ffi::atomic_store_i64(pg_ap_slot(pool.ptr, s, 1), sock);
            let _ = ffi::atomic_add_i64(pg_ap_hdr(pool.ptr, 4), 1);
            pg_ap_unlock(pool.ptr);
            return true;
        }
    }
    pg_ap_unlock(pool.ptr);
    return false;
}

// Cancel-safe async pool checkout: reuses idle slot in O(1), expands up to `max_conns` with
// pre-reserved slot + `defer` rollback on cancel/connect error, or waits cooperatively until `timeout_ms`.
async fn pg_async_pool_acquire(pool: const PgAsyncPool&, timeout_ms: i32 = 5000) -> PgAsyncLease {
    if pool.ptr == 0 { return PgAsyncLease { .. }; }
    let deadline_ms = kboot_ddd::now_ms() + (if timeout_ms > 0 { timeout_ms as i64 } else { 100 });
    loop {
        var found_idle: i32 = -1;
        var found_empty: i32 = -1;
        var reserved_gen: i64 = 0;
        var idle_sock: i64 = -1;

        pg_ap_lock(pool.ptr);
        if ffi::atomic_load_i64(pg_ap_hdr(pool.ptr, 1)) != 0 {
            pg_ap_unlock(pool.ptr);
            return PgAsyncLease { .. };
        }
        let cap = ffi::atomic_load_i64(pg_ap_hdr(pool.ptr, 2)) as! i32;
        for s in cap {
            let st = ffi::atomic_load_i64(pg_ap_slot(pool.ptr, s, 0));
            if st == PG_ASYNC_SLOT_IDLE && found_idle < 0 {
                found_idle = s;
                break;
            }
            if st == PG_ASYNC_SLOT_EMPTY && found_empty < 0 {
                found_empty = s;
            }
        }
        if found_idle >= 0 {
            idle_sock = ffi::atomic_load_i64(pg_ap_slot(pool.ptr, found_idle, 1));
            reserved_gen = ffi::atomic_load_i64(pg_ap_slot(pool.ptr, found_idle, 2)) + 1;
            ffi::atomic_store_i64(pg_ap_slot(pool.ptr, found_idle, 0), PG_ASYNC_SLOT_BUSY);
            ffi::atomic_store_i64(pg_ap_slot(pool.ptr, found_idle, 2), reserved_gen);
            let _ = ffi::atomic_add_i64(pg_ap_hdr(pool.ptr, 4), -1);
            let _ = ffi::atomic_add_i64(pg_ap_hdr(pool.ptr, 3), 1);
            let _ = ffi::atomic_add_i64(pg_ap_hdr(pool.ptr, 5), 1);
            pg_ap_unlock(pool.ptr);
            return PgAsyncLease {
                pool_ptr: pool.ptr,
                slot_idx: found_idle,
                lease_gen: reserved_gen,
                conn: PgAsyncConn { sock: idle_sock },
                active: true,
                broken: false,
            };
        }
        if found_empty >= 0 {
            reserved_gen = ffi::atomic_load_i64(pg_ap_slot(pool.ptr, found_empty, 2)) + 1;
            ffi::atomic_store_i64(pg_ap_slot(pool.ptr, found_empty, 0), PG_ASYNC_SLOT_BUSY);
            ffi::atomic_store_i64(pg_ap_slot(pool.ptr, found_empty, 1), -1);
            ffi::atomic_store_i64(pg_ap_slot(pool.ptr, found_empty, 2), reserved_gen);
            let _ = ffi::atomic_add_i64(pg_ap_hdr(pool.ptr, 3), 1);
            pg_ap_unlock(pool.ptr);

            var committed = false;
            defer {
                if !committed {
                    pg_ap_lock(pool.ptr);
                    if ffi::atomic_load_i64(pg_ap_slot(pool.ptr, found_empty, 0)) == PG_ASYNC_SLOT_BUSY &&
                       ffi::atomic_load_i64(pg_ap_slot(pool.ptr, found_empty, 2)) == reserved_gen {
                        ffi::atomic_store_i64(pg_ap_slot(pool.ptr, found_empty, 0), PG_ASYNC_SLOT_EMPTY);
                        ffi::atomic_store_i64(pg_ap_slot(pool.ptr, found_empty, 1), -1);
                        ffi::atomic_store_i64(pg_ap_slot(pool.ptr, found_empty, 2), reserved_gen + 1);
                        let _ = ffi::atomic_add_i64(pg_ap_hdr(pool.ptr, 3), -1);
                    }
                    pg_ap_unlock(pool.ptr);
                }
            }
            let conn = await pg_connect_ex_async(pool.host[..], pool.port, pool.user[..],
                                                 pool.password[..], pool.database[..],
                                                 timeout_ms, !pool.scram_only);
            if conn.sock <= 0 {
                return PgAsyncLease { .. };
            }
            pg_ap_lock(pool.ptr);
            if ffi::atomic_load_i64(pg_ap_hdr(pool.ptr, 1)) != 0 {
                pg_ap_unlock(pool.ptr);
                net::close(conn.sock);
                return PgAsyncLease { .. };
            }
            ffi::atomic_store_i64(pg_ap_slot(pool.ptr, found_empty, 1), conn.sock);
            let _ = ffi::atomic_add_i64(pg_ap_hdr(pool.ptr, 5), 1);
            pg_ap_unlock(pool.ptr);
            committed = true;
            return PgAsyncLease {
                pool_ptr: pool.ptr,
                slot_idx: found_empty,
                lease_gen: reserved_gen,
                conn: conn,
                active: true,
                broken: false,
            };
        }
        pg_ap_unlock(pool.ptr);

        if kboot_ddd::now_ms() >= deadline_ms {
            let _ = ffi::atomic_add_i64(pg_ap_hdr(pool.ptr, 7), 1);
            return PgAsyncLease { .. };
        }
        await tasks::sleep_ms_async(1);
    }
}

// Generation-fenced lease release: rejects stale double-releases and evicts broken/closed sockets.
fn pg_async_lease_release(lease: PgAsyncLease&) -> bool {
    if !lease.active || lease.pool_ptr == 0 || lease.slot_idx < 0 || lease.slot_idx >= PG_ASYNC_POOL_MAX_CAP {
        return false;
    }
    let p = lease.pool_ptr;
    let s = lease.slot_idx;
    let g = lease.lease_gen;
    let sock = lease.conn.sock;
    let broken = lease.broken;
    lease.active = false;
    lease.conn.sock = -1;

    pg_ap_lock(p);
    let cur_st = ffi::atomic_load_i64(pg_ap_slot(p, s, 0));
    let cur_gen = ffi::atomic_load_i64(pg_ap_slot(p, s, 2));
    if cur_st != PG_ASYNC_SLOT_BUSY || cur_gen != g {
        let _ = ffi::atomic_add_i64(pg_ap_hdr(p, 6), 1);
        pg_ap_unlock(p);
        return false;
    }
    let closed = ffi::atomic_load_i64(pg_ap_hdr(p, 1)) != 0;
    let _ = ffi::atomic_add_i64(pg_ap_hdr(p, 3), -1);
    if closed || broken || sock <= 0 {
        ffi::atomic_store_i64(pg_ap_slot(p, s, 0), PG_ASYNC_SLOT_EMPTY);
        ffi::atomic_store_i64(pg_ap_slot(p, s, 1), -1);
        ffi::atomic_store_i64(pg_ap_slot(p, s, 2), g + 1);
        pg_ap_unlock(p);
        if sock > 0 { net::close(sock); }
        return true;
    }
    ffi::atomic_store_i64(pg_ap_slot(p, s, 0), PG_ASYNC_SLOT_IDLE);
    ffi::atomic_store_i64(pg_ap_slot(p, s, 1), sock);
    let _ = ffi::atomic_add_i64(pg_ap_hdr(p, 4), 1);
    pg_ap_unlock(p);
    return true;
}

fn dispose(lease: PgAsyncLease&) {
    let _ = pg_async_lease_release(lease);
}

fn pg_async_pool_stats(pool: const PgAsyncPool&, active_out: i64&, idle_out: i64&,
                       checkouts_out: i64&, stale_rej_out: i64&) {
    if pool.ptr == 0 {
        active_out = 0; idle_out = 0; checkouts_out = 0; stale_rej_out = 0;
        return;
    }
    pg_ap_lock(pool.ptr);
    active_out = ffi::atomic_load_i64(pg_ap_hdr(pool.ptr, 3));
    idle_out = ffi::atomic_load_i64(pg_ap_hdr(pool.ptr, 4));
    checkouts_out = ffi::atomic_load_i64(pg_ap_hdr(pool.ptr, 5));
    stale_rej_out = ffi::atomic_load_i64(pg_ap_hdr(pool.ptr, 6));
    pg_ap_unlock(pool.ptr);
}

fn pg_async_pool_close(pool: PgAsyncPool&) {
    if pool.ptr == 0 { return; }
    let p = pool.ptr;
    pool.ptr = 0;
    var to_close: i64[32] = [-1; 32];
    var n_close: i64 = 0;
    pg_ap_lock(p);
    ffi::atomic_store_i64(pg_ap_hdr(p, 1), 1);
    let cap = ffi::atomic_load_i64(pg_ap_hdr(p, 2)) as! i32;
    for s in cap {
        if ffi::atomic_load_i64(pg_ap_slot(p, s, 0)) == PG_ASYNC_SLOT_IDLE {
            let fd = ffi::atomic_load_i64(pg_ap_slot(p, s, 1));
            ffi::atomic_store_i64(pg_ap_slot(p, s, 0), PG_ASYNC_SLOT_EMPTY);
            ffi::atomic_store_i64(pg_ap_slot(p, s, 1), -1);
            let _ = ffi::atomic_add_i64(pg_ap_hdr(p, 4), -1);
            if fd > 0 && n_close < 32 {
                to_close[n_close] = fd;
                n_close += 1;
            }
        }
    }
    let rem_active = ffi::atomic_load_i64(pg_ap_hdr(p, 3));
    pg_ap_unlock(p);
    for i in n_close {
        if to_close[i] > 0 { net::close(to_close[i]); }
    }
    if rem_active == 0 {
        ffi::free(p);
    }
}

fn dispose(pool: PgAsyncPool&) {
    pg_async_pool_close(pool);
}

async fn pg_exec_simple_async(c: PgAsyncConn&, sql: const u8[:], rows_json_out: u8[>..]&, timeout_ms: i32 = 5000) -> i64 {
    if c.sock <= 0 || pg_has_nul(sql) { return -1; }
    var msg: u8[>..] = [];
    pg_build_query(sql, msg);
    if (await net::write_async(c.sock, msg[..], timeout_ms)) != msg.len { return -1; }
    rows_json_out.clear();
    var buf: u8[>..] = [];
    var scan_pos: i64 = 0;
    var saw_err = false;
    loop {
        if buf.len > 16777216 { return -1; }
        let n = await net::read_async(c.sock, buf, 16384, timeout_ms);
        if n <= 0 { return -1; }
        let st = pg_check_ready_inc(buf[..], scan_pos, saw_err);
        if st < 0 { return -1; }
        if st == 1 { break; }
    }
    return pg_parse_rows_json(buf[..], rows_json_out);
}

// ---------------------------------------------------------------------------
// Enterprise PostgreSQL `SSLRequest` + Pure-K RFC 8446 TLS 1.3 Async Client
// Formally verified by specs/tla/PgTlsHandshake.tla
// ---------------------------------------------------------------------------

const PG_SSL_DISABLE: i32 = 0;
const PG_SSL_PREFER: i32 = 1;
const PG_SSL_REQUIRE: i32 = 2;

struct PgTlsConn {
    sock: i64 = -1,
    tls_active: bool = false,
    ch: tls::Channel = tls::Channel { .. },
}

fn pg_tls_valid(c: const PgTlsConn&) -> bool {
    return c.sock > 0;
}

fn dispose(c: PgTlsConn&) {
    if c.sock > 0 {
        if !c.tls_active {
            let term: u8[5] = ['X', 0, 0, 0, 4];
            let _ = net::write_all(c.sock, term[..]);
        }
        tls::reset(c.ch);
        net::close(c.sock);
        c.sock = -1;
        c.tls_active = false;
    }
}

// Encode the standard 8-byte PostgreSQL v3 SSLRequest packet (len=8, code=80877103).
fn pg_build_ssl_request(out: u8[>..]&) {
    out.clear();
    out.push(0); out.push(0); out.push(0); out.push(8);
    out.push(0x04); out.push(0xD2); out.push(0x16); out.push(0x2F);
}

async fn pg_tls_write_all_async(sock: i64, tls_active: bool, ch: tls::Channel&,
                                data: const u8[:], timeout_ms: i32) -> bool {
    if tls_active {
        return await tls::send_async(sock, ch, data, timeout_ms);
    }
    return (await net::write_async(sock, data, timeout_ms)) == data.len;
}

async fn pg_tls_read_more_async(sock: i64, tls_active: bool, ch: tls::Channel&,
                                buf: u8[>..]&, timeout_ms: i32) -> i64 {
    if tls_active {
        var chunk: u8[>..] = [];
        if !(await tls::receive_async(sock, ch, chunk, timeout_ms)) { return -1; }
        buf.append(chunk[..]);
        return chunk.len;
    }
    return await net::read_async(sock, buf, 4096, timeout_ms);
}

// Negotiate PostgreSQL `SSLRequest` and upgrade to Pure-K RFC 8446 TLS 1.3.
// Fail-closed under `PG_SSL_REQUIRE` (never downgrades to cleartext if server replies 'N').
async fn pg_negotiate_ssl_async(fd: i64, ssl_mode: i32, host: const u8[:],
                                ca_cert_der: const u8[:], timeout_ms: i32,
                                ch_out: tls::Channel&, tls_active_out: bool&) -> bool {
    tls_active_out = false;
    tls::reset(ch_out);
    if ssl_mode == PG_SSL_DISABLE { return true; }
    if ssl_mode != PG_SSL_PREFER && ssl_mode != PG_SSL_REQUIRE { return false; }

    var req: u8[>..] = [];
    pg_build_ssl_request(req);
    if (await net::write_async(fd, req[..], timeout_ms)) != 8 { return false; }

    var rep: u8[>..] = [];
    let n = await net::read_async(fd, rep, 1, timeout_ms);
    if n != 1 { return false; }

    if rep[0] == 'S' {
        let ok = await tls::client_handshake_async(fd, host, ca_cert_der, ch_out, "", "", 0, timeout_ms);
        if !ok {
            tls::reset(ch_out);
            return false;
        }
        tls_active_out = true;
        return true;
    }
    if rep[0] == 'N' {
        if ssl_mode == PG_SSL_REQUIRE { return false; }
        return true;
    }
    return false;
}

// Connect to PostgreSQL 16 with optional/required TLS 1.3 (`PG_SSL_DISABLE` / `PG_SSL_PREFER` / `PG_SSL_REQUIRE`)
// and full SCRAM-SHA-256 mutual auth. Guarantees zero socket leaks via `defer` on cancel/error.
async fn pg_connect_tls_async(host: const u8[:], port: i32, user: const u8[:], password: const u8[:],
                              database: const u8[:], ssl_mode: i32, ca_cert_der: const u8[:],
                              timeout_ms: i32, allow_cleartext: bool, out_conn: PgTlsConn&) -> bool {
    dispose(out_conn);
    let eff_to = if timeout_ms > 0 { timeout_ms } else { 5000 };
    let fd = await net::connect_tcp_async(host, port, eff_to);
    if fd <= 0 { return false; }
    var sock_owned = true;
    defer {
        if sock_owned {
            tls::reset(out_conn.ch);
            net::close(fd);
            out_conn.sock = -1;
            out_conn.tls_active = false;
        }
    };

    var tls_on = false;
    if !(await pg_negotiate_ssl_async(fd, ssl_mode, host, ca_cert_der, eff_to, out_conn.ch, tls_on)) {
        return false;
    }

    var msg: u8[>..] = [];
    if !pg_build_startup(user, database, msg) { return false; }
    if !(await pg_tls_write_all_async(fd, tls_on, out_conn.ch, msg[..], eff_to)) { return false; }

    var buf: u8[>..] = [];
    var sent_pw = false;
    var saw_auth_ok = false;
    var scram_stage: i32 = 0;
    var c_nonce: u8[>..] = [];
    var client_first_bare: u8[>..] = [];
    var expected_srv_sig: u8[>..] = [];
    var total_bytes: i64 = 0;
    var total_frames: i64 = 0;
    let deadline_ns = clock_ns() + (eff_to as i64) * 1000000;

    loop {
        if clock_ns() > deadline_ns || total_bytes > 1048576 || buf.len > 1048576 { return false; }
        let n = await pg_tls_read_more_async(fd, tls_on, out_conn.ch, buf, eff_to);
        if n <= 0 { return false; }
        total_bytes += n;

        var pos: i64 = 0;
        var saw_unsupported_auth = false;
        var need_cleartext = false;
        var need_scram_init = false;
        var server_first: u8[>..] = [];
        var saw_error = false;
        var saw_ready = false;
        while pos + 5 <= buf.len {
            let tag = buf[pos];
            let flen = pg_read_be32(buf, pos + 1);
            if flen < 4 || flen > 1048576 { return false; }
            if flen > buf.len - pos - 1 { break; }
            total_frames += 1;
            if total_frames > 1024 { return false; }
            if tag == 'E' { saw_error = true; }
            if tag == 'Z' { saw_ready = true; }
            if tag == 'R' {
                if flen < 8 { return false; }
                let auth_code = pg_read_be32(buf, pos + 5);
                let payload = buf[pos + 9..pos + 1 + flen];
                if auth_code == 0 {
                    if scram_stage == 1 || scram_stage == 2 || need_cleartext || need_scram_init || (!allow_cleartext && scram_stage != 3) {
                        saw_unsupported_auth = true;
                    } else {
                        saw_auth_ok = true;
                    }
                } else if auth_code == 3 {
                    if allow_cleartext && scram_stage == 0 && !sent_pw && !need_scram_init {
                        need_cleartext = true;
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else if auth_code == 10 {
                    if scram_stage == 0 && !sent_pw && !need_cleartext && pg_has_sasl_mech(payload, "SCRAM-SHA-256") {
                        need_scram_init = true;
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else if auth_code == 11 {
                    if scram_stage == 1 && payload.len > 0 && server_first.len == 0 {
                        server_first.append(payload);
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else if auth_code == 12 {
                    if scram_stage == 2 && payload.len > 0 {
                        var srv_v: u8[>..] = [];
                        if pg_scram_attr(payload, 'v', srv_v) && pg_ct_eq(srv_v[..], expected_srv_sig[..]) {
                            scram_stage = 3;
                        } else {
                            saw_unsupported_auth = true;
                        }
                    } else {
                        saw_unsupported_auth = true;
                    }
                } else {
                    saw_unsupported_auth = true;
                }
            }
            pos += 1 + flen;
        }
        if pos > 0 {
            let rem = buf.len - pos;
            for i in rem { buf[i] = buf[pos + i]; }
            buf.resize(rem);
        }
        if saw_unsupported_auth || saw_error { return false; }
        if need_cleartext {
            if pg_has_nul(password) { return false; }
            var pw: u8[>..] = [];
            pg_build_password(password, pw);
            if !(await pg_tls_write_all_async(fd, tls_on, out_conn.ch, pw[..], eff_to)) { return false; }
            sent_pw = true;
            continue;
        }
        if need_scram_init {
            var rnd: u8[18] = [0; 18];
            if !random_bytes(rnd[..]) { return false; }
            c_nonce.clear();
            base64::encode(c_nonce, rnd[..]);
            client_first_bare.clear();
            format(client_first_bare, "n=,r=", c_nonce[..]);
            var cf_msg: u8[>..] = [];
            format(cf_msg, "n,,", client_first_bare[..]);
            var wire: u8[>..] = [];
            pg_build_sasl_initial("SCRAM-SHA-256", cf_msg[..], wire);
            if !(await pg_tls_write_all_async(fd, tls_on, out_conn.ch, wire[..], eff_to)) { return false; }
            scram_stage = 1;
            continue;
        }
        if server_first.len > 0 && scram_stage == 1 {
            var cf_final: u8[>..] = [];
            if !pg_scram_compute_final(password, c_nonce[..], client_first_bare[..], server_first[..],
                                       cf_final, expected_srv_sig) {
                return false;
            }
            var wire: u8[>..] = [];
            pg_build_sasl_response(cf_final[..], wire);
            if !(await pg_tls_write_all_async(fd, tls_on, out_conn.ch, wire[..], eff_to)) { return false; }
            scram_stage = 2;
            continue;
        }
        if saw_ready {
            if !saw_auth_ok || scram_stage == 1 || scram_stage == 2 || (!allow_cleartext && scram_stage != 3) {
                return false;
            }
            sock_owned = false;
            out_conn.sock = fd;
            out_conn.tls_active = tls_on;
            return true;
        }
    }
    return false;
}

async fn pg_tls_exec_simple_async(c: PgTlsConn&, sql: const u8[:], rows_json_out: u8[>..]&, timeout_ms: i32 = 5000) -> i64 {
    if c.sock <= 0 || pg_has_nul(sql) { return -1; }
    var msg: u8[>..] = [];
    pg_build_query(sql, msg);
    if !(await pg_tls_write_all_async(c.sock, c.tls_active, c.ch, msg[..], timeout_ms)) { return -1; }
    rows_json_out.clear();
    var buf: u8[>..] = [];
    var scan_pos: i64 = 0;
    var saw_err = false;
    loop {
        if buf.len > 16777216 { return -1; }
        let n = await pg_tls_read_more_async(c.sock, c.tls_active, c.ch, buf, timeout_ms);
        if n <= 0 { return -1; }
        let st = pg_check_ready_inc(buf[..], scan_pos, saw_err);
        if st < 0 { return -1; }
        if st == 1 { break; }
    }
    return pg_parse_rows_json(buf[..], rows_json_out);
}

// ---------------------------------------------------------------------------
// Async Parameterized PostgreSQL v3 Extended Query (`$1, $2, ...`) &
// Cancel-Safe Async Transaction Guard (`PgAsyncTxGuard`)
// Formally verified by specs/tla/PgAsyncTxGuard.tla
// ---------------------------------------------------------------------------

// Append one text parameter (`[u32_be len][bytes]`) to a packed extended-query parameter buffer.
// Supports arbitrary parameter lengths (no 255B cap) and passes cleanly into `async fn` as `const u8[:]`.
fn pg_params_push(packed: u8[>..]&, val: const u8[:]) {
    pg_be32(packed, val.len);
    packed.append(val);
}

// Build a pipelined PostgreSQL v3 Extended Query (`Parse`+`Bind`+`Describe`+`Execute`+`Sync`) from packed params.
fn pg_build_extended_packed(sql: const u8[:], packed_params: const u8[:], out: u8[>..]&) -> bool {
    if pg_has_nul(sql) { return false; }
    // Count and validate length-prefixed parameters first
    var pos: i64 = 0;
    var nparams: i64 = 0;
    while pos < packed_params.len {
        if pos + 4 > packed_params.len { return false; }
        let plen = ((packed_params[pos] as i64) << 24) |
                   ((packed_params[pos + 1] as i64) << 16) |
                   ((packed_params[pos + 2] as i64) << 8) |
                   packed_params[pos + 3];
        pos += 4;
        if plen < 0 || pos + plen > packed_params.len { return false; }
        pos += plen;
        nparams += 1;
        if nparams > 32767 { return false; }
    }
    out.push('P');
    pg_be32(out, 4 + 1 + sql.len + 1 + 2);
    out.push(0);
    out.append(sql);
    out.push(0);
    pg_be16(out, 0);

    var bind_body: u8[>..] = [];
    bind_body.push(0);
    bind_body.push(0);
    pg_be16(bind_body, 0);
    pg_be16(bind_body, nparams);
    bind_body.append(packed_params);
    pg_be16(bind_body, 0);
    out.push('B');
    pg_be32(out, 4 + bind_body.len);
    out.append(bind_body[..]);

    out.push('D');
    pg_be32(out, 4 + 2);
    out.push('P');
    out.push(0);

    out.push('E');
    pg_be32(out, 4 + 1 + 4);
    out.push(0);
    pg_be32(out, 0);

    out.push('S');
    pg_be32(out, 4);
    return true;
}

async fn pg_exec_params_async(c: PgAsyncConn&, sql: const u8[:],
                              packed_params: const u8[:], rows_json_out: u8[>..]&,
                              timeout_ms: i32 = 5000) -> i64 {
    if c.sock <= 0 { return -1; }
    var wire: u8[>..] = [];
    if !pg_build_extended_packed(sql, packed_params, wire) { return -1; }
    if (await net::write_async(c.sock, wire[..], timeout_ms)) != wire.len { return -1; }
    rows_json_out.clear();
    var buf: u8[>..] = [];
    var scan_pos: i64 = 0;
    var saw_err = false;
    loop {
        if buf.len > 16777216 { return -1; }
        let n = await net::read_async(c.sock, buf, 16384, timeout_ms);
        if n <= 0 { return -1; }
        let st = pg_check_ready_inc(buf[..], scan_pos, saw_err);
        if st < 0 { return -1; }
        if st == 1 { break; }
    }
    return pg_parse_rows_json(buf[..], rows_json_out);
}

async fn pg_tls_exec_params_async(c: PgTlsConn&, sql: const u8[:],
                                  packed_params: const u8[:], rows_json_out: u8[>..]&,
                                  timeout_ms: i32 = 5000) -> i64 {
    if c.sock <= 0 { return -1; }
    var wire: u8[>..] = [];
    if !pg_build_extended_packed(sql, packed_params, wire) { return -1; }
    if !(await pg_tls_write_all_async(c.sock, c.tls_active, c.ch, wire[..], timeout_ms)) { return -1; }
    rows_json_out.clear();
    var buf: u8[>..] = [];
    var scan_pos: i64 = 0;
    var saw_err = false;
    loop {
        if buf.len > 16777216 { return -1; }
        let n = await pg_tls_read_more_async(c.sock, c.tls_active, c.ch, buf, timeout_ms);
        if n <= 0 { return -1; }
        let st = pg_check_ready_inc(buf[..], scan_pos, saw_err);
        if st < 0 { return -1; }
        if st == 1 { break; }
    }
    return pg_parse_rows_json(buf[..], rows_json_out);
}

struct PgAsyncTxGuard {
    sock: i64 = -1,
    active: bool = false,
    committed: bool = false,
    rolled_back: bool = false,
    dirty_socket: bool = false,
    timeout_ms: i32 = 5000,
}

fn pg_async_tx_active(tx: const PgAsyncTxGuard&) -> bool {
    return tx.active && !tx.committed && !tx.rolled_back && tx.sock > 0;
}

fn pg_async_tx_is_dirty(tx: const PgAsyncTxGuard&) -> bool {
    return tx.dirty_socket;
}

async fn pg_async_tx_begin(c: PgAsyncConn&, timeout_ms: i32 = 5000) -> PgAsyncTxGuard {
    if c.sock <= 0 { return PgAsyncTxGuard { .. }; }
    var out: u8[>..] = [];
    if (await pg_exec_simple_async(c, "BEGIN", out, timeout_ms)) < 0 {
        return PgAsyncTxGuard { .. };
    }
    return PgAsyncTxGuard {
        sock: c.sock,
        active: true,
        committed: false,
        rolled_back: false,
        dirty_socket: false,
        timeout_ms: timeout_ms,
    };
}

async fn pg_async_tx_commit(tx: PgAsyncTxGuard&) -> bool {
    if !tx.active || tx.committed || tx.rolled_back || tx.sock <= 0 { return false; }
    tx.active = false;
    var conn = PgAsyncConn { sock: tx.sock };
    var out: u8[>..] = [];
    let rc = await pg_exec_simple_async(conn, "COMMIT", out, tx.timeout_ms);
    if rc >= 0 {
        tx.committed = true;
        return true;
    }
    // Commit failed: attempt immediate rollback so connection does not stay in aborted tx state.
    tx.rolled_back = true;
    var rb_out: u8[>..] = [];
    if (await pg_exec_simple_async(conn, "ROLLBACK", rb_out, tx.timeout_ms)) < 0 {
        tx.dirty_socket = true;
    }
    return false;
}

async fn pg_async_tx_rollback(tx: PgAsyncTxGuard&) -> bool {
    if !tx.active || tx.committed || tx.rolled_back || tx.sock <= 0 { return false; }
    tx.active = false;
    tx.rolled_back = true;
    var conn = PgAsyncConn { sock: tx.sock };
    var out: u8[>..] = [];
    if (await pg_exec_simple_async(conn, "ROLLBACK", out, tx.timeout_ms)) < 0 {
        tx.dirty_socket = true;
        return false;
    }
    return true;
}

// Cancel-safe RAII unwind: rolls back uncommitted transaction on scope exit or mid-await cancel,
// marking `dirty_socket` if the peer fails to confirm ROLLBACK so pooled sockets are evicted.
fn dispose(tx: PgAsyncTxGuard&) {
    if tx.active && !tx.committed && !tx.rolled_back && tx.sock > 0 {
        tx.active = false;
        tx.rolled_back = true;
        var out: u8[>..] = [];
        if pg_exec_simple(tx.sock, "ROLLBACK", out) < 0 {
            tx.dirty_socket = true;
        }
    }
}

// Propagate dirty rollback state to a `PgAsyncLease` before returning it to `PgAsyncPool`.
fn pg_async_lease_apply_tx(lease: PgAsyncLease&, tx: const PgAsyncTxGuard&) {
    if tx.dirty_socket || tx.active {
        lease.broken = true;
    }
}
