// KBoot ORM — 100% Pure-K Typed ORM, Query Builder, Drift-Checked Migrations,
// Transactional Outbox, Direct `extern "sqlite3"` Driver (WAL + Pure-K Statement LRU Cache),
// & Pure-K PostgreSQL v3 Wire Driver.

namespace kboot_orm;

import std;
import ffi;
import net;
import json;
import kboot_ddd;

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
}

// ---------------------------------------------------------------------------
// Pure-K Per-Connection Prepared-Statement LRU Cache
// ---------------------------------------------------------------------------

struct StmtCacheSlot {
    hash: u64 = 0,
    stmt: u64 = 0,
    lru: u64 = 0,
    in_use: bool = false,
    sql: u8[..511] = "",
}

struct SqliteConnSlot {
    active: bool = false,
    raw_db: u64 = 0,
    clock: u64 = 0,
    hits: i64 = 0,
    misses: i64 = 0,
    cache: StmtCacheSlot[64] = [StmtCacheSlot { .. }; 64],
}

var g_orm_pool: SqliteConnSlot[256] = [SqliteConnSlot { .. }; 256];
var g_orm_lock_mem: u64 = 0;

fn orm_lock_acquire() {
    if g_orm_lock_mem == 0 {
        g_orm_lock_mem = ffi::alloc(8);
        ffi::atomic_store_i64(g_orm_lock_mem, 0);
    }
    while !ffi::atomic_cas_i64(g_orm_lock_mem, 0, 1) {}
}

fn orm_lock_release() {
    if g_orm_lock_mem != 0 {
        ffi::atomic_store_i64(g_orm_lock_mem, 0);
    }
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
    if db_h == 0 || db_h > 256 { return 0; }
    let idx = (db_h - 1) as i64;
    if !g_orm_pool[idx].active { return 0; }
    return g_orm_pool[idx].raw_db;
}

fn sqlite_errmsg(db_h: u64, out: u8[>..]&) -> i32 {
    let raw = orm_raw_db(db_h);
    if raw == 0 { return 0; }
    let p = raw_sqlite3_errmsg(raw);
    if p == 0 { return 0; }
    let _ = ffi::cstr(p, out);
    return 1;
}

fn sqlite_open_raw(path: const u8[:], err_out: u8[>..]&) -> u64 {
    var cpath: u8[>..] = [];
    cpath.append(path);
    cpath.push(0);
    var raw: u64 = 0;
    let rc = raw_sqlite3_open_v2(cpath[0], raw, SQLITE_OPEN_READWRITE_CREATE, 0);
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
    let pragmas = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;\0";
    let _ = raw_sqlite3_exec(raw, pragmas[0], 0, 0, 0);

    orm_lock_acquire();
    var slot_idx: i64 = -1;
    for i in 256 {
        if !g_orm_pool[i].active {
            g_orm_pool[i] = SqliteConnSlot { active: true, raw_db: raw, .. };
            slot_idx = i;
            break;
        }
    }
    orm_lock_release();
    if slot_idx < 0 {
        let _ = raw_sqlite3_close_v2(raw);
        err_out.append("kboot_orm connection pool full (max 256)");
        return 0;
    }
    return (slot_idx + 1) as u64;
}

fn sqlite_close_raw(db_h: u64) {
    if db_h == 0 || db_h > 256 { return; }
    let idx = (db_h - 1) as i64;
    if !g_orm_pool[idx].active { return; }
    for i in 64 {
        let st = g_orm_pool[idx].cache[i].stmt;
        if st != 0 {
            let _ = raw_sqlite3_finalize(st);
            g_orm_pool[idx].cache[i].stmt = 0;
        }
    }
    let raw = g_orm_pool[idx].raw_db;
    orm_lock_acquire();
    g_orm_pool[idx] = SqliteConnSlot { .. };
    orm_lock_release();
    if raw != 0 {
        let _ = raw_sqlite3_close_v2(raw);
    }
}

fn sqlite_exec_busy_retry(raw: u64, csql: const u8[:]) -> i32 {
    var rc: i32 = SQLITE_BUSY;
    for attempt in 8 {
        rc = raw_sqlite3_exec(raw, csql[0], 0, 0, 0);
        if rc != SQLITE_BUSY && rc != SQLITE_LOCKED { return rc; }
        let _ = attempt;
    }
    return rc;
}

fn sqlite_exec_raw(db_h: u64, sql: const u8[:], err_out: u8[>..]&) -> i32 {
    let raw = orm_raw_db(db_h);
    if raw == 0 { err_out.append("database closed"); return 1; }
    var csql: u8[>..] = [];
    csql.append(sql);
    csql.push(0);
    let rc = sqlite_exec_busy_retry(raw, csql[..]);
    if rc != SQLITE_OK {
        let p = raw_sqlite3_errmsg(raw);
        if p != 0 { let _ = ffi::cstr(p, err_out); }
    }
    return rc;
}

fn sqlite_prepare_fast(db_h: u64, sql: const u8[:]) -> u64 {
    if db_h == 0 || db_h > 256 || sql.len == 0 { return 0; }
    let idx = (db_h - 1) as i64;
    if !g_orm_pool[idx].active { return 0; }
    let raw = g_orm_pool[idx].raw_db;
    let can_cache = sql.len <= 511;
    if can_cache {
        let h = sql_fnv1a(sql);
        for i in 64 {
            if !g_orm_pool[idx].cache[i].in_use &&
               g_orm_pool[idx].cache[i].stmt != 0 &&
               g_orm_pool[idx].cache[i].hash == h &&
               g_orm_pool[idx].cache[i].sql[..] == sql {
                g_orm_pool[idx].clock += 1;
                g_orm_pool[idx].cache[i].lru = g_orm_pool[idx].clock;
                g_orm_pool[idx].cache[i].in_use = true;
                g_orm_pool[idx].hits += 1;
                return g_orm_pool[idx].cache[i].stmt;
            }
        }
    }
    var csql: u8[>..] = [];
    csql.append(sql);
    csql.push(0);
    var st: u64 = 0;
    let rc = raw_sqlite3_prepare_v2(raw, csql[0], sql.len as! i32, st, 0);
    if rc != SQLITE_OK || st == 0 { return 0; }
    g_orm_pool[idx].misses += 1;
    if can_cache {
        var evict: i64 = -1;
        var oldest: u64 = 0xFFFFFFFFFFFFFFFF;
        for i in 64 {
            if g_orm_pool[idx].cache[i].stmt == 0 {
                evict = i;
                break;
            }
            if !g_orm_pool[idx].cache[i].in_use && g_orm_pool[idx].cache[i].lru < oldest {
                oldest = g_orm_pool[idx].cache[i].lru;
                evict = i;
            }
        }
        if evict >= 0 {
            if g_orm_pool[idx].cache[evict].stmt != 0 {
                let _ = raw_sqlite3_finalize(g_orm_pool[idx].cache[evict].stmt);
            }
            g_orm_pool[idx].clock += 1;
            g_orm_pool[idx].cache[evict] = StmtCacheSlot {
                hash: sql_fnv1a(sql),
                stmt: st,
                lru: g_orm_pool[idx].clock,
                in_use: true,
                sql: kboot_ddd::clip(sql, 511),
            };
        }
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
    if val.len == 0 {
        let empty = "\0";
        return raw_sqlite3_bind_text(stmt, idx, ffi::slice_ptr(empty), 0, SQLITE_TRANSIENT);
    }
    return raw_sqlite3_bind_text(stmt, idx, ffi::slice_ptr(val), val.len as! i32, SQLITE_TRANSIENT);
}

fn sqlite_bind_int(stmt: u64, idx: i32, val: i64) -> i32 {
    if stmt == 0 { return 1; }
    return raw_sqlite3_bind_int64(stmt, idx, val);
}

fn sqlite_bind_real(stmt: u64, idx: i32, val: f64) -> i32 {
    if stmt == 0 { return 1; }
    return raw_sqlite3_bind_double(stmt, idx, val);
}

fn sqlite_bind_null(stmt: u64, idx: i32) -> i32 {
    if stmt == 0 { return 1; }
    return raw_sqlite3_bind_null(stmt, idx);
}

fn sqlite_step(stmt: u64) -> i32 {
    if stmt == 0 { return 1; }
    return raw_sqlite3_step(stmt);
}

fn sqlite_col_count(stmt: u64) -> i32 {
    if stmt == 0 { return 0; }
    return raw_sqlite3_column_count(stmt);
}

fn sqlite_col_type(stmt: u64, col: i32) -> i32 {
    if stmt == 0 { return SQLITE_TYPE_NULL; }
    return raw_sqlite3_column_type(stmt, col);
}

fn sqlite_col_int(stmt: u64, col: i32) -> i64 {
    if stmt == 0 { return 0; }
    return raw_sqlite3_column_int64(stmt, col);
}

fn sqlite_col_real(stmt: u64, col: i32) -> f64 {
    if stmt == 0 { return 0.0; }
    return raw_sqlite3_column_double(stmt, col);
}

fn sqlite_col_text(stmt: u64, col: i32, out: u8[>..]&) -> i32 {
    if stmt == 0 { return 0; }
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
    let p = raw_sqlite3_column_name(stmt, col);
    if p == 0 { return 0; }
    let _ = ffi::cstr(p, out);
    return 1;
}

fn sqlite_reset(stmt: u64) -> i32 {
    if stmt == 0 { return 1; }
    let _ = raw_sqlite3_clear_bindings(stmt);
    return raw_sqlite3_reset(stmt);
}

fn sqlite_finalize(stmt: u64) {
    if stmt == 0 { return; }
    let raw = raw_sqlite3_db_handle(stmt);
    if raw != 0 {
        for d in 256 {
            if g_orm_pool[d].active && g_orm_pool[d].raw_db == raw {
                for i in 64 {
                    if g_orm_pool[d].cache[i].stmt == stmt {
                        let _ = raw_sqlite3_reset(stmt);
                        let _ = raw_sqlite3_clear_bindings(stmt);
                        g_orm_pool[d].cache[i].in_use = false;
                        return;
                    }
                }
                break;
            }
        }
    }
    let _ = raw_sqlite3_finalize(stmt);
}

fn sqlite_changes(db_h: u64) -> i64 {
    let raw = orm_raw_db(db_h);
    if raw == 0 { return 0; }
    return raw_sqlite3_changes(raw);
}

fn sqlite_cache_hits(db_h: u64) -> i64 {
    if db_h == 0 || db_h > 256 { return 0; }
    return g_orm_pool[(db_h - 1) as i64].hits;
}

fn sqlite_cache_misses(db_h: u64) -> i64 {
    if db_h == 0 || db_h > 256 { return 0; }
    return g_orm_pool[(db_h - 1) as i64].misses;
}

fn sqlite_row_json(stmt: u64, out: u8[>..]&) {
    let ncols = raw_sqlite3_column_count(stmt);
    out.push('{');
    var name_buf: u8[>..] = [];
    var txt_buf: u8[>..] = [];
    for c in ncols {
        if c > 0 { out.push(','); }
        name_buf.clear();
        let np = raw_sqlite3_column_name(stmt, c);
        if np != 0 { let _ = ffi::cstr(np, name_buf); }
        json::format_string(out, name_buf[..]);
        out.push(':');
        let ct = raw_sqlite3_column_type(stmt, c);
        if ct == SQLITE_TYPE_INT {
            json::format_int(out, raw_sqlite3_column_int64(stmt, c));
        } else if ct == SQLITE_TYPE_FLOAT {
            format(out, raw_sqlite3_column_double(stmt, c));
        } else if ct == SQLITE_TYPE_NULL {
            out.append("null");
        } else {
            txt_buf.clear();
            let tp = raw_sqlite3_column_text(stmt, c);
            let tn = raw_sqlite3_column_bytes(stmt, c);
            if tp != 0 && tn > 0 { let _ = ffi::bytes(tp, tn, txt_buf); }
            json::format_string(out, txt_buf[..]);
        }
    }
    out.push('}');
}

fn sqlite_rows_json(stmt: u64, out: u8[>..]&) -> i64 {
    out.push('[');
    var cnt: i64 = 0;
    loop {
        let rc = raw_sqlite3_step(stmt);
        if rc == SQLITE_ROW {
            if cnt > 0 { out.push(','); }
            sqlite_row_json(stmt, out);
            cnt += 1;
        } else {
            break;
        }
    }
    out.push(']');
    return cnt;
}

fn sqlite_query_text_i64(db_h: u64, sql: const u8[:], id_param: i64, col_idx: i32, out: u8[>..]&) -> i32 {
    let st = sqlite_prepare_fast(db_h, sql);
    if st == 0 { return 0; }
    defer sqlite_finalize(st);
    let _ = raw_sqlite3_bind_int64(st, 1, id_param);
    if raw_sqlite3_step(st) != SQLITE_ROW { return 0; }
    return sqlite_col_text(st, col_idx, out);
}

fn sqlite_query_row_json_i64(db_h: u64, sql: const u8[:], id_param: i64, out: u8[>..]&) -> i32 {
    let st = sqlite_prepare_fast(db_h, sql);
    if st == 0 { return 0; }
    defer sqlite_finalize(st);
    let _ = raw_sqlite3_bind_int64(st, 1, id_param);
    if raw_sqlite3_step(st) != SQLITE_ROW { return 0; }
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
    return if raw_sqlite3_step(st) == SQLITE_DONE { 0 } else { 1 };
}

fn sqlite_cache_get_fast(db_h: u64, key: const u8[:], now_ms: i64, val_out: u8[>..]&) -> i32 {
    let st = sqlite_prepare_fast(db_h,
        "SELECT value FROM _kboot_cache WHERE key = ? AND (expires_at_ms = 0 OR expires_at_ms > ?) LIMIT 1");
    if st == 0 { return 0; }
    defer sqlite_finalize(st);
    let _ = sqlite_bind_text(st, 1, key);
    let _ = sqlite_bind_int(st, 2, now_ms);
    if raw_sqlite3_step(st) != SQLITE_ROW { return 0; }
    return sqlite_col_text(st, 0, val_out);
}

fn sqlite_lock_acquire_fast(db_h: u64, name: const u8[:], tok: const u8[:], exp_ms: i64, now_ms: i64) -> i64 {
    let raw = orm_raw_db(db_h);
    if raw == 0 { return -1; }
    let beg = "BEGIN IMMEDIATE;\0";
    let com = "COMMIT;\0";
    let rbk = "ROLLBACK;\0";
    if raw_sqlite3_exec(raw, beg[0], 0, 0, 0) != SQLITE_OK { return -1; }

    let sel = sqlite_prepare_fast(db_h, "SELECT lease_epoch, expires_at_ms FROM _kboot_locks WHERE name = ? LIMIT 1");
    if sel == 0 { let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0); return -1; }
    let _ = sqlite_bind_text(sel, 1, name);
    let rc = raw_sqlite3_step(sel);
    var exists = false;
    var cur_ep: i64 = 0;
    var cur_exp: i64 = 0;
    if rc == SQLITE_ROW {
        exists = true;
        cur_ep = raw_sqlite3_column_int64(sel, 0);
        cur_exp = raw_sqlite3_column_int64(sel, 1);
    }
    sqlite_finalize(sel);

    if !exists {
        let ins = sqlite_prepare_fast(db_h,
            "INSERT INTO _kboot_locks (name, owner_token, lease_epoch, expires_at_ms) VALUES (?, ?, 1, ?)");
        if ins == 0 { let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0); return -1; }
        let _ = sqlite_bind_text(ins, 1, name);
        let _ = sqlite_bind_text(ins, 2, tok);
        let _ = sqlite_bind_int(ins, 3, exp_ms);
        let irc = raw_sqlite3_step(ins);
        sqlite_finalize(ins);
        if irc != SQLITE_DONE { let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0); return -1; }
        let _ = raw_sqlite3_exec(raw, com[0], 0, 0, 0);
        return 1;
    }

    if cur_exp > now_ms {
        let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0);
        return 0;
    }

    let next_ep = cur_ep + 1;
    let upd = sqlite_prepare_fast(db_h,
        "UPDATE _kboot_locks SET owner_token = ?, lease_epoch = ?, expires_at_ms = ? WHERE name = ? AND lease_epoch = ? AND expires_at_ms <= ?");
    if upd == 0 { let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0); return -1; }
    let _ = sqlite_bind_text(upd, 1, tok);
    let _ = sqlite_bind_int(upd, 2, next_ep);
    let _ = sqlite_bind_int(upd, 3, exp_ms);
    let _ = sqlite_bind_text(upd, 4, name);
    let _ = sqlite_bind_int(upd, 5, cur_ep);
    let _ = sqlite_bind_int(upd, 6, now_ms);
    let _ = raw_sqlite3_step(upd);
    sqlite_finalize(upd);
    let chg = raw_sqlite3_changes(raw);
    if chg > 0 {
        let _ = raw_sqlite3_exec(raw, com[0], 0, 0, 0);
        return next_ep;
    }
    let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0);
    return 0;
}

fn sqlite_lock_release_fast(db_h: u64, name: const u8[:], tok: const u8[:], epoch: i64) -> i32 {
    let raw = orm_raw_db(db_h);
    if raw == 0 { return 0; }
    let upd = sqlite_prepare_fast(db_h,
        "UPDATE _kboot_locks SET owner_token = '', expires_at_ms = 0 WHERE name = ? AND owner_token = ? AND lease_epoch = ?");
    if upd == 0 { return 0; }
    let _ = sqlite_bind_text(upd, 1, name);
    let _ = sqlite_bind_text(upd, 2, tok);
    let _ = sqlite_bind_int(upd, 3, epoch);
    let _ = raw_sqlite3_step(upd);
    sqlite_finalize(upd);
    return if raw_sqlite3_changes(raw) > 0 { 1 } else { 0 };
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
    return if raw_sqlite3_step(ins) == SQLITE_DONE { 0 } else { 1 };
}

fn sqlite_job_claim_fast(db_h: u64, queue: const u8[:], now_ms: i64, lease_ms: i64,
                         meta_out: i64[3]&, id_out: u8[>..]&, name_out: u8[>..]&,
                         pay_out: u8[>..]&, bat_out: u8[>..]&, chn_out: u8[>..]&) -> i32 {
    let raw = orm_raw_db(db_h);
    if raw == 0 { return -1; }
    let beg = "BEGIN IMMEDIATE;\0";
    let com = "COMMIT;\0";
    let rbk = "ROLLBACK;\0";
    if raw_sqlite3_exec(raw, beg[0], 0, 0, 0) != SQLITE_OK { return -1; }

    let sel = sqlite_prepare_fast(db_h,
        "SELECT id, job_name, payload_json, attempts, max_retries, lease_epoch, batch_id, chain_next_id FROM _kboot_jobs WHERE queue = ? AND status = 'pending' AND available_at_ms <= ? ORDER BY available_at_ms ASC, created_at_ms ASC LIMIT 1");
    if sel == 0 { let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0); return -1; }
    let _ = sqlite_bind_text(sel, 1, queue);
    let _ = sqlite_bind_int(sel, 2, now_ms);
    if raw_sqlite3_step(sel) != SQLITE_ROW {
        sqlite_finalize(sel);
        let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0);
        return 0;
    }
    id_out.clear(); name_out.clear(); pay_out.clear(); bat_out.clear(); chn_out.clear();
    let _ = sqlite_col_text(sel, 0, id_out);
    let _ = sqlite_col_text(sel, 1, name_out);
    let _ = sqlite_col_text(sel, 2, pay_out);
    let att = raw_sqlite3_column_int64(sel, 3);
    let max_r = raw_sqlite3_column_int64(sel, 4);
    let cur_ep = raw_sqlite3_column_int64(sel, 5);
    let _ = sqlite_col_text(sel, 6, bat_out);
    let _ = sqlite_col_text(sel, 7, chn_out);
    sqlite_finalize(sel);

    let next_ep = cur_ep + 1;
    let next_att = att + 1;
    let lease_exp = now_ms + lease_ms;
    let upd = sqlite_prepare_fast(db_h,
        "UPDATE _kboot_jobs SET status = 'running', attempts = ?, lease_epoch = ?, reserved_at_ms = ?, lease_expires_at_ms = ? WHERE id = ? AND status = 'pending' AND lease_epoch = ?");
    if upd == 0 { let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0); return -1; }
    let _ = sqlite_bind_int(upd, 1, next_att);
    let _ = sqlite_bind_int(upd, 2, next_ep);
    let _ = sqlite_bind_int(upd, 3, now_ms);
    let _ = sqlite_bind_int(upd, 4, lease_exp);
    let _ = sqlite_bind_text(upd, 5, id_out[..]);
    let _ = sqlite_bind_int(upd, 6, cur_ep);
    let _ = raw_sqlite3_step(upd);
    sqlite_finalize(upd);

    if raw_sqlite3_changes(raw) > 0 {
        let _ = raw_sqlite3_exec(raw, com[0], 0, 0, 0);
        meta_out[0] = next_att;
        meta_out[1] = max_r;
        meta_out[2] = next_ep;
        return 1;
    }
    let _ = raw_sqlite3_exec(raw, rbk[0], 0, 0, 0);
    return 0;
}

fn sqlite_job_complete_fast(db_h: u64, id: const u8[:], lease_epoch: i64, now_ms: i64) -> i32 {
    let raw = orm_raw_db(db_h);
    if raw == 0 { return 0; }
    let upd = sqlite_prepare_fast(db_h,
        "UPDATE _kboot_jobs SET status = 'completed', completed_at_ms = ?, lease_expires_at_ms = 0 WHERE id = ? AND status = 'running' AND lease_epoch = ?");
    if upd == 0 { return 0; }
    let _ = sqlite_bind_int(upd, 1, now_ms);
    let _ = sqlite_bind_text(upd, 2, id);
    let _ = sqlite_bind_int(upd, 3, lease_epoch);
    let _ = raw_sqlite3_step(upd);
    sqlite_finalize(upd);
    return if raw_sqlite3_changes(raw) > 0 { 1 } else { 0 };
}

// ---------------------------------------------------------------------------
// High-Level Database Handle & Transactions
// ---------------------------------------------------------------------------

struct Db {
    handle: u64 = 0,
    driver: u8[..15] = "sqlite",
}

fn db_open_sqlite(path: const u8[:]) -> Db, kboot_ddd::DomainError {
    var err: u8[>..] = [];
    let h = sqlite_open_raw(path, err);
    if h == 0 {
        return Db { .. }, kboot_ddd::err_infra("db_open_failed", err[..]);
    }
    return Db { handle: h, driver: "sqlite" }, kboot_ddd::ok_err();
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

fn db_begin(db: const Db&) -> kboot_ddd::DomainError { return db_exec(db, "BEGIN IMMEDIATE;"); }
fn db_commit(db: const Db&) -> kboot_ddd::DomainError { return db_exec(db, "COMMIT;"); }
fn db_rollback(db: const Db&) -> kboot_ddd::DomainError { return db_exec(db, "ROLLBACK;"); }

// Enterprise SQL identifier validator (strict [A-Za-z_][A-Za-z0-9_]*, blocks SQL injection in DDL/Savepoints).
fn is_safe_sql_ident(name: const u8[:]) -> bool {
    if name.len == 0 || name.len > 63 { return false; }
    let c0 = name[0];
    let ok0 = (c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || c0 == '_';
    if !ok0 { return false; }
    for c in name {
        let ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
        if !ok { return false; }
    }
    return true;
}

// Nested ACID transactions via SQLite Savepoints.
fn db_savepoint(db: const Db&, name: const u8[:]) -> kboot_ddd::DomainError {
    if !is_safe_sql_ident(name) { return kboot_ddd::err_validation("savepoint", "invalid SQL savepoint identifier"); }
    var sql: u8[>..] = [];
    format(sql, "SAVEPOINT ", name, ";");
    return db_exec(db, sql[..]);
}

fn db_release_savepoint(db: const Db&, name: const u8[:]) -> kboot_ddd::DomainError {
    if !is_safe_sql_ident(name) { return kboot_ddd::err_validation("savepoint", "invalid SQL savepoint identifier"); }
    var sql: u8[>..] = [];
    format(sql, "RELEASE SAVEPOINT ", name, ";");
    return db_exec(db, sql[..]);
}

fn db_rollback_to(db: const Db&, name: const u8[:]) -> kboot_ddd::DomainError {
    if !is_safe_sql_ident(name) { return kboot_ddd::err_validation("savepoint", "invalid SQL savepoint identifier"); }
    var sql: u8[>..] = [];
    format(sql, "ROLLBACK TO SAVEPOINT ", name, ";");
    return db_exec(db, sql[..]);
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
    kboot_ddd::aggregate_mark_persisted(meta);
    return kboot_ddd::ok_err();
}

// Execute a SELECT statement and serialize all rows as a JSON array.
fn query_json_array(stmt: u64, out: u8[>..]&) -> i64 {
    out.push('[');
    var count: i64 = 0;
    loop {
        let rc = sqlite_step(stmt);
        if rc == SQLITE_ROW {
            if count > 0 { out.push(','); }
            row_to_json(stmt, out);
            count += 1;
        } else {
            break;
        }
    }
    out.push(']');
    return count;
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
    wheres: WhereClause[>..<] = [],
    binds_off: i64[>..<] = [],
    binds_len: i64[>..<] = [],
    binds_arena: u8[>..] = [],
}

fn qb_from(qb: QueryBuilder&, table: const u8[:]) {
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
    qb.columns = kboot_ddd::clip(cols, 255);
}

fn qb_where(qb: QueryBuilder&, col: const u8[:], op: const u8[:], val: const u8[:]) {
    let idx = qb.binds_off.len;
    qb.binds_off.push(qb.binds_arena.len);
    qb.binds_len.push(val.len);
    qb.binds_arena.append(val);
    qb.wheres.push(WhereClause {
        column: kboot_ddd::clip(col, 63),
        op: kboot_ddd::clip(op, 15),
        param_idx: idx,
        param_count: 1,
        is_int: false,
        int_val: 0,
    });
}

fn qb_where_int(qb: QueryBuilder&, col: const u8[:], op: const u8[:], val: i64) {
    qb.wheres.push(WhereClause {
        column: kboot_ddd::clip(col, 63),
        op: kboot_ddd::clip(op, 15),
        param_idx: -1,
        param_count: 1,
        is_int: true,
        int_val: val,
    });
}

// Parameterized `col IN (?, ?, ...)` clause from comma-separated values.
fn qb_where_in(qb: QueryBuilder&, col: const u8[:], csv_vals: const u8[:]) {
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
    if count == 0 { return; }
    qb.wheres.push(WhereClause {
        column: kboot_ddd::clip(col, 63),
        op: "IN",
        param_idx: start_idx,
        param_count: count,
        is_int: false,
        int_val: 0,
    });
}

fn qb_order_by(qb: QueryBuilder&, col: const u8[:], desc: bool) {
    qb.order_col = kboot_ddd::clip(col, 63);
    qb.order_desc = desc;
}

fn qb_limit(qb: QueryBuilder&, n: i64) { qb.limit_val = n; }
fn qb_offset(qb: QueryBuilder&, n: i64) { qb.offset_val = n; }

fn qb_append_where_sql(qb: const QueryBuilder&, sql_out: u8[>..]&) {
    if qb.wheres.len == 0 { return; }
    sql_out.append(" WHERE ");
    for i in qb.wheres.len {
        if i > 0 { sql_out.append(" AND "); }
        let w = qb.wheres[i];
        if w.op[..] == "IN" {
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
    format(sql_out, "SELECT ", qb.columns[..], " FROM ", qb.table[..]);
    qb_append_where_sql(qb, sql_out);
    if qb.order_col.len > 0 {
        format(sql_out, " ORDER BY ", qb.order_col[..], if qb.order_desc { " DESC" } else { " ASC" });
    }
    if qb.limit_val >= 0 { format(sql_out, " LIMIT ", qb.limit_val); }
    if qb.offset_val >= 0 { format(sql_out, " OFFSET ", qb.offset_val); }
}

fn qb_exec_json(db: const Db&, qb: const QueryBuilder&, json_out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    var sql: u8[>..] = [];
    qb_build_select(qb, sql);
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return 0, err; }
    defer sqlite_finalize(stmt);
    qb_bind_all(stmt, qb);
    let count = query_json_array(stmt, json_out);
    return count, kboot_ddd::ok_err();
}

fn qb_count(db: const Db&, qb: const QueryBuilder&) -> i64, kboot_ddd::DomainError {
    var sql: u8[>..] = [];
    format(sql, "SELECT COUNT(*) FROM ", qb.table[..]);
    qb_append_where_sql(qb, sql);
    let stmt, err = db_prepare(db, sql[..]);
    if kboot_ddd::is_err(err) { return 0, err; }
    defer sqlite_finalize(stmt);
    qb_bind_all(stmt, qb);
    if sqlite_step(stmt) == SQLITE_ROW {
        return sqlite_col_int(stmt, 0), kboot_ddd::ok_err();
    }
    return 0, kboot_ddd::ok_err();
}

fn qb_first_json(db: const Db&, qb: const QueryBuilder&, json_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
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
    if sqlite_step(stmt) == SQLITE_ROW {
        row_to_json(stmt, json_out);
        return true, kboot_ddd::ok_err();
    }
    return false, kboot_ddd::ok_err();
}

fn qb_delete(db: const Db&, qb: const QueryBuilder&) -> i64, kboot_ddd::DomainError {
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
    qb.limit_val = pp;
    qb.offset_val = (p - 1) * pp;

    json_out.append("{\"data\":");
    let count, eq = qb_exec_json(db, qb, json_out);
    if kboot_ddd::is_err(eq) { return 0, eq; }
    format(json_out, ",\"meta\":{\"total\":", total, ",\"page\":", p, ",\"per_page\":", pp, ",\"last_page\":", last_page, "}}");
    return count, kboot_ddd::ok_err();
}

// ---------------------------------------------------------------------------
// Versioned Schema Migration Runner & DDD Transactional Outbox Persistence
// ---------------------------------------------------------------------------

fn init_framework_tables(db: const Db&) -> kboot_ddd::DomainError {
    let e1 = db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_migrations (
            version TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            applied_at_ms INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS _kboot_outbox (
            event_id TEXT PRIMARY KEY,
            event_type TEXT NOT NULL,
            aggregate_type TEXT NOT NULL,
            aggregate_id TEXT NOT NULL,
            aggregate_version INTEGER NOT NULL,
            correlation_id TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            attempts INTEGER NOT NULL DEFAULT 0,
            lease_epoch INTEGER NOT NULL DEFAULT 0,
            lease_expires_at_ms INTEGER NOT NULL DEFAULT 0,
            available_at_ms INTEGER NOT NULL DEFAULT 0,
            created_at_ms INTEGER NOT NULL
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

// Run a versioned migration idempotently inside a transaction. Returns true if newly applied.
fn run_migration(db: const Db&, version: const u8[:], name: const u8[:], sql: const u8[:]) -> bool, kboot_ddd::DomainError {
    let e0 = init_framework_tables(db);
    if kboot_ddd::is_err(e0) { return false, e0; }
    if migration_applied(db, version) { return false, kboot_ddd::ok_err(); }

    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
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
    let e0 = init_framework_tables(db);
    if kboot_ddd::is_err(e0) { return false, e0; }
    let e_tbl = db_exec(db, """
        CREATE TABLE IF NOT EXISTS _kboot_migration_checksums (
            version TEXT PRIMARY KEY,
            checksum TEXT NOT NULL
        );
        """);
    if kboot_ddd::is_err(e_tbl) { return false, e_tbl; }

    if migration_applied(db, version) {
        let sel, es = db_prepare(db, "SELECT checksum FROM _kboot_migration_checksums WHERE version = ? LIMIT 1");
        if !kboot_ddd::is_err(es) {
            defer sqlite_finalize(sel);
            let _ = sqlite_bind_text(sel, 1, version);
            if sqlite_step(sel) == SQLITE_ROW {
                var recorded: u8[>..] = [];
                let _ = sqlite_col_text(sel, 0, recorded);
                if recorded[..] != checksum {
                    return false, kboot_ddd::err_invariant("migration_checksum_drift",
                        "applied migration checksum changed; refuse to boot with drifted schema");
                }
            }
        }
        return false, kboot_ddd::ok_err();
    }
    let applied, em = run_migration(db, version, name, sql);
    if kboot_ddd::is_err(em) { return false, em; }
    let ins, ei = db_prepare(db,
        "INSERT OR REPLACE INTO _kboot_migration_checksums (version, checksum) VALUES (?, ?)");
    if kboot_ddd::is_err(ei) { return applied, ei; }
    let _ = sqlite_bind_text(ins, 1, version);
    let _ = sqlite_bind_text(ins, 2, checksum);
    let _ = sqlite_step(ins);
    sqlite_finalize(ins);
    return applied, kboot_ddd::ok_err();
}

// Roll back an applied versioned migration atomically using `down_sql`. Returns true if rolled back.
fn rollback_migration(db: const Db&, version: const u8[:], down_sql: const u8[:]) -> bool, kboot_ddd::DomainError {
    if !migration_applied(db, version) { return false, kboot_ddd::ok_err(); }
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }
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
    let ec = db_commit(db);
    return !kboot_ddd::is_err(ec), ec;
}

fn list_migrations_json(db: const Db&, out: u8[>..]&) -> i64, kboot_ddd::DomainError {
    let stmt, err = db_prepare(db, "SELECT version, name, applied_at_ms FROM _kboot_migrations ORDER BY version ASC");
    if kboot_ddd::is_err(err) { return 0, err; }
    defer sqlite_finalize(stmt);
    return query_json_array(stmt, out), kboot_ddd::ok_err();
}

// Persist all domain events staged in a DDD UnitOfWork into _kboot_outbox inside the current transaction.
fn flush_uow_outbox(db: const Db&, uow: const kboot_ddd::UnitOfWork&) -> i64, kboot_ddd::DomainError {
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
        let _ = sqlite_bind_text(stmt, 1, r.event_id[..]);
        let _ = sqlite_bind_text(stmt, 2, r.event_type[..]);
        let _ = sqlite_bind_text(stmt, 3, r.aggregate_type[..]);
        let _ = sqlite_bind_text(stmt, 4, r.aggregate_id[..]);
        let _ = sqlite_bind_int(stmt, 5, r.aggregate_version);
        let _ = sqlite_bind_text(stmt, 6, r.correlation_id[..]);
        let _ = sqlite_bind_text(stmt, 7, payload);
        let _ = sqlite_bind_int(stmt, 8, r.occurred_at_ms);
        if sqlite_step(stmt) != SQLITE_DONE {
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
fn outbox_reclaim_expired(db: const Db&, now_ms: i64) -> i64, kboot_ddd::DomainError {
    let stmt, err = db_prepare(db, """
        UPDATE _kboot_outbox
        SET status = 'pending', lease_expires_at_ms = 0
        WHERE status = 'publishing' AND lease_expires_at_ms > 0 AND lease_expires_at_ms <= ?
        """);
    if kboot_ddd::is_err(err) { return 0, err; }
    let _ = sqlite_bind_int(stmt, 1, now_ms);
    let rc = sqlite_step(stmt);
    sqlite_finalize(stmt);
    if rc != SQLITE_DONE {
        return 0, kboot_ddd::err_infra("outbox_reclaim_failed", "failed reclaiming expired outbox leases");
    }
    return sqlite_changes(db.handle), kboot_ddd::ok_err();
}

// Atomically claim the next due pending outbox event with a monotonic lease_epoch fence.
fn outbox_claim_next(db: const Db&, now_ms: i64, lease_ms: i64,
                     out_ev: ClaimedOutboxEvent&, payload_out: u8[>..]&) -> bool, kboot_ddd::DomainError {
    let eb = db_begin(db);
    if kboot_ddd::is_err(eb) { return false, eb; }

    let sel, es = db_prepare(db, """
        SELECT event_id, event_type, aggregate_type, aggregate_id, aggregate_version,
               correlation_id, payload_json, attempts, lease_epoch
        FROM _kboot_outbox
        WHERE status = 'pending' AND available_at_ms <= ?
        ORDER BY created_at_ms ASC, event_id ASC
        LIMIT 1
        """);
    if kboot_ddd::is_err(es) {
        let _ = db_rollback(db);
        return false, es;
    }
    let _ = sqlite_bind_int(sel, 1, now_ms);
    if sqlite_step(sel) != SQLITE_ROW {
        sqlite_finalize(sel);
        let _ = db_rollback(db);
        return false, kboot_ddd::ok_err();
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
    let _ = sqlite_bind_int(upd, 3, now_ms + lease_ms);
    let _ = sqlite_bind_text(upd, 4, eid[..]);
    let _ = sqlite_bind_int(upd, 5, cur_epoch);
    let _ = sqlite_step(upd);
    sqlite_finalize(upd);

    let changed = sqlite_changes(db.handle);
    let ec = db_commit(db);
    if kboot_ddd::is_err(ec) || changed == 0 {
        return false, ec;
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
    let dead = ev.attempts >= max_attempts;
    let next_status = if dead { "dead_letter" } else { "pending" };
    let next_avail = if dead { 0 } else { now_ms + backoff_ms };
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
// Pure-K PostgreSQL Wire Protocol v3 Driver (Startup + Auth + Simple Query)
// ---------------------------------------------------------------------------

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

fn pg_build_startup(user: const u8[:], database: const u8[:], out: u8[>..]&) -> bool {
    if user.len == 0 || database.len == 0 { return false; }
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

// Parse a PostgreSQL backend frame stream; returns 1 when ReadyForQuery ('Z') is reached, 0 if incomplete, -1 on ErrorResponse ('E').
fn pg_check_ready(buf: const u8[:]) -> i32 {
    var pos: i64 = 0;
    while pos + 5 <= buf.len {
        let tag = buf[pos];
        let flen = pg_read_be32(buf, pos + 1);
        if flen < 4 { return -1; }
        if pos + 1 + flen > buf.len { return 0; }
        if tag == 'E' { return -1; }
        if tag == 'Z' { return 1; }
        pos += 1 + flen;
    }
    return 0;
}

fn pg_connect(host: const u8[:], port: i32, user: const u8[:], password: const u8[:], database: const u8[:], timeout_ms: i32) -> i64 {
    let sock = net::connect_tcp(host, port, timeout_ms);
    if sock <= 0 { return -1; }
    let _ = net::set_timeout(sock, timeout_ms, timeout_ms);
    var msg: u8[>..] = [];
    if !pg_build_startup(user, database, msg) || !net::write_all(sock, msg[..]) {
        net::close(sock);
        return -1;
    }
    var buf: u8[>..] = [];
    loop {
        let n = net::read(sock, buf, 4096);
        if n <= 0 { net::close(sock); return -1; }
        // Check for cleartext password challenge (tag='R', len=8, auth_code=3)
        if buf.len >= 9 && buf[0] == 'R' && pg_read_be32(buf, 5) == 3 {
            var pw: u8[>..] = [];
            pg_build_password(password, pw);
            if !net::write_all(sock, pw[..]) { net::close(sock); return -1; }
            buf.clear();
            continue;
        }
        let st = pg_check_ready(buf[..]);
        if st == 1 { return sock; }
        if st < 0 { net::close(sock); return -1; }
    }
    return -1;
}

// Execute a PostgreSQL v3 Simple Query over an authenticated socket and collect DataRow frames into JSON.
fn pg_exec_simple(sock: i64, sql: const u8[:], rows_json_out: u8[>..]&) -> i64 {
    if sock <= 0 { return -1; }
    var msg: u8[>..] = [];
    pg_build_query(sql, msg);
    if !net::write_all(sock, msg[..]) { return -1; }

    var buf: u8[>..] = [];
    loop {
        let n = net::read(sock, buf, 16384);
        if n <= 0 { return -1; }
        let st = pg_check_ready(buf[..]);
        if st < 0 { return -1; }
        if st == 1 { break; }
    }

    // Parse RowDescription ('T') column names and DataRow ('D') column values into JSON array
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
                p += nul + 1 + 18; // skip 18 bytes of OID/type metadata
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
                // PostgreSQL -1 length = 0xFFFFFFFF -> SQL NULL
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
    if or_replace {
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
    if sqlite_step(stmt) != SQLITE_ROW {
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
    let _ = sqlite_step(stmt);
    sqlite_finalize(stmt);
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
fn stmt_read_val(stmt: u64, col: i32, target: u8[>..]&) {
    target.clear();
    stmt_text(stmt, col, target);
}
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
    if sqlite_step(stmt) != SQLITE_ROW {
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
    const for <PN, PA, PM> in decorated<PrimaryKey, T> {
        stmt_bind_val(stmt, bidx, model.PA);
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
            expires_at_ms INTEGER NOT NULL
        ) WITHOUT ROWID;

        CREATE TABLE IF NOT EXISTS _kboot_locks (
            name TEXT PRIMARY KEY,
            owner_token TEXT NOT NULL,
            lease_epoch INTEGER NOT NULL DEFAULT 1,
            expires_at_ms INTEGER NOT NULL
        ) WITHOUT ROWID;
        """);
}

fn cache_put(db: const Db&, key: const u8[:], value: const u8[:], ttl_ms: i64, now_ms: i64) -> kboot_ddd::DomainError {
    let exp = if ttl_ms > 0 { now_ms + ttl_ms } else { 0 };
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
    let _ = sqlite_step(stmt);
    sqlite_finalize(stmt);
    return sqlite_changes(db.handle) > 0;
}

fn cache_prune_expired(db: const Db&, now_ms: i64) -> i64 {
    let stmt, err = db_prepare(db, "DELETE FROM _kboot_cache WHERE expires_at_ms > 0 AND expires_at_ms <= ?");
    if kboot_ddd::is_err(err) { return 0; }
    let _ = sqlite_bind_int(stmt, 1, now_ms);
    let _ = sqlite_step(stmt);
    sqlite_finalize(stmt);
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
    if ttl_ms <= 0 {
        return false, kboot_ddd::err_validation("ttl_ms", "lock TTL must be positive");
    }
    let tok = kboot_ddd::fast_trace_id_trc();
    let exp = now_ms + ttl_ms;
    let epoch = sqlite_lock_acquire_fast(db.handle, name, tok[..], exp, now_ms);
    if epoch < 0 {
        return false, kboot_ddd::err_infra("lock_acquire_failed", "failed acquiring distributed lock");
    }
    if epoch == 0 { return false, kboot_ddd::ok_err(); }
    lock_out = DistributedLock {
        name: kboot_ddd::clip(name, 127),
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
    let new_exp = now_ms + ttl_ms;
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
    let _ = sqlite_step(upd);
    sqlite_finalize(upd);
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
