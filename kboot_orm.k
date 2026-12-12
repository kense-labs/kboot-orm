// KBoot ORM — Eloquent-inspired Typed ORM, Query Builder, Schema Migrations,
// Transactional Outbox, Native SQLite3 Driver (WAL), & Pure-K PostgreSQL v3 Wire Driver.

namespace kboot_orm;

import std;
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
// Native SQLite3 FFI Bindings (linked via kboot_orm.build)
// ---------------------------------------------------------------------------

let SQLITE_OK: i32 = 0;
let SQLITE_ROW: i32 = 100;
let SQLITE_DONE: i32 = 101;
let SQLITE_TYPE_INT: i32 = 1;
let SQLITE_TYPE_FLOAT: i32 = 2;
let SQLITE_TYPE_TEXT: i32 = 3;
let SQLITE_TYPE_BLOB: i32 = 4;
let SQLITE_TYPE_NULL: i32 = 5;

extern fn sqlite_open_raw(path: const u8[:], err_out: u8[>..]&) -> u64 = "kboot_sqlite_open";
extern fn sqlite_close_raw(db: u64) = "kboot_sqlite_close";
extern fn sqlite_exec_raw(db: u64, sql: const u8[:], err_out: u8[>..]&) -> i32 = "kboot_sqlite_exec";
extern fn sqlite_prepare_raw(db: u64, sql: const u8[:], err_out: u8[>..]&) -> u64 = "kboot_sqlite_prepare";
extern fn sqlite_bind_text(stmt: u64, idx: i32, val: const u8[:]) -> i32 = "kboot_sqlite_bind_text";
extern fn sqlite_bind_int(stmt: u64, idx: i32, val: i64) -> i32 = "kboot_sqlite_bind_int";
extern fn sqlite_bind_real(stmt: u64, idx: i32, val: f64) -> i32 = "kboot_sqlite_bind_real";
extern fn sqlite_bind_null(stmt: u64, idx: i32) -> i32 = "kboot_sqlite_bind_null";
extern fn sqlite_step(stmt: u64) -> i32 = "kboot_sqlite_step";
extern fn sqlite_col_count(stmt: u64) -> i32 = "kboot_sqlite_col_count";
extern fn sqlite_col_type(stmt: u64, col: i32) -> i32 = "kboot_sqlite_col_type";
extern fn sqlite_col_int(stmt: u64, col: i32) -> i64 = "kboot_sqlite_col_int";
extern fn sqlite_col_real(stmt: u64, col: i32) -> f64 = "kboot_sqlite_col_real";
extern fn sqlite_col_text(stmt: u64, col: i32, out: u8[>..]&) -> i32 = "kboot_sqlite_col_text";
extern fn sqlite_col_name(stmt: u64, col: i32, out: u8[>..]&) -> i32 = "kboot_sqlite_col_name";
extern fn sqlite_reset(stmt: u64) -> i32 = "kboot_sqlite_reset";
extern fn sqlite_finalize(stmt: u64) = "kboot_sqlite_finalize";
extern fn sqlite_changes(db: u64) -> i64 = "kboot_sqlite_changes";
extern fn sqlite_errmsg(db: u64, out: u8[>..]&) -> i32 = "kboot_sqlite_errmsg";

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

fn db_begin(db: const Db&) -> kboot_ddd::DomainError { return db_exec(db, "BEGIN IMMEDIATE;"); }
fn db_commit(db: const Db&) -> kboot_ddd::DomainError { return db_exec(db, "COMMIT;"); }
fn db_rollback(db: const Db&) -> kboot_ddd::DomainError { return db_exec(db, "ROLLBACK;"); }

fn stmt_text(stmt: u64, col: i32, out: u8[>..]&) {
    let _ = sqlite_col_text(stmt, col, out);
}

// Serialize current SQLite result row as a JSON object using actual column names & types!
fn row_to_json(stmt: u64, out: u8[>..]&) {
    let ncols = sqlite_col_count(stmt);
    out.push('{');
    for c in ncols {
        if c > 0 { out.push(','); }
        var cname: u8[>..] = [];
        let _ = sqlite_col_name(stmt, c, cname);
        json::format_key(out, cname[..]);
        let ct = sqlite_col_type(stmt, c);
        if ct == SQLITE_TYPE_NULL {
            out.append("null");
        } else if ct == SQLITE_TYPE_INT {
            json::format_int(out, sqlite_col_int(stmt, c));
        } else if ct == SQLITE_TYPE_FLOAT {
            json::format_number(out, sqlite_col_real(stmt, c));
        } else {
            var val: u8[>..] = [];
            let _ = sqlite_col_text(stmt, c, val);
            json::format_string(out, val[..]);
        }
    }
    out.push('}');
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
// Fluent Parameterized Query Builder (Eloquent-style)
// ---------------------------------------------------------------------------

struct WhereClause {
    column: u8[..63] = "",
    op: u8[..15] = "=",
    param_idx: i64 = 0,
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
    });
}

fn qb_order_by(qb: QueryBuilder&, col: const u8[:], desc: bool) {
    qb.order_col = kboot_ddd::clip(col, 63);
    qb.order_desc = desc;
}

fn qb_limit(qb: QueryBuilder&, n: i64) { qb.limit_val = n; }
fn qb_offset(qb: QueryBuilder&, n: i64) { qb.offset_val = n; }

fn qb_build_select(qb: const QueryBuilder&, sql_out: u8[>..]&) {
    format(sql_out, "SELECT ", qb.columns[..], " FROM ", qb.table[..]);
    if qb.wheres.len > 0 {
        sql_out.append(" WHERE ");
        for i in qb.wheres.len {
            if i > 0 { sql_out.append(" AND "); }
            let w = qb.wheres[i];
            format(sql_out, w.column[..], " ", w.op[..], " ?");
        }
    }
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
    for i in qb.binds_off.len {
        let off = qb.binds_off[i];
        let ln = qb.binds_len[i];
        let _ = sqlite_bind_text(stmt, (i + 1) as! i32, qb.binds_arena[off..off + ln]);
    }
    let count = query_json_array(stmt, json_out);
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
            created_at_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_kboot_outbox_status ON _kboot_outbox(status, created_at_ms);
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

// Persist all domain events staged in a DDD UnitOfWork into _kboot_outbox inside the current transaction.
fn flush_uow_outbox(db: const Db&, uow: const kboot_ddd::UnitOfWork&) -> i64, kboot_ddd::DomainError {
    if uow.outbox_records.len == 0 { return 0, kboot_ddd::ok_err(); }
    let stmt, err = db_prepare(db, """
        INSERT INTO _kboot_outbox
            (event_id, event_type, aggregate_type, aggregate_id, aggregate_version, correlation_id, payload_json, status, attempts, created_at_ms)
        VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?)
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
