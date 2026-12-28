import std;
import net;
import tls;
import kboot_orm from "..";
import kboot_ddd;

@kboot_orm::Table("all_types_t")
struct AllTypesModel {
    @kboot_orm::PrimaryKey
    @kboot_orm::Column("id", "TEXT", false)
    id: u8[..63] = "",

    @kboot_orm::Column("v_i64", "INTEGER", false)
    v_i64: i64 = 0,

    @kboot_orm::Column("v_i32", "INTEGER", false)
    v_i32: i32 = 0,

    @kboot_orm::Column("v_u64", "INTEGER", false)
    v_u64: u64 = 0,

    @kboot_orm::Column("v_u32", "INTEGER", false)
    v_u32: u32 = 0,

    @kboot_orm::Column("v_bool", "INTEGER", false)
    v_bool: bool = false,

    @kboot_orm::Column("v_f64", "REAL", false)
    v_f64: f64 = 0.0,

    @kboot_orm::Column("v_f32", "REAL", false)
    v_f32: f32 = 0.0,
}

@kboot_orm::Table("workspaces")
struct WorkspaceModel {
    @kboot_orm::PrimaryKey
    @kboot_orm::Column("id", "TEXT", false)
    id: u8[..63] = "",

    @kboot_orm::Column("slug", "TEXT UNIQUE", false)
    slug: u8[..63] = "",

    @kboot_orm::Column("name", "TEXT", false)
    name: u8[..127] = "",

    @kboot_orm::Column("version", "INTEGER", false)
    version: i64 = 1,
}

struct OrderSummaryDto {
    customer_email: u8[..127] = "",
    total_cents: i64 = 0,
    order_count: i64 = 0,
}

@kboot_orm::Table("batch_items")
struct BatchItem {
    @kboot_orm::PrimaryKey @kboot_orm::Column("id", "TEXT", false)
    id: u8[..63] = "",
    @kboot_orm::Column("email", "TEXT", false)
    email: u8[..127] = "",
    @kboot_orm::Column("cents", "INTEGER", false)
    cents: i64 = 0,
}

thread_fn mock_pg_rollback_server(lfd: i64) {
    let sfd = net::accept(lfd, 3000);
    if sfd <= 0 { return; }
    defer net::close(sfd);
    var rx: u8[>..] = [];
    let _ = net::read(sfd, rx, 512);
    // AuthenticationOk('R', len=8, 0) + ReadyForQuery('Z', len=5, 'I')
    let auth_ok: u8[15] = ['R', 0, 0, 0, 8, 0, 0, 0, 0, 'Z', 0, 0, 0, 5, 'I'];
    let _ = net::write_all(sfd, auth_ok[..]);
    rx.clear(); let _ = net::read(sfd, rx, 256);
    let beg_ok: u8[17] = ['C', 0, 0, 0, 10, 'B', 'E', 'G', 'I', 'N', 0, 'Z', 0, 0, 0, 5, 'T'];
    let _ = net::write_all(sfd, beg_ok[..]);
    rx.clear(); let _ = net::read(sfd, rx, 256);
    let rb_rep: u8[20] = ['C', 0, 0, 0, 13, 'R', 'O', 'L', 'L', 'B', 'A', 'C', 'K', 0, 'Z', 0, 0, 0, 5, 'I'];
    let _ = net::write_all(sfd, rb_rep[..]);
}

fn main() {
    // 1. Compile-time DDL generation from @Table / @Column / @PrimaryKey
    var ddl: u8[>..] = [];
    kboot_orm::create_table_sql<WorkspaceModel>(ddl);
    assert(find(ddl, "CREATE TABLE IF NOT EXISTS workspaces (") == 0);
    assert(find(ddl, "id TEXT PRIMARY KEY") >= 0);
    assert(find(ddl, "slug TEXT UNIQUE NOT NULL") >= 0);

    // 2. Open real in-memory SQLite3 via direct extern sqlite3 binding
    var db, eopen = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(eopen));
    defer kboot_orm::db_close(db);

    // 3. Idempotent versioned migrations
    let applied1, em1 = kboot_orm::run_migration(db, "001", "create_workspaces", ddl[..]);
    assert(!kboot_ddd::is_err(em1) && applied1 == true);
    let applied2, em2 = kboot_orm::run_migration(db, "001", "create_workspaces", ddl[..]);
    assert(!kboot_ddd::is_err(em2) && applied2 == false);

    // 4. Prepared insert + DDD UnitOfWork transactional outbox in one atomic transaction
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db)));
    let ins, ep = kboot_orm::db_prepare(db, "INSERT INTO workspaces (id, slug, name, version) VALUES (?, ?, ?, ?)");
    assert(!kboot_ddd::is_err(ep));
    let _ = kboot_orm::sqlite_bind_text(ins, 1, "ws_001");
    let _ = kboot_orm::sqlite_bind_text(ins, 2, "kense-hq");
    let _ = kboot_orm::sqlite_bind_text(ins, 3, "Kense HQ");
    let _ = kboot_orm::sqlite_bind_int(ins, 4, 1);
    assert(kboot_orm::sqlite_step(ins) == kboot_orm::SQLITE_DONE);
    kboot_orm::sqlite_finalize(ins);

    var uow = kboot_ddd::UnitOfWork { .. };
    var events = kboot_ddd::EventCollector { .. };
    let meta = kboot_ddd::aggregate_reconstitute("ws_001", 1, 1000, 1000, 0);
    let ctx = kboot_ddd::correlation_new("human", "roy@kense.ai", "ws_001");
    let _ = kboot_ddd::collector_record(events, "workspace.created", "Workspace", meta, ctx, "{\"slug\":\"kense-hq\"}");
    assert(!kboot_ddd::is_err(kboot_ddd::uow_begin(uow)));
    assert(!kboot_ddd::is_err(kboot_ddd::uow_stage_events(uow, events)));
    let flushed, ef = kboot_orm::flush_uow_outbox(db, uow);
    assert(!kboot_ddd::is_err(ef) && flushed == 1);
    assert(!kboot_ddd::is_err(kboot_orm::db_commit(db)));
    assert(!kboot_ddd::is_err(kboot_ddd::uow_commit(uow)));

    // 5. Fluent QueryBuilder -> JSON serialization
    var qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(qb, "workspaces");
    kboot_orm::qb_where(qb, "slug", "=", "kense-hq");
    kboot_orm::qb_limit(qb, 10);
    var rows_json: u8[>..] = [];
    let cnt, eq = kboot_orm::qb_exec_json(db, qb, rows_json);
    assert(!kboot_ddd::is_err(eq) && cnt == 1);
    assert(find(rows_json, "\"name\":\"Kense HQ\"") >= 0);

    // Verify outbox persisted
    var ob_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(ob_qb, "_kboot_outbox");
    kboot_orm::qb_where(ob_qb, "status", "=", "pending");
    var ob_json: u8[>..] = [];
    let ob_cnt, eob = kboot_orm::qb_exec_json(db, ob_qb, ob_json);
    assert(!kboot_ddd::is_err(eob) && ob_cnt == 1);
    assert(find(ob_json, "\"event_type\":\"workspace.created\"") >= 0);

    // 6. PostgreSQL v3 wire frame builders
    var pg_start: u8[>..] = [];
    assert(kboot_orm::pg_build_startup("kspace", "kspace_db", pg_start));
    assert(pg_start.len > 16);
    var pg_q: u8[>..] = [];
    kboot_orm::pg_build_query("SELECT 1;", pg_q);
    assert(pg_q[0] == 'Q');

    // 7. Pure-K Prepared Statement LRU Cache & Connection Pool Recycling (80 > 64 slots)
    var qj: u8[>..] = [];
    let hits_before = kboot_orm::db_cache_hits(db);
    assert(kboot_orm::db_query_row_json_i64(db, "SELECT id, slug FROM workspaces WHERE 1 = ? LIMIT 1", 1, qj));
    qj.clear();
    assert(kboot_orm::db_query_row_json_i64(db, "SELECT id, slug FROM workspaces WHERE 1 = ? LIMIT 1", 1, qj));
    assert(kboot_orm::db_cache_hits(db) > hits_before);
    for ci in 80 {
        var tmp_db, etmp = kboot_orm::db_open_sqlite(":memory:");
        assert(!kboot_ddd::is_err(etmp));
        kboot_orm::db_close(tmp_db);
    }

    // 8. Enterprise Savepoints, SQL Identifier Guard, & Drift-Checked Migrations
    assert(kboot_orm::is_safe_sql_ident("sp_order_1"));
    assert(!kboot_orm::is_safe_sql_ident("sp; DROP TABLE workspaces;--"));
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db)));
    assert(!kboot_ddd::is_err(kboot_orm::db_savepoint(db, "sp_inner")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "INSERT INTO workspaces (id, slug, name, version) VALUES ('ws_tmp', 'tmp', 'Tmp', 1)")));
    assert(!kboot_ddd::is_err(kboot_orm::db_rollback_to(db, "sp_inner")));
    assert(!kboot_ddd::is_err(kboot_orm::db_release_savepoint(db, "sp_inner")));
    assert(!kboot_ddd::is_err(kboot_orm::db_commit(db)));
    var chk_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(chk_qb, "workspaces");
    kboot_orm::qb_where(chk_qb, "id", "=", "ws_tmp");
    let tmp_cnt, _ = kboot_orm::qb_count(db, chk_qb);
    assert(tmp_cnt == 0);

    let m_ok, em1 = kboot_orm::run_migration_checked(db, "099_ga", "ga_audit", "CREATE TABLE ga_audit (id TEXT PRIMARY KEY);", "sha256:aaa");
    assert(m_ok && !kboot_ddd::is_err(em1));
    let m_same, em2 = kboot_orm::run_migration_checked(db, "099_ga", "ga_audit", "CREATE TABLE ga_audit (id TEXT PRIMARY KEY);", "sha256:aaa");
    assert(!m_same && !kboot_ddd::is_err(em2));
    let _, em_drift = kboot_orm::run_migration_checked(db, "099_ga", "ga_audit", "CREATE TABLE ga_audit (id TEXT PRIMARY KEY);", "sha256:TAMPERED");
    assert(kboot_ddd::is_err(em_drift));

    // 9. SQL injection guards in QueryBuilder + empty qb_where_in safety + nested db_transaction
    var bad_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(bad_qb, "workspaces");
    kboot_orm::qb_order_by(bad_qb, "id; DROP TABLE workspaces--", false);
    var bad_out: u8[>..] = [];
    let _, eb1 = kboot_orm::qb_exec_json(db, bad_qb, bad_out);
    assert(kboot_ddd::is_err(eb1));

    var bad_op_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(bad_op_qb, "workspaces");
    kboot_orm::qb_where(bad_op_qb, "slug", "= 'x' OR 1=", "1");
    let _, eb2 = kboot_orm::qb_count(db, bad_op_qb);
    assert(kboot_ddd::is_err(eb2));

    // Empty IN list must match 0 rows (never drop WHERE clause and delete table!)
    var empty_in_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(empty_in_qb, "workspaces");
    kboot_orm::qb_where_in(empty_in_qb, "id", " , ");
    let deleted_empty, edel = kboot_orm::qb_delete(db, empty_in_qb);
    assert(!kboot_ddd::is_err(edel) && deleted_empty == 0);

    // Nested transactions via automatic savepoint depth tracking
    assert(!kboot_ddd::is_err(kboot_orm::init_cache_and_lock_tables(db)));
    let ntx_err = kboot_orm::db_transaction(db) {
        let v, eci = kboot_orm::cache_increment(db, "nested_ctr", 5, 60000, 1000);
        assert(!kboot_ddd::is_err(eci) && v == 5);
        eci
    };
    assert(!kboot_ddd::is_err(ntx_err));

    // PG startup rejects NUL byte injection + SCRAM-SHA-256 RFC 7677 §3 official vector & Extended Query framing
    var pg_bad: u8[>..] = [];
    assert(!kboot_orm::pg_build_startup("usr\0options", "db", pg_bad));
    var scram_final: u8[>..] = [];
    var scram_srv_sig: u8[>..] = [];
    assert(kboot_orm::pg_scram_compute_final(
        "pencil", "rOprNGfwEbeRWgbNEkqO", "n=user,r=rOprNGfwEbeRWgbNEkqO",
        "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
        scram_final, scram_srv_sig));
    assert(scram_final[..] == "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=");
    assert(scram_srv_sig[..] == "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
    var ext_params: u8[..255][>..<] = [];
    ext_params.push("ws_1");
    var ext_wire: u8[>..] = [];
    assert(kboot_orm::pg_build_extended_query("SELECT id FROM workspaces WHERE id = $1", ext_params, ext_wire));
    assert(ext_wire[0] == 'P' && ext_wire[ext_wire.len - 5] == 'S');

    // Pass-2 regressions: strict NUL-delimited SASL mech match, OFFSET without LIMIT, pagination overflow, missing checksum fail-closed
    assert(!kboot_orm::pg_has_sasl_mech("SCRAM-SHA-256-PLUS\0\0", "SCRAM-SHA-256"));
    assert(kboot_orm::pg_has_sasl_mech("SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0", "SCRAM-SHA-256"));
    var off_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(off_qb, "workspaces");
    kboot_orm::qb_offset(off_qb, 2);
    var off_sql: u8[>..] = [];
    kboot_orm::qb_build_select(off_qb, off_sql);
    assert(find(off_sql[..], "LIMIT -1 OFFSET 2") >= 0);
    var ov_out: u8[>..] = [];
    let _, e_ov = kboot_orm::qb_paginate_json(db, off_qb, kboot_ddd::I64_MAX_VAL, 10, ov_out);
    assert(kboot_ddd::is_err(e_ov));
    let m_untracked, e_mu = kboot_orm::run_migration(db, "100_untracked", "untracked", "CREATE TABLE t_untracked (id INTEGER PRIMARY KEY);");
    assert(m_untracked && !kboot_ddd::is_err(e_mu));
    let _, e_miss = kboot_orm::run_migration_checked(db, "100_untracked", "untracked", "CREATE TABLE t_untracked (id INTEGER PRIMARY KEY);", "sha256:expected");
    assert(kboot_ddd::is_err(e_miss));

    // Pass-3 regressions: db_cas_version inside explicit tx preserves loaded_version on rollback; flush_uow_outbox requires Active UoW
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TABLE cas_t (id TEXT PRIMARY KEY, version INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL); INSERT INTO cas_t VALUES ('c1', 1, 10);")));
    var cas_m = kboot_ddd::aggregate_reconstitute("c1", 1, 10, 10, 0);
    kboot_ddd::aggregate_touch(cas_m);
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db)));
    assert(!kboot_ddd::is_err(kboot_orm::db_cas_version(db, "cas_t", cas_m)));
    assert(cas_m.loaded_version == 1); // NOT bumped before commit!
    assert(!kboot_ddd::is_err(kboot_orm::db_rollback(db)));
    var idle_uow = kboot_ddd::UnitOfWork { .. };
    let _, e_idle = kboot_orm::flush_uow_outbox(db, idle_uow);
    assert(kboot_ddd::is_err(e_idle));

    // Pass-4 regressions: savepoint tx_depth/autocommit CAS safety, flush_uow_outbox requires active SQL tx,
    // QueryBuilder FALSE sentinel & overflow ident rejection, lock_release empty token, outbox bounded claim & lease_ms<=0
    assert(!kboot_ddd::is_err(kboot_orm::db_savepoint(db, "sp_cas")));
    var sp_m = kboot_ddd::aggregate_reconstitute("c1", 1, 10, 10, 0);
    kboot_ddd::aggregate_touch(sp_m);
    assert(!kboot_ddd::is_err(kboot_orm::db_cas_version(db, "cas_t", sp_m)));
    assert(sp_m.loaded_version == 1); // savepoint starts implicit tx, so loaded_version NOT bumped before release!
    assert(!kboot_ddd::is_err(kboot_orm::db_rollback_to(db, "sp_cas")));
    assert(!kboot_ddd::is_err(kboot_orm::db_release_savepoint(db, "sp_cas")));
    var no_tx_uow = kboot_ddd::UnitOfWork { .. };
    assert(!kboot_ddd::is_err(kboot_ddd::uow_begin(no_tx_uow)));
    let _, e_notx = kboot_orm::flush_uow_outbox(db, no_tx_uow);
    assert(kboot_ddd::is_err(e_notx));
    var bad_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(bad_qb, "workspaces");
    kboot_orm::qb_where(bad_qb, "1; DROP TABLE x", "FALSE", "v");
    assert(kboot_ddd::is_err(kboot_orm::qb_validate(bad_qb)));
    var bad_sql: u8[>..] = [];
    kboot_orm::qb_build_select(bad_qb, bad_sql);
    assert(bad_sql.len == 0);
    var ov_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(ov_qb, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa;DROP");
    assert(kboot_ddd::is_err(kboot_orm::qb_validate(ov_qb)));
    var empty_lk = kboot_orm::DistributedLock { name: "l_none", owner_token: "", lease_epoch: 1, .. };
    let rel_empty, _ = kboot_orm::lock_release(db, empty_lk);
    assert(!rel_empty);
    var bad_ev = kboot_orm::ClaimedOutboxEvent { .. };
    var bad_pay: u8[>..] = [];
    let _, e_neg_lease = kboot_orm::outbox_claim_next(db, 1000, 0, bad_ev, bad_pay);
    assert(kboot_ddd::is_err(e_neg_lease));

    // Rapid prepared statement cache stress across 128 distinct queries + repeated reuse & close
    var stress_db, estr = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(estr));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(stress_db, "CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")));
    for si in 128 {
        var sql: u8[>..] = [];
        format(sql, "INSERT OR REPLACE INTO kv (k, v) VALUES (?, 'v", si, "')");
        let st, es = kboot_orm::db_prepare(stress_db, sql[..]);
        assert(!kboot_ddd::is_err(es));
        let _ = kboot_orm::sqlite_bind_int(st, 1, si);
        assert(kboot_orm::sqlite_step(st) == kboot_orm::SQLITE_DONE);
        kboot_orm::sqlite_finalize(st);
    }
    kboot_orm::db_close(stress_db);

    // Wave-2 coverage Part A: AllTypesModel (all stmt_bind_val/stmt_read_val overloads + upsert_model),
    // SQLite low-level wrappers (real, null, col_*, rows_to_json, db_query_*, qb_select, sqlite_job_complete_fast, db_cache_misses)
    var at_ddl: u8[>..] = [];
    kboot_orm::create_table_sql<AllTypesModel>(at_ddl);
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, at_ddl[..])));
    let am1 = AllTypesModel { id: "a1", v_i64: -999, v_i32: -42, v_u64: 123456, v_u32: 77, v_bool: true, v_f64: 3.5, v_f32: 1.25 };
    assert(!kboot_ddd::is_err(kboot_orm::insert_model(db, am1)));
    let am2 = AllTypesModel { id: "a1", v_i64: -888, v_i32: -41, v_u64: 654321, v_u32: 88, v_bool: false, v_f64: 6.25, v_f32: 2.5 };
    assert(!kboot_ddd::is_err(kboot_orm::upsert_model(db, am2)));
    var am_read = AllTypesModel { .. };
    let am_found, e_am = kboot_orm::find_by_id(db, "a1", am_read);
    assert(am_found && !kboot_ddd::is_err(e_am) && am_read.v_i64 == -888 && am_read.v_u32 == 88 && !am_read.v_bool);

    // Low-level SQLite bind_real/bind_null/col_*/rows_to_json/db_query_text_i64/db_query_rows_json/qb_select/non-finite REAL
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TABLE low_t (k TEXT PRIMARY KEY, r REAL, n TEXT)")));
    let lst = kboot_orm::db_prepare_fast(db, "INSERT INTO low_t (k, r, n) VALUES (?, ?, ?)");
    assert(lst != 0);
    assert(kboot_orm::sqlite_bind_text(lst, 1, "r1") == kboot_orm::SQLITE_OK);
    assert(kboot_orm::sqlite_bind_real(lst, 2, 1.5) == kboot_orm::SQLITE_OK);
    assert(kboot_orm::sqlite_bind_null(lst, 3) == kboot_orm::SQLITE_OK);
    assert(kboot_orm::sqlite_step(lst) == kboot_orm::SQLITE_DONE);
    kboot_orm::sqlite_finalize(lst);
    // Insert Inf REAL via 1e999 to verify non-finite REAL -> null in sqlite_row_json
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "INSERT INTO low_t (k, r, n) VALUES ('inf', 1e999, 'x')")));
    let qst, eqst = kboot_orm::db_prepare(db, "SELECT k, r, n FROM low_t ORDER BY k");
    assert(!kboot_ddd::is_err(eqst));
    assert(kboot_orm::sqlite_col_count(qst) == 3);
    var cn0: u8[>..] = [];
    kboot_orm::sqlite_col_name(qst, 0, cn0);
    assert(cn0[..] == "k");
    assert(kboot_orm::sqlite_step(qst) == kboot_orm::SQLITE_ROW);
    let _ = kboot_orm::sqlite_col_type(qst, 1);
    let _ = kboot_orm::sqlite_col_real(qst, 1);
    kboot_orm::sqlite_finalize(qst);

    let qst2, _ = kboot_orm::db_prepare(db, "SELECT k, r, n FROM low_t ORDER BY k");
    var rj_out: u8[>..] = [];
    let rn = kboot_orm::rows_to_json(qst2, rj_out);
    kboot_orm::sqlite_finalize(qst2);
    assert(rn == 2 && find(rj_out, "\"r\":null") >= 0);

    var rj2: u8[>..] = [];
    let rn2 = kboot_orm::db_query_rows_json(db, "SELECT k, r FROM low_t", rj2);
    assert(rn2 == 2);
    var ti_out: u8[>..] = [];
    assert(!kboot_orm::db_query_text_i64(db, "SELECT k FROM low_t WHERE rowid = ?1", 999999, 0, ti_out));
    assert(kboot_orm::db_query_text_i64(db, "SELECT k FROM low_t WHERE rowid = ?1", 1, 0, ti_out) && ti_out.len > 0);
    assert(kboot_orm::db_cache_misses(db) >= 0);

    var qbs = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(qbs, "low_t");
    kboot_orm::qb_select(qbs, "k, r");
    var qbs_json: u8[>..] = [];
    let qbs_n, e_qbs = kboot_orm::qb_exec_json(db, qbs, qbs_json);
    assert(qbs_n == 2 && !kboot_ddd::is_err(e_qbs));

    // sqlite_job_complete_fast path
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TABLE IF NOT EXISTS _kboot_jobs (id TEXT PRIMARY KEY, queue TEXT, job_name TEXT, payload_json TEXT, status TEXT, attempts INTEGER, max_retries INTEGER, available_at_ms INTEGER, lease_expires_at_ms INTEGER, lease_epoch INTEGER, batch_id TEXT, chain_next_id TEXT, last_error TEXT, created_at_ms INTEGER, completed_at_ms INTEGER DEFAULT 0); INSERT INTO _kboot_jobs VALUES ('jf1','q','n','{}','running',1,3,0,99999,1,'','','',1,0);")));
    assert(kboot_orm::sqlite_job_complete_fast(db.handle, "jf1", 1, 2000) == 1);

    // Wave-2 coverage Part C: SQLite error paths (open fail, exec fail, tx errors, invalid CAS/QB, readonly errors)
    let _, e_bad_open = kboot_orm::db_open_sqlite("/nonexistent_kboot_dir_xyz/nope.db");
    assert(kboot_ddd::is_err(e_bad_open));
    assert(kboot_ddd::is_err(kboot_orm::db_exec(db, "SELECT * FROM table_does_not_exist_999;")));
    assert(kboot_ddd::is_err(kboot_orm::db_commit(db)));
    assert(kboot_ddd::is_err(kboot_orm::db_rollback(db)));
    assert(kboot_ddd::is_err(kboot_orm::db_savepoint(db, "bad;name")));
    assert(kboot_ddd::is_err(kboot_orm::db_release_savepoint(db, "bad;name")));
    assert(kboot_ddd::is_err(kboot_orm::db_rollback_to(db, "bad;name")));
    assert(kboot_ddd::is_err(kboot_orm::db_release_savepoint(db, "no_such_sp")));
    assert(kboot_ddd::is_err(kboot_orm::db_rollback_to(db, "no_such_sp")));
    var cas_bad = kboot_ddd::aggregate_reconstitute("c1", 1, 10, 10, 0);
    assert(kboot_ddd::is_err(kboot_orm::db_cas_version(db, "bad;tbl", cas_bad)));
    assert(kboot_ddd::is_err(kboot_orm::db_cas_version(db, "cas_t", cas_bad))); // not touched
    var bad_col_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(bad_col_qb, "workspaces");
    kboot_orm::qb_select(bad_col_qb, "id; DROP TABLE x");
    assert(kboot_ddd::is_err(kboot_orm::qb_validate(bad_col_qb)));
    var bad_ord_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(bad_ord_qb, "workspaces");
    kboot_orm::qb_order_by(bad_ord_qb, "id; DROP", false);
    assert(kboot_ddd::is_err(kboot_orm::qb_validate(bad_ord_qb)));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = ON;")));
    assert(kboot_ddd::is_err(kboot_orm::cache_put(db, "ro_k", "v", 1000, 5000)));
    assert(!kboot_orm::cache_forget(db, "ro_k"));
    let _, e_cinc = kboot_orm::cache_increment(db, "ro_k", 1, 5000, 1000);
    assert(kboot_ddd::is_err(e_cinc));
    var ro_lk = kboot_orm::DistributedLock { .. };
    let _, e_rolk = kboot_orm::lock_acquire(db, "ro_l", 1000, 5000, ro_lk);
    assert(kboot_ddd::is_err(e_rolk));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = OFF;")));

    // Wave-3 ORM push to >95%: migration failure rollbacks, empty qb_exec_json/qb_first_json, readonly qb_delete/cas
    let _, e_mbad = kboot_orm::run_migration(db, "999_bad", "bad", "CREATE TABLE broken_sql(;");
    assert(kboot_ddd::is_err(e_mbad));
    let _, e_mcbad = kboot_orm::run_migration_checked(db, "998_bad", "bad2", "CREATE TABLE broken_sql(;", "sha256:bad");
    assert(kboot_ddd::is_err(e_mcbad));
    let _, e_rb_bad = kboot_orm::rollback_migration(db, "100_untracked", "DROP TABLE nope_table_999;");
    assert(kboot_ddd::is_err(e_rb_bad));
    let rb_miss, e_rb_miss = kboot_orm::rollback_migration(db, "never_applied_999", "SELECT 1;");
    assert(!rb_miss && !kboot_ddd::is_err(e_rb_miss));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TABLE empty_qb_t (id TEXT PRIMARY KEY)")));
    var eqb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(eqb, "empty_qb_t");
    var ej_out: u8[>..] = [];
    let en, e_eq = kboot_orm::qb_exec_json(db, eqb, ej_out);
    assert(en == 0 && !kboot_ddd::is_err(e_eq));
    let ef, e_ef = kboot_orm::qb_first_json(db, eqb, ej_out);
    assert(!ef && !kboot_ddd::is_err(e_ef));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = ON;")));
    let _, e_del_ro = kboot_orm::qb_delete(db, eqb);
    assert(kboot_ddd::is_err(e_del_ro));
    var cas_ro = kboot_ddd::aggregate_reconstitute("c1", 1, 10, 10, 0);
    kboot_ddd::aggregate_touch(cas_ro);
    assert(kboot_ddd::is_err(kboot_orm::db_cas_version(db, "cas_t", cas_ro)));
    let _, e_mr_ro = kboot_orm::run_migration(db, "997_ro", "ro", "SELECT 1;");
    assert(kboot_ddd::is_err(e_mr_ro));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = OFF;")));

    // Wave-4 final ORM polish: >64-byte SCRAM password (pg_hmac_sha256 long-key branch),
    // migration INSERT trigger rollbacks, readonly sqlite_job_claim_fast & sqlite_lock_acquire_fast
    let long_pg_pw = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
    var lcf: u8[>..] = []; var lsig: u8[>..] = [];
    assert(kboot_orm::pg_scram_compute_final(long_pg_pw, "cnonce1", "n=,r=cnonce1", "r=cnonce1s,s=c2FsdDEyMzQ=,i=4096", lcf, lsig));
    assert(lsig.len > 0);

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_mig_ins BEFORE INSERT ON _kboot_migrations BEGIN SELECT RAISE(ABORT, 'inj_mig'); END;")));
    let _, e_mi1 = kboot_orm::run_migration(db, "995_mig", "mig", "SELECT 1;");
    assert(kboot_ddd::is_err(e_mi1));
    let _, e_mi2 = kboot_orm::run_migration_checked(db, "994_mig", "mig2", "SELECT 1;", "sha256:x");
    assert(kboot_ddd::is_err(e_mi2));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_mig_ins;")));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TEMP TRIGGER trig_mig_del BEFORE DELETE ON _kboot_migrations BEGIN SELECT RAISE(ABORT, 'inj_mdel'); END;")));
    let _, e_md = kboot_orm::rollback_migration(db, "100_untracked", "SELECT 1;");
    assert(kboot_ddd::is_err(e_md));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DROP TRIGGER trig_mig_del;")));

    // Readonly low-level fast lock/job paths
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = ON;")));
    assert(kboot_orm::sqlite_lock_acquire_fast(db.handle, "lk_ro", "tok_ro", 6000, 1000) < 0);
    var meta_ro: i64[3] = [0, 0, 0];
    var jid_ro: u8[>..] = []; var jn_ro: u8[>..] = []; var jp_ro: u8[>..] = []; var jb_ro: u8[>..] = []; var jc_ro: u8[>..] = [];
    assert(kboot_orm::sqlite_job_claim_fast(db.handle, "q", 1000, 5000, meta_ro, jid_ro, jn_ro, jp_ro, jb_ro, jc_ro) <= 0);
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "PRAGMA query_only = OFF;")));

    // Pass-5 regressions: nested tx auto-rollback recovery (tx_depth >= 2), outbox_mark_failed max_attempts<=0,
    // and outbox_claim_next_bounded dead-lettering stranded pending rows with attempts >= max_attempts
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db)));
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db)));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "ROLLBACK;")));
    assert(kboot_ddd::is_err(kboot_orm::db_commit(db))); // reconciles tx_depth -> 0
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db)));
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db)));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "ROLLBACK;")));
    assert(kboot_ddd::is_err(kboot_orm::db_rollback(db))); // reconciles tx_depth -> 0
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db)));
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db)));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "ROLLBACK;")));
    assert(!kboot_ddd::is_err(kboot_orm::db_begin(db))); // auto-resets stale depth before BEGIN IMMEDIATE
    assert(!kboot_ddd::is_err(kboot_orm::db_commit(db)));

    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "DELETE FROM _kboot_outbox;")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, """
        INSERT INTO _kboot_outbox (event_id, event_type, aggregate_type, aggregate_id, aggregate_version,
            correlation_id, payload_json, status, attempts, lease_epoch, lease_expires_at_ms, available_at_ms, created_at_ms)
        VALUES ('ev_p5_1', 't', 'A', '1', 1, 'c', '{}', 'pending', 0, 0, 0, 0, 100);
        """)));
    var p5_ev = kboot_orm::ClaimedOutboxEvent { .. };
    var p5_pay: u8[>..] = [];
    let p5_cl, p5_ce = kboot_orm::outbox_claim_next_bounded(db, 1000, 5000, 3, p5_ev, p5_pay);
    assert(p5_cl && !kboot_ddd::is_err(p5_ce));
    let p5_fok, p5_fe = kboot_orm::outbox_mark_failed(db, p5_ev, 0, 1000, 500);
    assert(p5_fok && !kboot_ddd::is_err(p5_fe));
    assert(kboot_orm::outbox_count_status(db, "pending") == 1 && kboot_orm::outbox_count_status(db, "dead_letter") == 0);
    // Simulate stranded pending row with attempts=3 when relay uses max_attempts=3
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "UPDATE _kboot_outbox SET attempts = 3, available_at_ms = 0 WHERE event_id = 'ev_p5_1';")));
    let p5_cl2, p5_ce2 = kboot_orm::outbox_claim_next_bounded(db, 2000, 5000, 3, p5_ev, p5_pay);
    assert(!p5_cl2 && !kboot_ddd::is_err(p5_ce2));
    assert(kboot_orm::outbox_count_status(db, "dead_letter") == 1);
    assert(kboot_orm::is_safe_sql_col_list("id, channel_name AS channel, status"));
    assert(kboot_orm::is_safe_sql_col_list("id, LENGTH(content) AS content_size, 1 AS can_manage, 'md' AS package_type, node_id AS \"nodeId\""));
    assert(!kboot_orm::is_safe_sql_col_list("id, channel_name AS bad;DROP"));
    assert(!kboot_orm::is_safe_sql_col_list("EXEC(x) AS y"));
    assert(!kboot_orm::is_safe_sql_col_list("'a;DROP' AS k"));

    // Unified PostgreSQL URL parsing, SQL translation, float parsing, wire helpers & db_open_url
    var u_h: u8[>..] = []; var u_p: i32 = 0; var u_u: u8[>..] = []; var u_pw: u8[>..] = []; var u_db: u8[>..] = [];
    assert(kboot_orm::pg_parse_url("postgresql://kspace:s%40cr3t@10.0.0.5:15432/kspace_db?sslmode=disable", u_h, u_p, u_u, u_pw, u_db));
    assert(u_h[..] == "10.0.0.5" && u_p == 15432 && u_u[..] == "kspace" && u_pw[..] == "s@cr3t" && u_db[..] == "kspace_db");
    assert(kboot_orm::pg_parse_url("postgres://pg.local/app", u_h, u_p, u_u, u_pw, u_db));
    assert(u_h[..] == "pg.local" && u_p == 5432 && u_u[..] == "postgres" && u_db[..] == "app");
    assert(!kboot_orm::pg_parse_url("postgresql://no_db_host", u_h, u_p, u_u, u_pw, u_db));

    var tsql: u8[>..] = [];
    kboot_orm::pg_translate_sql("SELECT '?' AS q, a FROM t WHERE x = ? AND y = ? -- ? comment", tsql);
    assert(tsql[..] == "SELECT '?' AS q, a FROM t WHERE x = $1 AND y = $2 -- ? comment");
    kboot_orm::pg_translate_sql("INSERT OR IGNORE INTO kv (k, v) VALUES (?, ?);", tsql);
    assert(tsql[..] == "INSERT INTO kv (k, v) VALUES ($1, $2) ON CONFLICT DO NOTHING;");
    kboot_orm::pg_translate_sql("PRAGMA foreign_keys=ON;", tsql);
    assert(tsql[..] == "SELECT 1");

    let fv = kboot_orm::pg_parse_f64("-12.5e1");
    assert(fv < -124.9 && fv > -125.1);
    assert(kboot_orm::pg_parse_cmd_changes("INSERT 0 1\0") == 1);
    assert(kboot_orm::pg_parse_cmd_changes("UPDATE 7\0") == 7);
    assert(kboot_orm::pg_parse_cmd_changes("DELETE 3\0") == 3);
    assert(kboot_orm::pg_parse_cmd_changes("SELECT 9\0") == 0);
    var emsg: u8[>..] = [];
    kboot_orm::pg_extract_err_msg("SERROR\0Mduplicate key\0DKey (id)=(1) exists\0\0", emsg);
    assert(emsg[..] == "duplicate key: Key (id)=(1) exists");

    var db_mem, e_mem = kboot_orm::db_open_url("sqlite://:memory:");
    assert(!kboot_ddd::is_err(e_mem) && db_mem.driver[..] == "sqlite");

    // Fluent UFCS QueryBuilder chaining E2E verification
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db_mem, "CREATE TABLE fluent_items (id INTEGER PRIMARY KEY, name TEXT, tier TEXT, score INTEGER);")));
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db_mem, "INSERT INTO fluent_items (id, name, tier, score) VALUES (1, 'alpha', 'pro', 95), (2, 'beta', 'pro', 85), (3, 'gamma', 'free', 99);")));
    var fqb = kboot_orm::QueryBuilder { .. };
    var fsql: u8[>..] = [];
    fqb.from("fluent_items")
        .select("id, name, score")
        .where("tier", "=", "pro")
        .where_eq("tier", "pro")
        .where_int("score", ">=", 80)
        .where_in("name", "alpha,beta")
        .order_by("score", true)
        .limit(10)
        .offset(0)
        .build_select(fsql);
    assert(!kboot_ddd::is_err(fqb.validate()));
    assert(find(fsql, "ORDER BY score DESC LIMIT 10 OFFSET 0") >= 0);

    var fj: u8[>..] = [];
    let fn_rows, fe1 = fqb.exec_json(db_mem, fj);
    assert(!kboot_ddd::is_err(fe1) && fn_rows == 2 && find(fj, "\"alpha\"") >= 0);

    var ff: u8[>..] = [];
    let f_found, fe2 = fqb.first_json(db_mem, ff);
    assert(!kboot_ddd::is_err(fe2) && f_found && find(ff, "\"alpha\"") >= 0);

    let f_cnt, fe3 = fqb.count(db_mem);
    assert(!kboot_ddd::is_err(fe3) && f_cnt == 2);

    var fp: u8[>..] = [];
    let fp_n, fe4 = fqb.paginate_json(db_mem, 1, 1, fp);
    assert(!kboot_ddd::is_err(fe4) && fp_n == 1 && find(fp, "\"total\":2") >= 0);

    let f_del, fe5 = fqb.from("fluent_items").where_eq("name", "beta").delete(db_mem);
    assert(!kboot_ddd::is_err(fe5) && f_del == 1);

    // Conditional QueryBuilder + scoped db.transaction() + db.with_lock()
    fqb.from("fluent_items")
        .where_if(false, "tier", "=", "never")
        .where_if(true, "tier", "=", "pro")
        .where_eq_if(false, "name", "skip")
        .where_eq_if(true, "name", "alpha")
        .where_int_if(false, "score", ">", 999)
        .where_int_if(true, "score", ">=", 90)
        .order_asc("id")
        .order_desc("score")
        .page(1, 5);
    let c_cond, e_cond = fqb.count(db_mem);
    assert(e_cond.is_ok() && c_cond == 1);

    let tx_rb = db_mem.transaction() {
        db_mem.exec("INSERT INTO fluent_items (id, name, tier, score) VALUES (99, 'rolled', 'pro', 50);")
            .and_then() { kboot_ddd::err_conflict("abort", "force rollback") }
    };
    assert(tx_rb.is_err());
    let cnt_after_rb, _ = fqb.from("fluent_items").where_eq("name", "rolled").count(db_mem);
    assert(cnt_after_rb == 0);

    let tx_ok = db_mem.transaction() {
        db_mem.exec("INSERT INTO fluent_items (id, name, tier, score) VALUES (100, 'committed', 'pro', 77);")
    };
    assert(tx_ok.is_ok());
    let cnt_after_ok, _ = fqb.from("fluent_items").where_eq("name", "committed").count(db_mem);
    assert(cnt_after_ok == 1);

    assert(kboot_orm::init_cache_and_lock_tables(db_mem).is_ok());
    var lck_ran = false;
    let lerr = db_mem.with_lock("job:fluent", 5000, 1000) { lck =>
        lck_ran = lck.lease_epoch > 0;
        // Re-entering same lock while held must fail with lock_busy conflict
        let nested = db_mem.with_lock("job:fluent", 5000, 1000) { _ => kboot_ddd::ok_err() };
        assert(nested.is_err());
        kboot_ddd::ok_err()
    };
    assert(lerr.is_ok() && lck_ran);
    // Lock was automatically released by defer -> acquiring again succeeds!
    assert(db_mem.with_lock("job:fluent", 5000, 1001) { _ => kboot_ddd::ok_err() }.is_ok());
    // Invalid lock TTL propagates error
    assert(db_mem.with_lock("job:fluent", 0, 1001) { _ => kboot_ddd::ok_err() }.is_err());
    // Scoped insert<T> helper on Db
    assert(db_mem.exec(ddl[..]).is_ok());
    assert(db_mem.insert(WorkspaceModel { id: "ws_fl_1", slug: "fl-ws", name: "Fluent WS", version: 1 }).is_ok());

    kboot_orm::db_close(db_mem);
    let _, e_bad_pg = kboot_orm::db_open_url("postgresql://bad_url_no_db");
    assert(kboot_ddd::is_err(e_bad_pg));

    // Kense OS Phase 1: DbPool with tenant RLS fencing, chained audit log, idempotent metering & pgvector
    var pool, ep = kboot_orm::db_pool_open(kboot_orm::DbPoolConfig { url: ":memory:", max_conns: 2, acquire_timeout_ms: 500, reset_on_release: true });
    assert(ep.is_ok());
    var pc1 = kboot_orm::PooledConn { .. };
    assert(kboot_orm::db_pool_acquire(pool, pc1).is_ok());
    let saved_gen = pc1.lease_gen;
    let saved_slot = pc1.slot_idx;
    let scope_a = kboot_ddd::project_scope_new("orgA", "proj1", "alice", 1, "req_a1");
    assert(kboot_orm::db_pool_bind_tenant(pc1, scope_a).is_ok());
    assert(pc1.tenant_bound && pc1.tenant_org[..] == "orgA");
    assert(kboot_orm::db_pool_release(pool, pc1));
    // Stale duplicate release with old lease_gen MUST be rejected!
    var stale_pc = kboot_orm::PooledConn { pool_ptr: pool.ptr, slot_idx: saved_slot, lease_gen: saved_gen, .. };
    assert(!kboot_orm::db_pool_release(pool, stale_pc));

    var pstats = kboot_orm::DbPoolStats { .. };
    assert(kboot_orm::db_pool_stats(pool, pstats));
    assert(pstats.total_checkouts == 1 && pstats.total_resets == 1 && pstats.rejected_stale_releases == 1 && pstats.idle_conns == 2);

    // A closed checked-out handle is evicted, then the EMPTY slot is replaced.
    var dirty_pc = kboot_orm::PooledConn { .. };
    assert(kboot_orm::db_pool_acquire(pool, dirty_pc).is_ok());
    kboot_orm::db_close(dirty_pc.db);
    assert(!kboot_orm::db_pool_release(pool, dirty_pc));
    var replacement_pc = kboot_orm::PooledConn { .. };
    assert(kboot_orm::db_pool_acquire(pool, replacement_pc).is_ok());
    assert(kboot_orm::db_pool_release(pool, replacement_pc));

    var timeout_pool, timeout_open_err = kboot_orm::db_pool_open(kboot_orm::DbPoolConfig { url: ":memory:", max_conns: 1, acquire_timeout_ms: 25, .. });
    assert(timeout_open_err.is_ok());
    var held_pc = kboot_orm::PooledConn { .. };
    assert(kboot_orm::db_pool_acquire(timeout_pool, held_pc).is_ok());
    var timed_pc = kboot_orm::PooledConn { .. };
    assert(kboot_ddd::is_err(kboot_orm::db_pool_acquire(timeout_pool, timed_pc)));
    assert(kboot_orm::db_pool_release(timeout_pool, held_pc));
    kboot_orm::db_pool_close(timeout_pool);
    var empty_pool_cfg = kboot_orm::DbPoolConfig { .. };
    var empty_pool, empty_pool_err = kboot_orm::db_pool_open(empty_pool_cfg);
    assert(empty_pool.ptr == 0 && kboot_ddd::is_err(empty_pool_err));

    // Scoped db_pool_with_tenant (commit + rollback + governance tables + audit chain + meter idempotency)
    let e_tw = kboot_orm::db_pool_with_tenant(pool, scope_a) { db =>
        kboot_orm::init_governance_tables(db)
    };
    assert(e_tw.is_ok());
    let e_tw_fail = kboot_orm::db_pool_with_tenant(pool, scope_a) { _ =>
        kboot_ddd::err_validation("pool", "forced rollback")
    };
    assert(e_tw_fail.is_err());
    var h1: u8[>..] = [];
    var h2: u8[>..] = [];
    let e_aud = kboot_orm::db_pool_with_tenant(pool, scope_a) { db =>
        kboot_orm::audit_append_chained(db, scope_a, "repo.create", "repo", "r1", "{\"branch\":\"main\"}", h1)
            .and_then() { kboot_orm::audit_append_chained(db, scope_a, "repo.release", "repo", "r1", "{\"v\":2}", h2) }
    };
    assert(e_aud.is_ok() && h1.len == 64 && h2.len == 64 && h1[..] != h2[..]);

    var pc_chk = kboot_orm::PooledConn { .. };
    assert(kboot_orm::db_pool_acquire(pool, pc_chk).is_ok());
    let chain_ok, chain_cnt = kboot_orm::audit_verify_chain(pc_chk.db, "orgA", "proj1");
    assert(chain_ok && chain_cnt == 2);
    // Tampering with an audit row must immediately break chain verification!
    assert(kboot_orm::db_exec(pc_chk.db, "UPDATE _kboot_audit_log SET detail_json = '{\"tampered\":true}' WHERE seq = 1").is_ok());
    let chain_bad, _ = kboot_orm::audit_verify_chain(pc_chk.db, "orgA", "proj1");
    assert(!chain_bad);

    // Idempotent usage metering: first=RECORDED, exact dup=DUPLICATE, mutated units=CONFLICT
    let rec1 = kboot_ddd::MeterReceipt {
        org_id: "orgA", project_id: "proj1", actor_id: "alice", request_id: "req_m1",
        metric: "repo.create", resource_id: "r1", generation: 1, units: 1, subject_version: 1, occurred_at_ms: 500,
    };
    let mr1, me1 = kboot_orm::meter_record_idempotent(pc_chk.db, rec1);
    assert(me1.is_ok() && mr1 == kboot_orm::METER_RECORDED);
    let mr2, me2 = kboot_orm::meter_record_idempotent(pc_chk.db, rec1);
    assert(me2.is_ok() && mr2 == kboot_orm::METER_DUPLICATE);
    let rec_bad = kboot_ddd::MeterReceipt {
        org_id: "orgA", project_id: "proj1", actor_id: "alice", request_id: "req_m1",
        metric: "repo.create", resource_id: "r1", generation: 1, units: 99, subject_version: 1, occurred_at_ms: 500,
    };
    let mr3, me3 = kboot_orm::meter_record_idempotent(pc_chk.db, rec_bad);
    assert(me3.is_err() && mr3 == kboot_orm::METER_CONFLICT);
    assert(kboot_orm::db_pool_release(pool, pc_chk));
    kboot_orm::db_pool_close(pool);

    // pgvector literal formatter for KBase
    let vec3: f64[3] = [0.25, -0.5, 1.0];
    var vout: u8[>..] = [];
    assert(kboot_orm::pg_format_vector(vec3[..], vout) && find(vout, "[0.25") == 0 && vout[vout.len - 1] == ']');

    // Nested Savepoint Transaction Propagation, Rollback-Only, Auto-Rollback Test Fixture & SHA-256 Dir Migrations
    var txdb, etxd = kboot_orm::db_open_sqlite(":memory:");
    assert(etxd.is_ok());
    defer kboot_orm::db_close(txdb);
    assert(kboot_orm::db_exec(txdb, "CREATE TABLE sp_items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);").is_ok());
    var tx = kboot_orm::tx_scope_new(txdb);
    // Outer commits item 1; inner savepoint 1 fails & rolls back item 2; inner savepoint 2 succeeds & commits item 3
    let etx1 = kboot_orm::db_tx_nested(tx) { t1 =>
        let _ = kboot_orm::db_exec(t1.db, "INSERT INTO sp_items (id, name) VALUES (1, 'outer')");
        let einner_fail = kboot_orm::db_tx_nested(t1) { t2 =>
            let _ = kboot_orm::db_exec(t2.db, "INSERT INTO sp_items (id, name) VALUES (2, 'inner_fail')");
            kboot_ddd::err_validation("x", "abort savepoint")
        };
        assert(einner_fail.is_err());
        kboot_orm::db_tx_nested(t1) { t2 =>
            kboot_orm::db_exec(t2.db, "INSERT INTO sp_items (id, name) VALUES (3, 'inner_ok')")
        }
    };
    assert(etx1.is_ok() && tx.depth == 0);
    // Verify rows 1 and 3 committed, row 2 rolled back!
    let sc1, esc1 = kboot_orm::db_prepare(txdb, "SELECT count(*) FROM sp_items");
    assert(esc1.is_ok() && kboot_orm::sqlite_step(sc1) == kboot_orm::SQLITE_ROW);
    assert(kboot_orm::sqlite_col_int(sc1, 0) == 2);
    kboot_orm::sqlite_finalize(sc1);

    // tx_mark_rollback_only inside nested savepoint aborts the ENTIRE outer transaction!
    let etx_ro = kboot_orm::db_tx_nested(tx) { t1 =>
        let _ = kboot_orm::db_exec(t1.db, "INSERT INTO sp_items (id, name) VALUES (4, 'outer_ro')");
        let _ = kboot_orm::db_tx_nested(t1) { t2 =>
            kboot_orm::tx_mark_rollback_only(t2);
            kboot_ddd::ok_err()
        };
        kboot_ddd::ok_err()
    };
    assert(etx_ro.is_err() && tx.depth == 0);
    // db_test_rollback_scope ALWAYS rolls back even on ok_err()!
    let erbf = kboot_orm::db_test_rollback_scope(txdb) { tdb =>
        kboot_orm::db_exec(tdb, "INSERT INTO sp_items (id, name) VALUES (99, 'ephemeral')")
    };
    assert(erbf.is_ok());
    let sc2, _ = kboot_orm::db_prepare(txdb, "SELECT count(*) FROM sp_items");
    assert(kboot_orm::sqlite_step(sc2) == kboot_orm::SQLITE_ROW && kboot_orm::sqlite_col_int(sc2, 0) == 2);
    kboot_orm::sqlite_finalize(sc2);

    // SHA-256 dry-run, apply, idempotent skip & tamper drift detection
    let md1, emd1 = kboot_orm::run_migration_sha256(txdb, "001", "create_widgets", "CREATE TABLE widgets (id INT);", true);
    assert(emd1.is_ok() && md1 == kboot_orm::MIG_DRY_PENDING);
    let ma1, ema1 = kboot_orm::run_migration_sha256(txdb, "001", "create_widgets", "CREATE TABLE widgets (id INT);", false);
    assert(ema1.is_ok() && ma1 == kboot_orm::MIG_APPLIED);
    let ms1, ems1 = kboot_orm::run_migration_sha256(txdb, "001", "create_widgets", "CREATE TABLE widgets (id INT);", false);
    assert(ems1.is_ok() && ms1 == kboot_orm::MIG_SKIPPED);
    let _, edrift = kboot_orm::run_migration_sha256(txdb, "001", "create_widgets", "CREATE TABLE widgets (id TEXT);", false);
    assert(edrift.is_err());

    // P1: Distributed Migration Lease Lock + Expand/Verify/Contract Upgrade & Rollback + Receipt Journal Seal + Audit Seal
    assert(kboot_orm::init_upgrade_tables(txdb).is_ok());
    var le1: i64 = 0; var le2: i64 = 0;
    let acq1, eacq1 = kboot_orm::migration_lock_acquire(txdb, "node-a", 1000, 5000, le1);
    assert(eacq1.is_ok() && acq1 && le1 == 1);
    let acq_b, _ = kboot_orm::migration_lock_acquire(txdb, "node-b", 2000, 5000, le2);
    assert(!acq_b); // Contending node blocked while lease valid!
    let ren_ok, _ = kboot_orm::migration_lock_renew(txdb, "node-a", le1, 3000, 5000);
    assert(ren_ok);
    let rel_stale, _ = kboot_orm::migration_lock_release(txdb, "node-b", le1);
    assert(!rel_stale);
    let rel_ok, _ = kboot_orm::migration_lock_release(txdb, "node-a", le1);
    assert(rel_ok);
    let acq_b2, _ = kboot_orm::migration_lock_acquire(txdb, "node-b", 3500, 5000, le2);
    assert(acq_b2 && le2 == 2);

    assert(kboot_orm::upgrade_begin_expand(txdb, "khub", 1, 2, 1000).is_ok());
    assert(kboot_orm::upgrade_check_reader_compat(txdb, "khub", 1) && kboot_orm::upgrade_check_reader_compat(txdb, "khub", 2));
    // Contract before verified MUST be rejected!
    let c_early, _ = kboot_orm::upgrade_contract(txdb, "khub", 1100);
    assert(!c_early);
    let vr_ok, _ = kboot_orm::upgrade_verify_ready(txdb, "khub", 1200);
    assert(vr_ok);
    let rb_ok, _ = kboot_orm::upgrade_rollback_safe(txdb, "khub", 1300);
    assert(rb_ok && kboot_orm::upgrade_check_reader_compat(txdb, "khub", 1) && !kboot_orm::upgrade_check_reader_compat(txdb, "khub", 2));
    // Re-expand -> verify -> contract to v2
    assert(kboot_orm::upgrade_begin_expand(txdb, "khub", 1, 2, 1400).is_ok());
    let vr2, _ = kboot_orm::upgrade_verify_ready(txdb, "khub", 1500); assert(vr2);
    let ct2, _ = kboot_orm::upgrade_contract(txdb, "khub", 1600); assert(ct2);
    assert(!kboot_orm::upgrade_check_reader_compat(txdb, "khub", 1) && kboot_orm::upgrade_check_reader_compat(txdb, "khub", 2));

    assert(kboot_orm::init_journal_tables(txdb).is_ok());
    var ch1: u8[>..] = []; var ch2: u8[>..] = [];
    let sq1, esq1 = kboot_orm::journal_append_receipt(txdb, "kbill", "r_1", "{\"amt\":10}", ch1);
    assert(esq1.is_ok() && sq1 == 1);
    let sq1d, esq1d = kboot_orm::journal_append_receipt(txdb, "kbill", "r_1", "{\"amt\":10}", ch2);
    assert(esq1d.is_ok() && sq1d == 1 && ch1[..] == ch2[..]); // idempotent!
    let _, esq_bad = kboot_orm::journal_append_receipt(txdb, "kbill", "r_1", "{\"amt\":999}", ch2);
    assert(esq_bad.is_err()); // payload tamper rejected!
    let sq2, esq2 = kboot_orm::journal_append_receipt(txdb, "kbill", "r_2", "{\"amt\":20}", ch2);
    assert(esq2.is_ok() && sq2 == 2);
    var scnt: i64 = 0; var sroot: u8[>..] = [];
    assert(kboot_orm::journal_seal_checkpoint(txdb, "kbill", "ckpt-1", scnt, sroot).is_ok());
    assert(scnt == 2 && sroot.len == 64);
    var vcnt: i64 = 0; var vroot: u8[>..] = [];
    assert(kboot_orm::journal_verify_manifest(txdb, "kbill", 2, sroot[..], vcnt, vroot));
    assert(!kboot_orm::journal_verify_manifest(txdb, "kbill", 2, "0000", vcnt, vroot));

    // Sealed Audit Export & zero-secret enforcement
    assert(kboot_orm::init_governance_tables(txdb).is_ok());
    let asc = kboot_ddd::project_scope_new("orgS", "projS", "alice", 1, "req_s1");
    var ah: u8[>..] = [];
    assert(kboot_orm::audit_append_chained(txdb, asc, "cred.rotate", "svc", "kbill", "{\"ver\":2}", ah).is_ok());
    var aexp: u8[>..] = []; var amsha: u8[>..] = [];
    let acnt, eaexp = kboot_orm::audit_export_sealed_json(txdb, "orgS", "projS", 0, 9999999999999, aexp, amsha);
    assert(eaexp.is_ok() && acnt == 1 && amsha.len == 64 && find(aexp[..], "cred.rotate") >= 0);

    // P3: Two-Phase Quota Ledger (`reserve -> settle / release / reclaim_expired`)
    assert(kboot_orm::init_quota_tables(txdb).is_ok());
    assert(kboot_orm::quota_set_limit(txdb, "orgA:proj1", "2026-12", 10, 1000).is_ok());
    let qr1, eqr1 = kboot_orm::quota_reserve(txdb, "orgA:proj1", "res_1", 6, 1000, 5000);
    assert(eqr1.is_ok() && qr1 == kboot_orm::QUOTA_OK);
    let qr1d, eqr1d = kboot_orm::quota_reserve(txdb, "orgA:proj1", "res_1", 6, 1000, 5000);
    assert(eqr1d.is_ok() && qr1d == kboot_orm::QUOTA_REPLAYED);
    let qr_over, eqr_over = kboot_orm::quota_reserve(txdb, "orgA:proj1", "res_2", 5, 1000, 5000);
    assert(eqr_over.is_err() && qr_over == kboot_orm::QUOTA_INSUFFICIENT); // 6+5 > 10 blocked!
    // Settle res_1 for only 4 units -> 2 units refunded automatically!
    let qs1, eqs1 = kboot_orm::quota_settle(txdb, "res_1", 4, 1500);
    assert(eqs1.is_ok() && qs1 == kboot_orm::QUOTA_OK);
    let qr2, eqr2 = kboot_orm::quota_reserve(txdb, "orgA:proj1", "res_2", 5, 1600, 1000);
    assert(eqr2.is_ok() && qr2 == kboot_orm::QUOTA_OK);
    // Worker crashes before settling res_2 -> TTL expires at 2600 -> reclaim returns 5 units!
    assert(kboot_orm::quota_reclaim_expired(txdb, 3000) == 1);
    var qlim: i64 = 0; var qused: i64 = 0; var qres: i64 = 0; var qav: i64 = 0;
    assert(kboot_orm::quota_balance(txdb, "orgA:proj1", qlim, qused, qres, qav));
    assert(qlim == 10 && qused == 4 && qres == 0 && qav == 6);
    let qs_missing, eqs_missing = kboot_orm::quota_settle(txdb, "missing-res", 1, 3000);
    assert(eqs_missing.is_err() && qs_missing == kboot_orm::QUOTA_NOT_FOUND);
    let qs_bad, eqs_bad = kboot_orm::quota_settle(txdb, "res_1", 99, 3000);
    assert(eqs_bad.is_err() && qs_bad == 0);
    let qs_replay, eqs_replay = kboot_orm::quota_settle(txdb, "res_1", 4, 3000);
    assert(eqs_replay.is_ok() && qs_replay == kboot_orm::QUOTA_REPLAYED);
    let qs_released, eqs_released = kboot_orm::quota_settle(txdb, "res_2", 0, 3000);
    assert(eqs_released.is_err() && qs_released == 0);
    let qrel_missing, eqrel_missing = kboot_orm::quota_release(txdb, "missing-res", 3000);
    assert(eqrel_missing.is_err() && qrel_missing == kboot_orm::QUOTA_NOT_FOUND);
    let qrel_replay, eqrel_replay = kboot_orm::quota_release(txdb, "res_2", 3000);
    assert(eqrel_replay.is_ok() && qrel_replay == kboot_orm::QUOTA_REPLAYED);

    // Idiomatic K `using` / `dispose()` Guards: TxGuard (auto-rollback + commit), StmtGuard, MigrationLockGuard, PoolLease, DbPool, Db
    {
        var raw_db, e_raw = kboot_orm::db_open_sqlite(":memory:");
        assert(e_raw.is_ok());
        using var udb = raw_db;
        assert(kboot_orm::db_exec(udb, "CREATE TABLE u_items (id TEXT PRIMARY KEY, val INTEGER)").is_ok());
        // Uncommitted `using var tx` automatically rolls back on scope exit!
        {
            using var tx_rb = kboot_orm::tx_guard_begin(udb);
            assert(tx_rb.active);
            assert(kboot_orm::db_exec(tx_rb.db, "INSERT INTO u_items VALUES ('a', 1)").is_ok());
        }
        // Committed `using var tx` persists cleanly!
        {
            using var tx_ok = kboot_orm::tx_guard_begin(udb);
            assert(tx_ok.active);
            assert(kboot_orm::db_exec(tx_ok.db, "INSERT INTO u_items VALUES ('b', 2)").is_ok());
            assert(kboot_orm::tx_guard_commit(tx_ok).is_ok());
        }
        // `using var st = stmt_guard(...)` auto-finalizes SQLite statement!
        {
            let raw_st, e_st = kboot_orm::db_prepare(udb, "SELECT COUNT(*), COALESCE(SUM(val), 0) FROM u_items");
            assert(e_st.is_ok());
            using var st = kboot_orm::stmt_guard(raw_st);
            assert(kboot_orm::sqlite_step(st.stmt) == kboot_orm::SQLITE_ROW);
            assert(kboot_orm::sqlite_col_int(st.stmt, 0) == 1);
            assert(kboot_orm::sqlite_col_int(st.stmt, 1) == 2);
        }
        // `using var lk = migration_lock_guard_acquire(...)` holds lease in scope and releases on exit!
        assert(kboot_orm::init_upgrade_tables(udb).is_ok());
        {
            using var lk = kboot_orm::migration_lock_guard_acquire(udb, "node-a", 1000, 60000);
            assert(lk.active && lk.lease_epoch == 1);
            var ep_block: i64 = 0;
            let won_b, eb = kboot_orm::migration_lock_acquire(udb, "node-b", 1500, 60000, ep_block);
            assert(eb.is_ok() && !won_b);
        }
        // After `lk` disposed, node-b immediately acquires epoch 2!
        {
            using var lk2 = kboot_orm::migration_lock_guard_acquire(udb, "node-b", 2000, 60000);
            assert(lk2.active && lk2.lease_epoch == 2);
        }
        // `using var pool` + `using var lease` + `db_pool_with_tenant_using` (commit + rollback)
        var raw_pool, ep_open = kboot_orm::db_pool_open(kboot_orm::DbPoolConfig {
            url: ":memory:",
            max_conns: 2,
            ..
        });
        assert(ep_open.is_ok());
        using var upool = raw_pool;
        {
            using var lease = kboot_orm::pool_lease_acquire(upool);
            assert(lease.active);
            var st_in = kboot_orm::DbPoolStats { .. };
            kboot_orm::db_pool_stats(upool, st_in);
            assert(st_in.active_conns == 1);
            assert(kboot_orm::db_exec(lease.conn.db, "CREATE TABLE IF NOT EXISTS tp (id TEXT PRIMARY KEY)").is_ok());
        }
        var st_after = kboot_orm::DbPoolStats { .. };
        kboot_orm::db_pool_stats(upool, st_after);
        assert(st_after.active_conns == 0);

        let tscope = kboot_ddd::ProjectScope { org_id: "orgU", project_id: "projU", actor_id: "u1", .. };
        let e_ok = kboot_orm::db_pool_with_tenant_using(upool, tscope) { cdb =>
            let _ = kboot_orm::db_exec(cdb, "CREATE TABLE IF NOT EXISTS tp2 (id TEXT PRIMARY KEY)");
            kboot_orm::db_exec(cdb, "INSERT INTO tp2 VALUES ('x')")
        };
        assert(e_ok.is_ok());
        let e_rb = kboot_orm::db_pool_with_tenant_using(upool, tscope) { cdb =>
            let _ = kboot_orm::db_exec(cdb, "CREATE TABLE IF NOT EXISTS tp2 (id TEXT PRIMARY KEY)");
            let _ = kboot_orm::db_exec(cdb, "INSERT INTO tp2 VALUES ('y')");
            kboot_ddd::err_validation("abort", "force rollback")
        };
        assert(e_rb.is_err());
        kboot_orm::db_pool_stats(upool, st_after);
        assert(st_after.active_conns == 0);
    }

    // DistributedLockGuard (`using var lk = lock_acquire_guard(...)`) auto-release verification
    {
        using var ldb = kboot_orm::db_open_using(":memory:");
        assert(ldb.handle != 0 && kboot_orm::init_framework_tables(ldb).is_ok() && kboot_orm::init_cache_and_lock_tables(ldb).is_ok());
        {
            using var lk1 = kboot_orm::lock_acquire_guard(ldb, "res:guard", 5000, 1000);
            assert(lk1.active && lk1.err.is_ok());
            using var lk_busy = kboot_orm::lock_acquire_guard(ldb, "res:guard", 5000, 1100);
            assert(!lk_busy.active);
        }
        using var lk2 = kboot_orm::lock_acquire_guard(ldb, "res:guard", 5000, 1200);
        assert(lk2.active && lk2.lock.lease_epoch == 2);
    }

    // Compile-time `insert_batch<T>` + `query_as<T>` + `query_one_as<T>` (zero reflection!)
    {
        using var qdb = kboot_orm::db_open_using(":memory:");
        assert(qdb.handle != 0);
        var ddl: u8[>..] = [];
        kboot_orm::create_table_sql<BatchItem>(ddl);
        assert(kboot_orm::db_exec(qdb, ddl[..]).is_ok());

        let batch: BatchItem[3] = [
            BatchItem { id: "b1", email: "alice@k.dev", cents: 1200 },
            BatchItem { id: "b2", email: "alice@k.dev", cents: 800 },
            BatchItem { id: "b3", email: "bob@k.dev", cents: 500 },
        ];
        let ins_n, ins_err = kboot_orm::insert_batch<BatchItem>(qdb, batch[..]);
        assert(ins_err.is_ok() && ins_n == 3);

        // Duplicate PK batch MUST roll back atomically!
        let bad_batch: BatchItem[2] = [
            BatchItem { id: "b4", email: "ok@k.dev", cents: 100 },
            BatchItem { id: "b1", email: "dup@k.dev", cents: 100 },
        ];
        let _, dup_err = kboot_orm::insert_batch<BatchItem>(qdb, bad_batch[..]);
        assert(dup_err.is_err());

        var sums: OrderSummaryDto[>..<] = [];
        let nrows, qerr = kboot_orm::query_as<OrderSummaryDto>(
            qdb,
            "SELECT email AS customer_email, SUM(cents) AS total_cents, COUNT(*) AS order_count FROM batch_items GROUP BY email ORDER BY total_cents DESC",
            sums
        );
        assert(qerr.is_ok() && nrows == 2 && sums.len == 2);
        assert(sums[0].customer_email[..] == "alice@k.dev" && sums[0].total_cents == 2000 && sums[0].order_count == 2);
        assert(sums[1].customer_email[..] == "bob@k.dev" && sums[1].total_cents == 500 && sums[1].order_count == 1);

        var single = OrderSummaryDto { .. };
        let found_one, q1err = kboot_orm::query_one_as_p1<OrderSummaryDto>(
            qdb,
            "SELECT email AS customer_email, SUM(cents) AS total_cents, COUNT(*) AS order_count FROM batch_items WHERE email = ? GROUP BY email",
            "alice@k.dev",
            single
        );
        assert(q1err.is_ok() && found_one && single.total_cents == 2000);
    }

    // Cancel-safe, generation-fenced Async PostgreSQL Connection Pool (`PgAsyncPool` + `using var`)
    {
        let srv = net::listen_tcp("127.0.0.1", 0);
        assert(srv > 0);
        defer net::close(srv);
        let p = net::local_port(srv);
        let c1 = net::connect_tcp("127.0.0.1", p, 1000);
        let s1 = net::accept(srv, 1000);
        assert(c1 > 0 && s1 > 0);
        defer net::close(s1);

        using var pgp = kboot_orm::pg_async_pool_open("127.0.0.1", 1, "u", "p", "d", 1, true);
        assert(pgp.ptr != 0 && kboot_orm::pg_async_pool_add_idle_sock(pgp, c1));

        var act: i64 = 0; var idl: i64 = 0; var chk: i64 = 0; var srj: i64 = 0;
        kboot_orm::pg_async_pool_stats(pgp, act, idl, chk, srj);
        assert(act == 0 && idl == 1);

        var stale_copy = kboot_orm::PgAsyncLease { .. };
        {
            using var l1 = kboot_orm::pg_async_pool_acquire(pgp, 200).join();
            assert(l1.active && l1.conn.sock == c1 && l1.lease_gen == 1);
            stale_copy = l1;
            // Pool at capacity (max_conns=1): second acquire times out cleanly!
            using var l_to = kboot_orm::pg_async_pool_acquire(pgp, 15).join();
            assert(!l_to.active);
        }
        // `using var l1` disposed -> slot returned to IDLE!
        kboot_orm::pg_async_pool_stats(pgp, act, idl, chk, srj);
        assert(act == 0 && idl == 1 && chk == 1);

        // Second checkout gets generation 2; stale copy (gen 1) MUST be rejected!
        {
            using var l2 = kboot_orm::pg_async_pool_acquire(pgp, 200).join();
            assert(l2.active && l2.lease_gen == 2);
            assert(!kboot_orm::pg_async_lease_release(stale_copy));
            kboot_orm::pg_async_pool_stats(pgp, act, idl, chk, srj);
            assert(act == 1 && srj == 1);
            // Marking broken evicts socket on dispose
            l2.broken = true;
        }
        kboot_orm::pg_async_pool_stats(pgp, act, idl, chk, srj);
        assert(act == 0 && idl == 0);
    }

    // PostgreSQL SSLRequest wire format + PG_SSL_REQUIRE fail-closed (zero downgrade) + PG_SSL_PREFER fallback
    {
        var ssl_req: u8[>..] = [];
        kboot_orm::pg_build_ssl_request(ssl_req);
        assert(ssl_req.len == 8 && ssl_req[3] == 8 && ssl_req[4] == 0x04 && ssl_req[5] == 0xD2 && ssl_req[6] == 0x16 && ssl_req[7] == 0x2F);

        let lsrv = net::listen_tcp("127.0.0.1", 0);
        assert(lsrv > 0);
        defer net::close(lsrv);
        let lport = net::local_port(lsrv);

        // 1. Server replies 'N' -> PG_SSL_REQUIRE MUST fail-closed (no cleartext downgrade!)
        {
            let cfd = net::connect_tcp("127.0.0.1", lport, 1000);
            let sfd = net::accept(lsrv, 1000);
            assert(cfd > 0 && sfd > 0);
            defer net::close(cfd);
            defer net::close(sfd);
            assert(net::write_all(sfd, "N"));
            var ch = tls::Channel { .. };
            var active = false;
            assert(!kboot_orm::pg_negotiate_ssl_async(cfd, kboot_orm::PG_SSL_REQUIRE, "localhost", "", 1000, ch, active).join());
            assert(!active);
        }
        // 2. Server replies 'N' -> PG_SSL_PREFER falls back cleanly to cleartext
        {
            let cfd = net::connect_tcp("127.0.0.1", lport, 1000);
            let sfd = net::accept(lsrv, 1000);
            assert(cfd > 0 && sfd > 0);
            defer net::close(cfd);
            defer net::close(sfd);
            assert(net::write_all(sfd, "N"));
            var ch = tls::Channel { .. };
            var active = true;
            assert(kboot_orm::pg_negotiate_ssl_async(cfd, kboot_orm::PG_SSL_PREFER, "localhost", "", 1000, ch, active).join());
            assert(!active);
            var rx: u8[>..] = [];
            assert(net::read(sfd, rx, 8) == 8 && rx[..] == ssl_req[..]);
        }
        // 3. Server replies invalid byte 'X' -> fail-closed even under PREFER
        {
            let cfd = net::connect_tcp("127.0.0.1", lport, 1000);
            let sfd = net::accept(lsrv, 1000);
            assert(cfd > 0 && sfd > 0);
            defer net::close(cfd);
            defer net::close(sfd);
            assert(net::write_all(sfd, "X"));
            var ch = tls::Channel { .. };
            var active = false;
            assert(!kboot_orm::pg_negotiate_ssl_async(cfd, kboot_orm::PG_SSL_PREFER, "localhost", "", 1000, ch, active).join());
        }
    }

    // Async Parameterized Extended Query (`pg_exec_params_async`) & Cancel-Safe `PgAsyncTxGuard`
    {
        let lsrv = net::listen_tcp("127.0.0.1", 0);
        assert(lsrv > 0);
        defer net::close(lsrv);
        let lport = net::local_port(lsrv);

        // ReadyForQuery('Z', len=5, status='I') wire packet
        let rfq: u8[6] = ['Z', 0, 0, 0, 5, 'I'];

        // 1. Parameterized extended query sends Parse('P') + Bind('B') + Describe('D') + Execute('E') + Sync('S')
        {
            let cfd = net::connect_tcp("127.0.0.1", lport, 1000);
            let sfd = net::accept(lsrv, 1000);
            assert(cfd > 0 && sfd > 0);
            defer net::close(sfd);
            assert(net::write_all(sfd, rfq[..]));
            var conn = kboot_orm::PgAsyncConn { sock: cfd };
            var params: u8[>..] = [];
            kboot_orm::pg_params_push(params, "ord_1' OR '1'='1");
            kboot_orm::pg_params_push(params, "4200");
            var rows: u8[>..] = [];
            let rc = kboot_orm::pg_exec_params_async(conn, "SELECT id FROM orders WHERE id=$1 AND cents=$2", params[..], rows, 1000).join();
            assert(rc == 0 && rows[..] == "[]");
            net::close(cfd);
            var rx: u8[>..] = [];
            while net::read(sfd, rx, 512) > 0 {}
            assert(rx.len > 0 && rx[0] == 'P' && find(rx[..], "ord_1' OR '1'='1") >= 0);
        }

        // 2. PgAsyncTxGuard normal commit + double-commit rejection
        {
            let cfd = net::connect_tcp("127.0.0.1", lport, 1000);
            let sfd = net::accept(lsrv, 1000);
            assert(cfd > 0 && sfd > 0);
            defer net::close(cfd);
            defer net::close(sfd);
            // Queue ReadyForQuery per round-trip (avoids TCP coalescing across BEGIN and COMMIT)
            assert(net::write_all(sfd, rfq[..]));
            var conn = kboot_orm::PgAsyncConn { sock: cfd };
            using var tx = kboot_orm::pg_async_tx_begin(conn, 1000).join();
            assert(kboot_orm::pg_async_tx_active(tx));
            assert(net::write_all(sfd, rfq[..]));
            assert(kboot_orm::pg_async_tx_commit(tx).join());
            assert(!kboot_orm::pg_async_tx_active(tx));
            assert(!kboot_orm::pg_async_tx_commit(tx).join());
            assert(!kboot_orm::pg_async_tx_rollback(tx).join());
            assert(!kboot_orm::pg_async_tx_is_dirty(tx));
        }

        // 3. PgAsyncTxGuard auto-rollback on scope exit (`dispose()`)
        {
            let cfd = net::connect_tcp("127.0.0.1", lport, 1000);
            let sfd = net::accept(lsrv, 1000);
            assert(cfd > 0 && sfd > 0);
            defer net::close(sfd);
            assert(net::write_all(sfd, rfq[..])); // for BEGIN
            var conn = kboot_orm::PgAsyncConn { sock: cfd };
            {
                using var tx = kboot_orm::pg_async_tx_begin(conn, 1000).join();
                assert(kboot_orm::pg_async_tx_active(tx));
                assert(net::write_all(sfd, rfq[..])); // for auto ROLLBACK on dispose
            }
            net::close(cfd);
            var rx: u8[>..] = [];
            while net::read(sfd, rx, 256) > 0 {}
            assert(rx.len > 0 && find(rx[..], "BEGIN") >= 0 && find(rx[..], "ROLLBACK") >= 0);
        }

        // 4. Dirty rollback (peer closed before ROLLBACK) marks dirty_socket & evicts pool lease
        {
            let cfd = net::connect_tcp("127.0.0.1", lport, 1000);
            let sfd = net::accept(lsrv, 1000);
            assert(cfd > 0 && sfd > 0);
            assert(net::write_all(sfd, rfq[..])); // BEGIN succeeds
            using var pgp = kboot_orm::pg_async_pool_open("127.0.0.1", lport, "u", "p", "d", 2, true);
            assert(kboot_orm::pg_async_pool_add_idle_sock(pgp, cfd));
            {
                using var lease = kboot_orm::pg_async_pool_acquire(pgp, 1000).join();
                assert(lease.active);
                var tx = kboot_orm::pg_async_tx_begin(lease.conn, 1000).join();
                assert(kboot_orm::pg_async_tx_active(tx));
                net::close(sfd); // simulate mid-tx network drop before rollback
                assert(!kboot_orm::pg_async_tx_rollback(tx).join());
                assert(kboot_orm::pg_async_tx_is_dirty(tx));
                kboot_orm::pg_async_lease_apply_tx(lease, tx);
                assert(lease.broken);
            }
            // Pool must have evicted the dirty socket (idle == 0, active == 0)
            var act: i64 = 0; var idl: i64 = 0; var chk: i64 = 0; var srj: i64 = 0;
            kboot_orm::pg_async_pool_stats(pgp, act, idl, chk, srj);
            assert(act == 0 && idl == 0 && chk == 1);
        }
    }

    // Wave K-1 regressions: 1024B statement cache, ?N SQL placeholder translation,
    // URL sslmode/sslrootcert parsing, and PG COMMIT->ROLLBACK CommandComplete rejection.
    {
        var long_sql: u8[>..] = [];
        long_sql.append("SELECT id, slug FROM workspaces WHERE 1 = ? AND (");
        for _ in 25 { long_sql.append("slug != 'padding_column_value' AND "); }
        long_sql.append("1 = 1) LIMIT 1");
        assert(long_sql.len > 600 && long_sql.len < 1023);
        let hits0 = kboot_orm::db_cache_hits(db);
        var lq: u8[>..] = [];
        assert(kboot_orm::db_query_row_json_i64(db, long_sql[..], 1, lq));
        lq.clear();
        assert(kboot_orm::db_query_row_json_i64(db, long_sql[..], 1, lq));
        assert(kboot_orm::db_cache_hits(db) > hits0);

        var tr1: u8[>..] = [];
        kboot_orm::pg_translate_sql("SELECT * FROM t WHERE a=?1 AND b=?2 AND c=?1", tr1);
        assert(tr1[..] == "SELECT * FROM t WHERE a=$1 AND b=$2 AND c=$1");
        var tr2: u8[>..] = [];
        kboot_orm::pg_translate_sql("SELECT * FROM t WHERE a=? AND b=?", tr2);
        assert(tr2[..] == "SELECT * FROM t WHERE a=$1 AND b=$2");

        var sm: i32 = 0;
        var cap: u8[>..] = [];
        assert(kboot_orm::pg_parse_url_ssl("postgres://u:p@127.0.0.1:5432/db?sslmode=disable", sm, cap) && sm == kboot_orm::PG_SSL_DISABLE);
        assert(kboot_orm::pg_parse_url_ssl("postgres://u:p@127.0.0.1:5432/db?sslmode=prefer", sm, cap) && sm == kboot_orm::PG_SSL_PREFER);
        assert(kboot_orm::pg_parse_url_ssl("postgres://u:p@127.0.0.1:5432/db?sslmode=verify-full&sslrootcert=/tmp/ca.pem", sm, cap) && sm == kboot_orm::PG_SSL_REQUIRE && cap[..] == "/tmp/ca.pem");
        assert(!kboot_orm::pg_parse_url_ssl("postgres://u:p@127.0.0.1:5432/db?sslmode=bogus", sm, cap));

        // Mock PG server: accept startup, return CommandComplete("ROLLBACK") to COMMIT -> db_commit must fail!
        let pl = net::listen_tcp("127.0.0.1", 0);
        assert(pl > 0);
        defer net::close(pl);
        let pport = net::local_port(pl);
        let tid = thread_spawn(mock_pg_rollback_server, pl);
        var pgdb, epg = kboot_orm::db_open_postgres("127.0.0.1", pport, "u", "p", "d");
        assert(!kboot_ddd::is_err(epg));
        assert(!kboot_ddd::is_err(kboot_orm::db_begin(pgdb)));
        assert(kboot_ddd::is_err(kboot_orm::db_commit(pgdb)));
        kboot_orm::db_close(pgdb);
        thread_wait(tid);
    }

    print("kboot_orm tests passed");
}
