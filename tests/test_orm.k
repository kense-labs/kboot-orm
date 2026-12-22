import std;
import kboot_orm from "..";
import kboot_ddd;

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

fn main() {
    check_statement_reuse();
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
    var bad_ev = kboot_orm::ClaimedOutboxEvent { .. };
    var bad_pay: u8[>..] = [];
    let _, e_neg_lease = kboot_orm::outbox_claim_next(db, 1000, 0, bad_ev, bad_pay);
    assert(kboot_ddd::is_err(e_neg_lease));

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
    assert(kboot_orm::pg_parse_url("postgresql://example:s%40cr3t@10.0.0.5:15432/example_db?sslmode=disable", u_h, u_p, u_u, u_pw, u_db));
    assert(u_h[..] == "10.0.0.5" && u_p == 15432 && u_u[..] == "example" && u_pw[..] == "s@cr3t" && u_db[..] == "example_db");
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
    kboot_orm::db_close(db_mem);
    let _, e_bad_pg = kboot_orm::db_open_url("postgresql://bad_url_no_db");
    assert(kboot_ddd::is_err(e_bad_pg));

    print("kboot_orm tests passed");
}

fn check_statement_reuse() {
    let db, err = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(err));
    defer kboot_orm::db_close(db);
    var held: u64[65] = [0; 65];
    for i in 65 {
        held[i] = kboot_orm::sqlite_prepare_fast(db.handle, "SELECT ?");
        assert(held[i] != 0);
        assert(kboot_orm::sqlite_bind_int(held[i], 1, i) == 0);
    }
    for i in 65 {
        assert(kboot_orm::sqlite_step(held[i]) == kboot_orm::SQLITE_ROW);
        assert(kboot_orm::sqlite_col_int(held[i], 0) == i);
        kboot_orm::sqlite_finalize(held[i]);
    }
    let hits = kboot_orm::db_cache_hits(db);
    for i in 65 {
        held[i] = kboot_orm::sqlite_prepare_fast(db.handle, "SELECT ?");
        assert(held[i] != 0);
    }
    assert(kboot_orm::db_cache_hits(db) == hits + 64);
    for i in 65 { kboot_orm::sqlite_finalize(held[i]); }
    for i in 80 {
        let sql = str("SELECT ", i, ";  ");
        let first = kboot_orm::sqlite_prepare_fast(db.handle, sql[..]);
        assert(first != 0);
        assert(kboot_orm::cached_sql_matches(first, sql[..]));
        assert(!kboot_orm::cached_sql_matches(first, "SELECT"));
        assert(!kboot_orm::cached_sql_matches(first, str(sql[..], "SELECT 1")[..]));
        kboot_orm::sqlite_finalize(first);
        let before = kboot_orm::db_cache_hits(db);
        let again = kboot_orm::sqlite_prepare_fast(db.handle, sql[..]);
        assert(kboot_orm::db_cache_hits(db) == before + 1);
        assert(kboot_orm::sqlite_step(again) == kboot_orm::SQLITE_ROW);
        assert(kboot_orm::sqlite_col_int(again, 0) == i);
        kboot_orm::sqlite_finalize(again);
    }
}
