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

    print("kboot_orm tests passed");
}
