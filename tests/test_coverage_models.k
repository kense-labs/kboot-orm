import std;
import os;
import net;
import kboot_orm from "..";
import kboot_ddd;
import tls;

@kboot_orm::Table("coverage_orders")
struct kboot_models::CoverageOrder {
    @kboot_orm::PrimaryKey
    @kboot_orm::Column("id", "TEXT", false)
    id: u8[..63] = "",

    @kboot_orm::Indexed
    @kboot_orm::Column("email", "TEXT", false)
    email: u8[..127] = "",

    @kboot_orm::Column("amount", "INTEGER", false)
    amount: i64 = 0,
}

@kboot_orm::Table("coverage_keys")
struct kboot_models::CoverageKey {
    @kboot_orm::PrimaryKey
    @kboot_orm::Column("id", "TEXT", false)
    id: u8[..63] = "",
}

thread_fn cleartext_pg_server(lfd: i64) {
    for _ in 2 {
        let cfd = net::accept(lfd, 5000);
        if cfd <= 0 { break; }
        let _ = net::set_timeout(cfd, 3000, 3000);
        var buf: u8[>..] = [];
        if net::read(cfd, buf, 4096) > 0 {
            var auth: u8[9] = ['R', 0, 0, 0, 8, 0, 0, 0, 3];
            let _ = net::write_all(cfd, auth[..]);
            buf.clear();
            if net::read(cfd, buf, 4096) > 0 {
                var ready: u8[15] = ['R', 0, 0, 0, 8, 0, 0, 0, 0, 'Z', 0, 0, 0, 5, 'I'];
                let _ = net::write_all(cfd, ready[..]);
            }
        }
        net::close(cfd);
    }
    net::close(lfd);
}

thread_fn ssl_probe_server(lfd: i64) {
    let cfd = net::accept(lfd, 3000);
    if cfd > 0 {
        var req: u8[>..] = [];
        let _ = net::read(cfd, req, 16);
        var yes: u8[1] = ['S'];
        let _ = net::write_all(cfd, yes[..]);
        net::close(cfd);
    }
    net::close(lfd);
}

fn main() {
    let db, open_err = kboot_orm::db_open_sqlite(":memory:");
    assert(!kboot_ddd::is_err(open_err));
    defer kboot_orm::db_close(db);

    assert(!kboot_ddd::is_err(kboot_orm::init_framework_tables(db)));
    assert(!kboot_ddd::is_err(kboot_orm::init_cache_and_lock_tables(db)));

    // Exercise the low-level lock and job primitives against their real tables.
    let first_epoch = kboot_orm::sqlite_lock_acquire_fast(db.handle, "fast-lock", "tok-a", 2000, 1000);
    assert(first_epoch == 1);
    assert(kboot_orm::sqlite_lock_acquire_fast(db.handle, "fast-lock", "tok-b", 3000, 1001) == 0);
    assert(kboot_orm::sqlite_lock_acquire_fast(db.handle, "fast-lock", "tok-b", 3000, 3000) == 2);
    assert(kboot_orm::sqlite_lock_release_fast(db.handle, "fast-lock", "tok-b", 2) == 1);
    assert(!kboot_ddd::is_err(kboot_orm::db_exec(db, "CREATE TABLE _kboot_jobs (id TEXT PRIMARY KEY, queue TEXT, job_name TEXT, payload_json TEXT, status TEXT, attempts INTEGER, max_retries INTEGER, lease_epoch INTEGER, lease_expires_at_ms INTEGER, batch_id TEXT, chain_next_id TEXT, available_at_ms INTEGER, reserved_at_ms INTEGER, completed_at_ms INTEGER, created_at_ms INTEGER);")));
    assert(kboot_orm::sqlite_job_enqueue_fast(db.handle, "job_cov", "q_cov", "worker", "{}", 2, "", 0, 1) == 0);
    var job_meta: i64[3] = [0; 3]; var jid: u8[>..] = []; var jname: u8[>..] = [];
    var jpay: u8[>..] = []; var jbatch: u8[>..] = []; var jnext: u8[>..] = [];
    assert(kboot_orm::sqlite_job_claim_fast(db.handle, "q_cov", 1, 100, job_meta, jid, jname, jpay, jbatch, jnext) == 1);
    assert(jid[..] == "job_cov" && job_meta[0] == 1 && job_meta[2] == 1);
    assert(kboot_orm::sqlite_job_complete_fast(db.handle, "job_cov", 1, 200) == 1);

    var indexes: u8[>..] = [];
    kboot_orm::create_indexes_sql<kboot_models::CoverageOrder>(indexes);
    assert(find(indexes, "CREATE INDEX IF NOT EXISTS idx_coverage_orders_email") >= 0);
    let migrated, migrate_err = kboot_orm::auto_migrate_models(db);
    assert(!kboot_ddd::is_err(migrate_err) && migrated >= 1);

    let first = kboot_models::CoverageOrder { id: "ord_1", email: "one@example.com", amount: 100 };
    assert(!kboot_ddd::is_err(kboot_orm::insert_model(db, first)));
    let second = kboot_models::CoverageOrder { id: "ord_2", email: "two@example.com", amount: 200 };
    assert(!kboot_ddd::is_err(kboot_orm::insert_model(db, second)));
    let key = kboot_models::CoverageKey { id: "key_1" };
    assert(!kboot_ddd::is_err(kboot_orm::insert_model(db, key)));
    assert(!kboot_ddd::is_err(kboot_orm::upsert_model(db, key)));

    var row_json: u8[>..] = [];
    let found_json, find_json_err = kboot_orm::find_by_id_json<kboot_models::CoverageOrder>(db, "ord_1", row_json);
    assert(found_json && !kboot_ddd::is_err(find_json_err));
    assert(find(row_json, "one@example.com") >= 0);

    var hydrated = kboot_models::CoverageOrder { .. };
    let found, find_err = kboot_orm::find_by_id<kboot_models::CoverageOrder>(db, "ord_1", hydrated);
    assert(found && !kboot_ddd::is_err(find_err) && hydrated.amount == 100);
    var missing_json: u8[>..] = [];
    let missing_found_json, missing_json_err = kboot_orm::find_by_id_json<kboot_models::CoverageOrder>(db, "missing", missing_json);
    assert(!missing_found_json && !kboot_ddd::is_err(missing_json_err));
    var missing_model = kboot_models::CoverageOrder { id: "missing" };
    let missing_found, missing_find_err = kboot_orm::find_by_id<kboot_models::CoverageOrder>(db, "missing", missing_model);
    assert(!missing_found && !kboot_ddd::is_err(missing_find_err));
    let missing_update, missing_update_err = kboot_orm::update_model(db, missing_model);
    assert(!missing_update && !kboot_ddd::is_err(missing_update_err));
    assert(kboot_ddd::is_err(kboot_orm::insert_model(db, first)));
    hydrated.amount = 125;
    let updated, update_err = kboot_orm::update_model(db, hydrated);
    assert(updated && !kboot_ddd::is_err(update_err));
    assert(kboot_orm::count_models<kboot_models::CoverageOrder>(db) == 2);

    var page: u8[>..] = [];
    let page_count, page_err = kboot_orm::paginate_model_json<kboot_models::CoverageOrder>(db, "id", false, 1, 1, page);
    assert(page_count == 1 && !kboot_ddd::is_err(page_err));
    var manifest: u8[>..] = [];
    kboot_orm::models_manifest_json(manifest);
    assert(find(manifest, "coverage_orders") >= 0);

    let deleted, delete_err = kboot_orm::delete_by_id<kboot_models::CoverageOrder>(db, "ord_2");
    assert(deleted && !kboot_ddd::is_err(delete_err));

    let applied, migration_err = kboot_orm::run_migration(db, "001", "coverage", "CREATE TABLE coverage_migration (id INTEGER PRIMARY KEY);");
    assert(applied && !kboot_ddd::is_err(migration_err));
    let applied_down, migration_down_err = kboot_orm::run_migration(db, "002", "coverage_down", "CREATE TABLE coverage_migration2 (id INTEGER PRIMARY KEY);");
    assert(applied_down && !kboot_ddd::is_err(migration_down_err));
    let rolled_back, rollback_err = kboot_orm::rollback_migration(db, "002", "DROP TABLE coverage_migration2;");
    assert(rolled_back && !kboot_ddd::is_err(rollback_err));
    var migrations: u8[>..] = [];
    let migration_count, list_err = kboot_orm::list_migrations_json(db, migrations);
    assert(migration_count >= 1 && !kboot_ddd::is_err(list_err));

    var ver: u8[>..] = [];
    var name: u8[>..] = [];
    assert(kboot_orm::parse_migration_filename("V002__add_index.sql", ver, name));
    assert(ver[..] == "002" && name[..] == "add_index");
    assert(!kboot_orm::parse_migration_filename("Vx__bad.sql", ver, name));
    assert(kboot_orm::orm_str_gt("b", "a"));
    assert(!kboot_orm::orm_str_gt("a", "a"));

    var bad_table_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(bad_table_qb, "bad;table");
    let _, bad_table_err = kboot_orm::qb_count(db, bad_table_qb);
    assert(kboot_ddd::is_err(bad_table_err));
    var bad_col_qb = kboot_orm::QueryBuilder { .. };
    kboot_orm::qb_from(bad_col_qb, "coverage_orders");
    kboot_orm::qb_where_in(bad_col_qb, "email;drop", "one@example.com");
    let _, bad_col_err = kboot_orm::qb_count(db, bad_col_qb);
    assert(kboot_ddd::is_err(bad_col_err));

    assert(!kboot_ddd::is_err(kboot_orm::cache_put(db, "expired", "1", 1, 100)));
    assert(kboot_orm::cache_prune_expired(db, 101) == 1);
    var lock = kboot_orm::DistributedLock { .. };
    let acquired, lock_err = kboot_orm::lock_acquire(db, "coverage-lock", 5000, 1000, lock);
    assert(acquired && !kboot_ddd::is_err(lock_err));
    assert(kboot_orm::lock_fence_check(db, lock, 1001));
    let renewed, renew_err = kboot_orm::lock_renew(db, lock, 5000, 1001);
    assert(renewed && !kboot_ddd::is_err(renew_err));
    let released, release_err = kboot_orm::lock_release(db, lock);
    assert(released && !kboot_ddd::is_err(release_err));

    var tmp_dir: u8[>..] = [];
    assert(create_temp_dir("kboot-orm-coverage-", tmp_dir));
    defer { let _ = remove_dir_all(tmp_dir[..]); }
    let migration_path = str(tmp_dir[..], "/V003__coverage.sql");
    assert(write_file(migration_path, "CREATE TABLE coverage_dir (id INTEGER PRIMARY KEY);"));
    let migration_path_late = str(tmp_dir[..], "/V010__late.sql");
    assert(write_file(migration_path_late, "CREATE TABLE coverage_late (id INTEGER PRIMARY KEY);"));
    let migration_path_early = str(tmp_dir[..], "/V009__early.sql");
    assert(write_file(migration_path_early, "CREATE TABLE coverage_early (id INTEGER PRIMARY KEY);"));
    let backup_path = str(tmp_dir[..], "/coverage-backup.db");
    assert(!kboot_ddd::is_err(kboot_orm::db_backup_to_file(db, backup_path[..])));
    assert(!kboot_ddd::is_err(kboot_orm::db_restore_from_file(db, backup_path[..])));
    var applied_dir: i64 = 0;
    var skipped_dir: i64 = 0;
    var report: u8[>..] = [];
    let dir_ok, dir_err = kboot_orm::run_migration_dir(db, tmp_dir[..], false, applied_dir, skipped_dir, report);
    assert(dir_ok && !kboot_ddd::is_err(dir_err) && applied_dir == 3);
    var dry_applied: i64 = 0; var dry_skipped: i64 = 0; var dry_report: u8[>..] = [];
    let dry_ok, dry_err = kboot_orm::run_migration_dir(db, tmp_dir[..], true, dry_applied, dry_skipped, dry_report);
    assert(dry_ok && !kboot_ddd::is_err(dry_err) && dry_applied == 0 && dry_skipped == 3 && find(dry_report, "[ok]") >= 0);
    var missing_applied: i64 = 0; var missing_skipped: i64 = 0; var missing_report: u8[>..] = [];
    let missing_ok, missing_err = kboot_orm::run_migration_dir(db, "/missing-kboot-orm-migrations", false, missing_applied, missing_skipped, missing_report);
    assert(!missing_ok && kboot_ddd::is_err(missing_err));

    var host: u8[>..] = []; var user: u8[>..] = []; var pass: u8[>..] = []; var dbname: u8[>..] = [];
    var port: i32 = 0;
    assert(kboot_orm::pg_parse_url("postgres://u:p@127.0.0.1:1/db%5Fname", host, port, user, pass, dbname));
    assert(host[..] == "127.0.0.1" && port == 1 && user[..] == "u" && pass[..] == "p" && dbname[..] == "db_name");
    assert(!kboot_orm::pg_parse_url("sqlite://bad", host, port, user, pass, dbname));
    var translated: u8[>..] = [];
    kboot_orm::pg_translate_sql("PRAGMA journal_mode=WAL", translated);
    assert(translated[..] == "SELECT 1");
    kboot_orm::pg_translate_sql(" INSERT OR IGNORE INTO t VALUES (?, 'it''s', \"a\"\"b\") /* block ? */ -- line ?\n", translated);
    assert(find(translated, "$1") >= 0 && find(translated, "ON CONFLICT DO NOTHING") >= 0);
    kboot_orm::pg_translate_sql("SELECT ? /* a ? */ , '?' -- ?\n", translated);
    assert(find(translated, "$1") >= 0 && find(translated, "/* a ? */") >= 0);
    var long_sql: u8[>..] = [];
    long_sql.append("SELECT 1 /*");
    for _ in 600 { long_sql.push('x'); }
    long_sql.append("*/");
    let long_stmt, long_stmt_err = kboot_orm::db_prepare(db, long_sql[..]);
    assert(long_stmt != 0 && !kboot_ddd::is_err(long_stmt_err));
    kboot_orm::sqlite_finalize(long_stmt);
    var startup: u8[>..] = [];
    assert(kboot_orm::pg_build_startup("u", "db", startup));
    kboot_orm::pg_build_password("pw", startup);
    kboot_orm::pg_build_query("SELECT 1", startup);
    var sasl: u8[>..] = [];
    kboot_orm::pg_build_sasl_initial("SCRAM-SHA-256", "n,,n=user,r=nonce", sasl);
    kboot_orm::pg_build_sasl_response("c=biws,r=nonce,p=proof", sasl);
    assert(kboot_orm::pg_check_ready("Z\x00\x00\x00\x05I") >= 0);
    assert(kboot_orm::pg_exec_simple(-1, "SELECT 1", translated) < 0);
    assert(kboot_orm::pg_exec_wire(-1, "", translated) < 0);
    assert(kboot_orm::pg_connect("127.0.0.1", 1, "u", "p", "db", 10) <= 0);
    assert(kboot_orm::pg_connect_scram_only("127.0.0.1", 1, "u", "p", "db", 10) <= 0);
    let pg_db, pg_err = kboot_orm::db_open_url("postgres://u:p@127.0.0.1:1/db");
    assert(kboot_ddd::is_err(pg_err) && pg_db.handle == 0);
    let clear_lfd = net::listen_tcp("127.0.0.1", 0);
    let clear_tid = thread_spawn(cleartext_pg_server, clear_lfd);
    let clear_sock = kboot_orm::pg_connect("127.0.0.1", net::local_port(clear_lfd), "u", "pw", "db", 3000);
    assert(clear_sock > 0);
    net::close(clear_sock);
    let scram_only_sock = kboot_orm::pg_connect_scram_only("127.0.0.1", net::local_port(clear_lfd), "u", "pw", "db", 3000);
    assert(scram_only_sock <= 0);
    thread_wait(clear_tid);
    var typed_rows: kboot_models::CoverageOrder[>..<] = [];
    let typed_count, typed_err = kboot_orm::query_as<kboot_models::CoverageOrder>(db, "SELECT id,email,amount FROM coverage_orders", typed_rows);
    assert(typed_count >= 0 && !kboot_ddd::is_err(typed_err));
    var typed_one = kboot_models::CoverageOrder { .. };
    let one_ok, one_err = kboot_orm::query_one_as_p1<kboot_models::CoverageOrder>(db, "SELECT id,email,amount FROM coverage_orders WHERE id=?", "ord_1", typed_one);
    assert(one_ok && !kboot_ddd::is_err(one_err));
    var typed_rows2: kboot_models::CoverageOrder[>..<] = [];
    let _, _ = kboot_orm::query_as_p1<kboot_models::CoverageOrder>(db, "SELECT id,email,amount FROM coverage_orders WHERE email=?", "one@example.com", typed_rows2);
    var typed_rows3: kboot_models::CoverageOrder[>..<] = [];
    let _, _ = kboot_orm::query_as_p2<kboot_models::CoverageOrder>(db, "SELECT id,email,amount FROM coverage_orders WHERE id=? OR email=?", "ord_1", "one@example.com", typed_rows3);
    var empty_one = kboot_models::CoverageOrder { .. };
    let _, _ = kboot_orm::query_one_as_p1<kboot_models::CoverageOrder>(db, "SELECT id,email,amount FROM coverage_orders WHERE id=?", "missing", empty_one);
    var ppool = kboot_orm::pg_async_pool_open("127.0.0.1", 1, "u", "p", "db", 1, true);
    var active: i64 = 0; var idle: i64 = 0; var checkouts: i64 = 0; var stale: i64 = 0;
    kboot_orm::pg_async_pool_stats(ppool, active, idle, checkouts, stale);
    assert(ppool.ptr != 0 && active == 0);
    let pl = kboot_orm::pg_async_pool_acquire(ppool, 10).join();
    assert(!pl.active);
    kboot_orm::pg_async_pool_close(ppool);
    var pg_invalid = kboot_orm::PgAsyncConn { .. };
    var pg_out: u8[>..] = [];
    assert(kboot_orm::pg_exec_simple_async(pg_invalid, "SELECT 1", pg_out, 1).join() < 0);
    let invalid_tx = kboot_orm::pg_async_tx_begin(pg_invalid, 1).join();
    assert(!kboot_orm::pg_async_tx_active(invalid_tx));
    assert(!kboot_orm::pg_async_valid(pg_invalid));
    let pg_connect_invalid = kboot_orm::pg_connect_async("127.0.0.1", 1, "u", "p", "db", 10).join();
    assert(pg_connect_invalid.sock <= 0);
    assert(kboot_orm::sqlite_job_claim_fast(db.handle, "q_cov", 1, 100, job_meta, jid, jname, jpay, jbatch, jnext) <= 0);
    assert(kboot_orm::sqlite_job_complete_fast(db.handle, "job_cov", 1, 1) == 0);
    let _, _ = kboot_orm::outbox_reclaim_expired_with_max(db, 1, 1);
    let _, _ = kboot_orm::outbox_reclaim_expired(db, 1);
    var dummy_ev = kboot_orm::ClaimedOutboxEvent { event_id: "missing", lease_epoch: 1, .. };
    let _, _ = kboot_orm::outbox_mark_published(db, dummy_ev);
    let _, _ = kboot_orm::outbox_mark_failed(db, dummy_ev, 1, 1, 1);
    let tx_fail = kboot_orm::db_transaction(db) {
        kboot_ddd::err_validation("rollback", "coverage rollback")
    };
    assert(kboot_ddd::is_err(tx_fail));
    assert(!kboot_ddd::is_err(kboot_orm::cache_put(db, "non-numeric", "abc", 60000, 1000)));
    let _, cache_err = kboot_orm::cache_increment(db, "non-numeric", 1, 60000, 1001);
    assert(!kboot_ddd::is_err(cache_err));
    var released_lock = kboot_orm::DistributedLock { .. };
    let _, _ = kboot_orm::lock_renew(db, released_lock, 1000, 1000);
    var cas_meta = kboot_ddd::aggregate_reconstitute("x", 1, 1, 1, 0);
    let cas_err = kboot_orm::db_cas_version(db, "missing_cas_table", cas_meta);
    assert(kboot_ddd::is_err(cas_err));
    var pool_cfg = kboot_orm::DbPoolConfig { url: "postgres://u:p@127.0.0.1:1/db", max_conns: 1, acquire_timeout_ms: 10, .. };
    var invalid_pool = kboot_orm::db_pool_open_using(pool_cfg);
    assert(invalid_pool.ptr == 0);
    using var stmt_guard = kboot_orm::db_stmt_using(db, "SELECT 1");
    assert(stmt_guard.stmt != 0);
    var no_row = kboot_models::CoverageOrder { .. };
    let _, _ = kboot_orm::query_one_as<kboot_models::CoverageOrder>(db, "SELECT id,email,amount FROM coverage_orders WHERE id='missing'", no_row);
    var one_row = kboot_models::CoverageOrder { .. };
    let one_found, one_find_err = kboot_orm::query_one_as<kboot_models::CoverageOrder>(db, "SELECT id,email,amount FROM coverage_orders WHERE id='ord_1'", one_row);
    assert(one_found && !kboot_ddd::is_err(one_find_err));
    let duplicate_batch: kboot_models::CoverageOrder[1] = [kboot_models::CoverageOrder { id: "ord_1", email: "dup", amount: 1 }];
    let inserted_dup, dup_err = kboot_orm::insert_batch<kboot_models::CoverageOrder>(db, duplicate_batch[..]);
    assert(inserted_dup == 0 && kboot_ddd::is_err(dup_err));
    var malformed_rows: u8[>..] = ['D', 0, 0, 0, 11, 0, 2, 0, 0, 0, 5, 'x'];
    var malformed_json: u8[>..] = [];
    assert(kboot_orm::pg_parse_rows_json(malformed_rows[..], malformed_json) == 1);
    var ext_params: u8[..255][>..<] = [];
    ext_params.push("x");
    assert(kboot_orm::pg_exec_params(-1, "SELECT 1", ext_params, translated) < 0);
    var tls_conn = kboot_orm::PgTlsConn { .. };
    assert(!kboot_orm::pg_tls_valid(tls_conn));
    var tls_ch = tls::Channel { .. };
    assert(!kboot_orm::pg_tls_write_all_async(-1, false, tls_ch, "x", 1).join());
    assert(!kboot_orm::pg_tls_write_all_async(-1, true, tls_ch, "x", 1).join());
    assert(kboot_orm::pg_tls_read_more_async(-1, false, tls_ch, translated, 1).join() <= 0);
    assert(kboot_orm::pg_tls_read_more_async(-1, true, tls_ch, translated, 1).join() <= 0);
    var tls_out = kboot_orm::PgTlsConn { .. };
    var tls_rows: u8[>..] = [];
    assert(kboot_orm::pg_tls_exec_simple_async(tls_out, "SELECT 1", tls_rows, 1).join() < 0);
    assert(kboot_orm::pg_tls_exec_params_async(tls_out, "SELECT 1", "", tls_rows, 1).join() < 0);
    var pg_tls_result = kboot_orm::PgTlsConn { .. };
    let pg_tls_bad = kboot_orm::pg_connect_tls_async("127.0.0.1", 1, "u", "p", "db", kboot_orm::PG_SSL_PREFER, "", 10, true, pg_tls_result).join();
    assert(!pg_tls_bad);
    let ssl_probe_lfd = net::listen_tcp("127.0.0.1", 0);
    let ssl_probe_tid = thread_spawn(ssl_probe_server, ssl_probe_lfd);
    var ssl_probe_conn = kboot_orm::PgTlsConn { .. };
    assert(!kboot_orm::pg_connect_tls_async("127.0.0.1", net::local_port(ssl_probe_lfd), "u", "p", "db", kboot_orm::PG_SSL_PREFER, "", 1000, true, ssl_probe_conn).join());
    thread_wait(ssl_probe_tid);

    let tx_lfd = net::listen_tcp("127.0.0.1", 0);
    let tx_peer = net::connect_tcp("127.0.0.1", net::local_port(tx_lfd), 1000);
    let tx_sock = net::accept(tx_lfd, 1000);
    net::close(tx_peer);
    var begin_conn = kboot_orm::PgAsyncConn { sock: tx_sock };
    let begin_fail = kboot_orm::pg_async_tx_begin(begin_conn, 10).join();
    assert(!kboot_orm::pg_async_tx_active(begin_fail));
    var failed_tx = kboot_orm::PgAsyncTxGuard { sock: tx_sock, active: true, timeout_ms: 10, .. };
    assert(!kboot_orm::pg_async_tx_commit(failed_tx).join() && kboot_orm::pg_async_tx_is_dirty(failed_tx));
    net::close(tx_sock); net::close(tx_lfd);
    let pg_scram_bad = kboot_orm::pg_connect_scram_only_async("127.0.0.1", 1, "u", "p", "db", 10).join();
    assert(pg_scram_bad.sock <= 0);
}
