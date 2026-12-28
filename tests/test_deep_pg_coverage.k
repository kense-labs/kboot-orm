import std;
import net;
import kboot_orm from "..";
import kboot_ddd;

fn be32(out: u8[>..]&, v: i64) {
    out.push(((v >> 24) & 0xff) as! u8);
    out.push(((v >> 16) & 0xff) as! u8);
    out.push(((v >> 8) & 0xff) as! u8);
    out.push((v & 0xff) as! u8);
}

fn be16(out: u8[>..]&, v: i64) {
    out.push(((v >> 8) & 0xff) as! u8);
    out.push((v & 0xff) as! u8);
}

fn row_frames(out: u8[>..]&) {
    var tb: u8[>..] = [];
    be16(tb, 3);
    tb.append("id"); tb.push(0); for _ in 18 { tb.push(0); }
    tb.append("name"); tb.push(0); for _ in 18 { tb.push(0); }
    tb.append("note"); tb.push(0); for _ in 18 { tb.push(0); }
    out.push('T'); be32(out, 4 + tb.len); out.append(tb[..]);
    var db: u8[>..] = [];
    be16(db, 3);
    be32(db, 1); db.append("1");
    be32(db, 5); db.append("alice");
    db.push(0xff); db.push(0xff); db.push(0xff); db.push(0xff);
    out.push('D'); be32(out, 4 + db.len); out.append(db[..]);
    out.push('C'); be32(out, 13); out.append("SELECT 1"); out.push(0);
    out.push('Z'); be32(out, 5); out.push('I');
}

thread_fn deep_pg_server(lfd: i64) {
    let cfd = net::accept(lfd, 5000);
    if cfd <= 0 { net::close(lfd); return; }
    let _ = net::set_timeout(cfd, 5000, 5000);
    var buf: u8[>..] = [];
    if net::read(cfd, buf, 4096) <= 0 { net::close(cfd); net::close(lfd); return; }
    var auth: u8[>..] = [];
    let mechs = "SCRAM-SHA-256\0\0";
    auth.push('R'); be32(auth, 8 + mechs.len); be32(auth, 10); auth.append(mechs);
    let _ = net::write_all(cfd, auth[..]);
    buf.clear();
    if net::read(cfd, buf, 4096) <= 0 { net::close(cfd); net::close(lfd); return; }
    let ri = find(buf[..], "n,,n=,r=");
    if ri < 0 { net::close(cfd); net::close(lfd); return; }
    var nonce: u8[>..] = [];
    nonce.append(buf[ri + 8..]);
    var bare: u8[>..] = []; format(bare, "n=,r=", nonce[..]);
    var first: u8[>..] = []; format(first, "r=", nonce[..], "SERVER,s=c2FsdDEyMzQ1Njc4,i=4096");
    var sf: u8[>..] = []; sf.push('R'); be32(sf, 8 + first.len); be32(sf, 11); sf.append(first[..]);
    let _ = net::write_all(cfd, sf[..]);
    buf.clear();
    if net::read(cfd, buf, 4096) <= 0 { net::close(cfd); net::close(lfd); return; }
    var final_msg: u8[>..] = []; var sig: u8[>..] = [];
    let _ = kboot_orm::pg_scram_compute_final("pw", nonce[..], bare[..], first[..], final_msg, sig);
    var ok: u8[>..] = [];
    ok.push('R'); be32(ok, 8 + sig.len + 2); be32(ok, 12); ok.append("v="); ok.append(sig[..]);
    ok.push('R'); be32(ok, 8); be32(ok, 0);
    ok.push('Z'); be32(ok, 5); ok.push('I');
    let _ = net::write_all(cfd, ok[..]);
    for _ in 16 {
        buf.clear();
        if net::read(cfd, buf, 8192) <= 0 { break; }
        var reply: u8[>..] = [];
        if buf.len > 0 && buf[0] == 'E' {
            reply.push('E'); be32(reply, 12); reply.append("SERROR\0\0\0\0");
            reply.push('Z'); be32(reply, 5); reply.push('I');
        } else {
            row_frames(reply);
        }
        let _ = net::write_all(cfd, reply[..]);
    }
    net::close(cfd);
    net::close(lfd);
}

thread_fn async_dispose_server(lfd: i64) {
    let cfd = net::accept(lfd, 3000);
    if cfd > 0 {
        var buf: u8[>..] = [];
        let _ = net::read(cfd, buf, 64);
        net::close(cfd);
    }
    net::close(lfd);
}

thread_fn deep_pg_drop_server(lfd: i64) {
    let cfd = net::accept(lfd, 5000);
    if cfd <= 0 { net::close(lfd); return; }
    let _ = net::set_timeout(cfd, 3000, 3000);
    var buf: u8[>..] = [];
    if net::read(cfd, buf, 4096) <= 0 { net::close(cfd); net::close(lfd); return; }
    var auth: u8[>..] = [];
    let mechs = "SCRAM-SHA-256\0\0";
    auth.push('R'); be32(auth, 8 + mechs.len); be32(auth, 10); auth.append(mechs);
    let _ = net::write_all(cfd, auth[..]);
    buf.clear();
    if net::read(cfd, buf, 4096) <= 0 { net::close(cfd); net::close(lfd); return; }
    let ri = find(buf[..], "n,,n=,r=");
    if ri < 0 { net::close(cfd); net::close(lfd); return; }
    var nonce: u8[>..] = []; nonce.append(buf[ri + 8..]);
    var bare: u8[>..] = []; format(bare, "n=,r=", nonce[..]);
    var first: u8[>..] = []; format(first, "r=", nonce[..], "SERVER,s=c2FsdDEyMzQ1Njc4,i=4096");
    var sf: u8[>..] = []; sf.push('R'); be32(sf, 8 + first.len); be32(sf, 11); sf.append(first[..]);
    let _ = net::write_all(cfd, sf[..]);
    buf.clear();
    if net::read(cfd, buf, 4096) <= 0 { net::close(cfd); net::close(lfd); return; }
    var final_msg: u8[>..] = []; var sig: u8[>..] = [];
    let _ = kboot_orm::pg_scram_compute_final("pw", nonce[..], bare[..], first[..], final_msg, sig);
    var ok: u8[>..] = [];
    ok.push('R'); be32(ok, 8 + sig.len + 2); be32(ok, 12); ok.append("v="); ok.append(sig[..]);
    ok.push('R'); be32(ok, 8); be32(ok, 0);
    ok.push('Z'); be32(ok, 5); ok.push('I');
    let _ = net::write_all(cfd, ok[..]);
    net::close(cfd);
    net::close(lfd);
}

fn main() {
    let lfd = net::listen_tcp("127.0.0.1", 0);
    assert(lfd > 0);
    let port = net::local_port(lfd);
    let tid = thread_spawn(deep_pg_server, lfd);
    let db, open_err = kboot_orm::db_open_postgres("127.0.0.1", port, "u", "pw", "db");
    assert(!kboot_ddd::is_err(open_err) && db.handle != 0);
    var out: u8[>..] = [];
    assert(kboot_orm::db_exec(db, "SELECT 1").is_ok());
    assert(kboot_orm::db_query_rows_json(db, "SELECT 1", out) >= 0);
    assert(kboot_orm::db_begin(db).is_ok());
    assert(kboot_orm::db_begin(db).is_ok());
    assert(kboot_orm::db_commit(db).is_ok());
    assert(kboot_orm::db_rollback(db).is_ok());
    var stmt, stmt_err = kboot_orm::db_prepare(db, "SELECT id,name,note FROM users WHERE id=?");
    assert(!kboot_ddd::is_err(stmt_err) && stmt != 0);
    assert(kboot_orm::pg_stmt_bind_text(stmt, 1, "1") == kboot_orm::SQLITE_OK);
    assert(kboot_orm::pg_stmt_bind_int(stmt, 2, 2) == kboot_orm::SQLITE_OK);
    assert(kboot_orm::pg_stmt_bind_real(stmt, 3, 2.5) == kboot_orm::SQLITE_OK);
    assert(kboot_orm::pg_stmt_bind_null(stmt, 4) == kboot_orm::SQLITE_OK);
    let step = kboot_orm::sqlite_step(stmt);
    assert(step == kboot_orm::SQLITE_ROW || step == kboot_orm::SQLITE_DONE);
    var name: u8[>..] = [];
    let _ = kboot_orm::sqlite_col_name(stmt, 1, name);
    let _ = kboot_orm::sqlite_col_text(stmt, 1, name);
    let _ = kboot_orm::sqlite_col_int(stmt, 0);
    let _ = kboot_orm::sqlite_col_real(stmt, 0);
    let _ = kboot_orm::sqlite_col_type(stmt, 0);
    let _ = kboot_orm::sqlite_col_count(stmt);
    kboot_orm::sqlite_reset(stmt);
    kboot_orm::sqlite_finalize(stmt);

    // Fill the Pure-K PostgreSQL statement arena, then finalize one live
    // statement to force compaction and relocation of all remaining metadata.
    var giant_sql: u8[>..] = [];
    for _ in 30000 { giant_sql.push('x'); }
    var giant_stmts: u64[>..] = [];
    for _ in 80 {
        let gst, ge = kboot_orm::db_prepare(db, giant_sql[..]);
        assert(!kboot_ddd::is_err(ge) && gst != 0);
        giant_stmts.push(gst);
    }
    for i in giant_stmts.len { kboot_orm::sqlite_finalize(giant_stmts[i]); }
    var full_stmts: u64[>..] = [];
    for _ in 128 {
        let fst, fe = kboot_orm::db_prepare(db, "SELECT 1");
        assert(!kboot_ddd::is_err(fe) && fst != 0);
        full_stmts.push(fst);
    }
    let full_fail, full_fail_err = kboot_orm::db_prepare(db, "SELECT 2");
    assert(full_fail == 0 && kboot_ddd::is_err(full_fail_err));
    for i in full_stmts.len { kboot_orm::sqlite_finalize(full_stmts[i]); }
    let invalid_stmt, invalid_stmt_err = kboot_orm::db_prepare(db, "SELECT\0invalid");
    assert(invalid_stmt == 0 && kboot_ddd::is_err(invalid_stmt_err));
    let stale_stmt, stale_stmt_err = kboot_orm::db_prepare(db, "SELECT 1");
    assert(stale_stmt != 0 && !kboot_ddd::is_err(stale_stmt_err));
    kboot_orm::db_close(db);
    assert(kboot_orm::sqlite_step(stale_stmt) != kboot_orm::SQLITE_ROW);
    kboot_orm::sqlite_finalize(stale_stmt);
    thread_wait(tid);

    // A server-side close after authentication drives the synchronous retry
    // and fail-closed transport branches.
    let drop_lfd = net::listen_tcp("127.0.0.1", 0);
    let drop_tid = thread_spawn(deep_pg_drop_server, drop_lfd);
    let drop_db, drop_err = kboot_orm::db_open_postgres("127.0.0.1", net::local_port(drop_lfd), "u", "pw", "db");
    assert(!kboot_ddd::is_err(drop_err) && drop_db.handle > 0);
    assert(kboot_ddd::is_err(kboot_orm::db_exec(drop_db, "SELECT 1")));
    var drop_msg: u8[>..] = [];
    assert(kboot_orm::sqlite_errmsg(drop_db.handle, drop_msg) == 1 && drop_msg.len > 0);
    assert(kboot_orm::sqlite_changes(drop_db.handle) == 0);
    kboot_orm::db_close(drop_db);
    thread_wait(drop_tid);

    // Exercise the async SCRAM client, extended query path, and transaction guard
    // against the same live PostgreSQL wire fixture.
    let a_lfd = net::listen_tcp("127.0.0.1", 0);
    assert(a_lfd > 0);
    let a_tid = thread_spawn(deep_pg_server, a_lfd);
    let a_conn = kboot_orm::pg_connect_async("127.0.0.1", net::local_port(a_lfd), "u", "pw", "db", 3000).join();
    assert(a_conn.sock > 0);
    var a_rows: u8[>..] = [];
    assert(kboot_orm::pg_exec_simple_async(a_conn, "SELECT 1", a_rows, 3000).join() >= 0);
    var packed: u8[>..] = [];
    kboot_orm::pg_params_push(packed, "1");
    assert(kboot_orm::pg_exec_params_async(a_conn, "SELECT $1", packed[..], a_rows, 3000).join() >= 0);
    let tx = kboot_orm::pg_async_tx_begin(a_conn, 3000).join();
    assert(kboot_orm::pg_async_tx_active(tx));
    assert(kboot_orm::pg_async_tx_commit(tx).join());
    let tx2 = kboot_orm::pg_async_tx_begin(a_conn, 3000).join();
    assert(kboot_orm::pg_async_tx_active(tx2));
    assert(kboot_orm::pg_async_tx_rollback(tx2).join());
    net::close(a_conn.sock);
    thread_wait(a_tid);

    // The TLS facade also supports a deliberate cleartext mode. This live
    // path exercises its shared SCRAM/query machinery without requiring a
    // certificate fixture.
    let t_lfd = net::listen_tcp("127.0.0.1", 0);
    assert(t_lfd > 0);
    let t_tid = thread_spawn(deep_pg_server, t_lfd);
    var tls_conn = kboot_orm::PgTlsConn { .. };
    assert(kboot_orm::pg_connect_tls_async("127.0.0.1", net::local_port(t_lfd), "u", "pw", "db",
        kboot_orm::PG_SSL_DISABLE, "", 3000, true, tls_conn).join());
    var tls_rows: u8[>..] = [];
    assert(kboot_orm::pg_tls_exec_simple_async(tls_conn, "SELECT 1", tls_rows, 3000).join() >= 0);
    assert(kboot_orm::pg_tls_exec_params_async(tls_conn, "SELECT $1", packed[..], tls_rows, 3000).join() >= 0);
    kboot_orm::dispose(tls_conn);
    thread_wait(t_tid);

    // Let the pool create a connection through its empty-slot path.
    let p_lfd = net::listen_tcp("127.0.0.1", 0);
    assert(p_lfd > 0);
    let p_tid = thread_spawn(deep_pg_server, p_lfd);
    var connect_pool = kboot_orm::pg_async_pool_open("127.0.0.1", net::local_port(p_lfd), "u", "pw", "db", 1, false);
    let connect_lease = kboot_orm::pg_async_pool_acquire(connect_pool, 3000).join();
    assert(connect_lease.active && connect_lease.conn.sock > 0);
    assert(kboot_orm::pg_async_lease_release(connect_lease));
    kboot_orm::pg_async_pool_close(connect_pool);
    thread_wait(p_tid);

    // Cover the synchronous DbPool PostgreSQL tenant bind and session reset.
    let pool_lfd = net::listen_tcp("127.0.0.1", 0);
    assert(pool_lfd > 0);
    let pool_tid = thread_spawn(deep_pg_server, pool_lfd);
    var pool_url: u8[>..] = [];
    format(pool_url, "postgres://u:pw@127.0.0.1:", net::local_port(pool_lfd), "/db");
    var pg_pool, pool_err = kboot_orm::db_pool_open(kboot_orm::DbPoolConfig { url: pool_url[..], max_conns: 1, reset_on_release: true, .. });
    assert(!kboot_ddd::is_err(pool_err) && pg_pool.ptr != 0);
    var pooled = kboot_orm::PooledConn { .. };
    assert(!kboot_ddd::is_err(kboot_orm::db_pool_acquire(pg_pool, pooled)));
    let scope = kboot_ddd::project_scope_new("org", "project", "actor", 1, "req");
    assert(!kboot_ddd::is_err(kboot_orm::db_pool_bind_tenant(pooled, scope)));
    assert(kboot_orm::db_pool_release(pg_pool, pooled));
    kboot_orm::db_pool_close(pg_pool);
    thread_wait(pool_tid);

    // Reuse an injected idle socket to cover the generation-fenced async pool.
    let pair_lfd = net::listen_tcp("127.0.0.1", 0);
    let pair_client = net::connect_tcp("127.0.0.1", net::local_port(pair_lfd), 1000);
    let pair_idle = net::accept(pair_lfd, 1000);
    var apool = kboot_orm::pg_async_pool_open("127.0.0.1", 1, "u", "pw", "db", 1, true);
    assert(kboot_orm::pg_async_pool_add_idle_sock(apool, pair_idle));
    let lease = kboot_orm::pg_async_pool_acquire(apool, 100).join();
    assert(lease.active && lease.conn.sock == pair_idle);
    var pact: i64 = 0; var pidle: i64 = 0; var pcheck: i64 = 0; var pstale: i64 = 0;
    kboot_orm::pg_async_pool_stats(apool, pact, pidle, pcheck, pstale);
    assert(pact == 1 && pidle == 0 && pcheck == 1);
    assert(kboot_orm::pg_async_lease_release(lease));
    kboot_orm::pg_async_pool_stats(apool, pact, pidle, pcheck, pstale);
    assert(pact == 0 && pidle == 1);
    kboot_orm::pg_async_pool_close(apool);
    net::close(pair_client);
    net::close(pair_lfd);
    var empty_pool = kboot_orm::PgAsyncPool { .. };
    kboot_orm::pg_async_pool_stats(empty_pool, pact, pidle, pcheck, pstale);
    assert(pact == 0 && pidle == 0);

    // Closed-pool guards reject new idle sockets and acquisitions while an
    // existing lease drains safely.
    let closed_lfd = net::listen_tcp("127.0.0.1", 0);
    let closed_client = net::connect_tcp("127.0.0.1", net::local_port(closed_lfd), 1000);
    let closed_idle = net::accept(closed_lfd, 1000);
    var closed_pool = kboot_orm::pg_async_pool_open("127.0.0.1", 1, "u", "pw", "db", 1, true);
    assert(kboot_orm::pg_async_pool_add_idle_sock(closed_pool, closed_idle));
    assert(!kboot_orm::pg_async_pool_add_idle_sock(closed_pool, 1));
    let closed_lease = kboot_orm::pg_async_pool_acquire(closed_pool, 100).join();
    assert(closed_lease.active);
    var closed_alias = closed_pool;
    kboot_orm::pg_async_pool_close(closed_pool);
    assert(!kboot_orm::pg_async_pool_add_idle_sock(closed_alias, closed_idle));
    let closed_retry = kboot_orm::pg_async_pool_acquire(closed_alias, 10).join();
    assert(!closed_retry.active);
    assert(kboot_orm::pg_async_lease_release(closed_lease));
    kboot_orm::pg_async_pool_close(closed_alias);
    net::close(closed_client); net::close(closed_lfd);

    let d_lfd = net::listen_tcp("127.0.0.1", 0);
    let d_port = net::local_port(d_lfd);
    let d_tid = thread_spawn(async_dispose_server, d_lfd);
    let d_sock = net::connect_tcp("127.0.0.1", d_port, 2000);
    assert(d_sock > 0);
    {
        using var async_conn = kboot_orm::PgAsyncConn { sock: d_sock };
        assert(kboot_orm::pg_async_valid(async_conn));
    }
    thread_wait(d_tid);
}
