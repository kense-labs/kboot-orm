import std;
import tasks;
import kboot_orm from "..";

struct PendingWrite {
    db: kboot_orm::Db,
}

fn dispose(write: PendingWrite&) {
    let stmt, err = kboot_orm::db_prepare(write.db, "INSERT INTO events VALUES (1)");
    assert(err.is_ok());
    defer kboot_orm::sqlite_finalize(stmt);
    assert(kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_DONE);
}

async fn wait_for_work(db: kboot_orm::Db) -> bool {
    using var write = PendingWrite { db: db };
    let _ = await delay_ms(5000);
    return true;
}

async fn cancel_work(db: kboot_orm::Db) -> bool {
    let _, finished = await tasks::timeout(wait_for_work(db), 60);
    return !finished;
}

fn main() {
    var db, err = kboot_orm::db_open_sqlite(":memory:");
    assert(err.is_ok());
    defer kboot_orm::db_close(db);
    assert(kboot_orm::db_exec(db, "CREATE TABLE events (id INTEGER PRIMARY KEY)").is_ok());
    assert(cancel_work(db).join());
    let stmt, check_err = kboot_orm::db_prepare(db, "SELECT count(*) FROM events");
    assert(check_err.is_ok());
    defer kboot_orm::sqlite_finalize(stmt);
    assert(kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_ROW);
    assert(kboot_orm::sqlite_col_int(stmt, 0) == 1);
    assert(kboot_orm::g_pg_slots.len == 0);
}
