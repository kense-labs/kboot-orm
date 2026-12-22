import std;
import os;
import kboot_orm from "..";

fn main() {
    var dir: u8[>..] = [];
    assert(create_temp_dir("kboot_migration", dir));
    defer assert(remove_dir_all(dir[..]));
    let path = str(dir[..], "/migration.db");
    var db, open_err = kboot_orm::db_open_sqlite(path[..]);
    assert(open_err.is_ok());
    defer kboot_orm::db_close(db);
    assert(kboot_orm::db_exec(db, "PRAGMA journal_mode=WAL; CREATE TABLE receipts(blocker INTEGER)").is_ok());
    let ddl = "CREATE TABLE offsets(value INTEGER); INSERT INTO offsets VALUES(7); CREATE TABLE receipts(id TEXT)";
    let applied, failure = kboot_orm::run_migration_checked(db, "001", "bootstrap", ddl, "v1");
    assert(!applied && !failure.is_ok());
    let stmt, err = kboot_orm::db_prepare(db, "SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('offsets','_kboot_migrations','_kboot_migration_checksums','_kboot_outbox')");
    assert(err.is_ok());
    assert(kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_ROW);
    assert(kboot_orm::sqlite_col_int(stmt, 0) == 0);
    kboot_orm::sqlite_finalize(stmt);
    assert(kboot_orm::db_exec(db, "DROP TABLE receipts").is_ok());
    let ok, retry_err = kboot_orm::run_migration_checked(db, "001", "bootstrap", ddl, "v1");
    assert(ok && retry_err.is_ok());
    let again, replay_err = kboot_orm::run_migration_checked(db, "001", "bootstrap", ddl, "v1");
    assert(!again && replay_err.is_ok());
    let drift, changed = kboot_orm::run_migration_checked(db, "001", "bootstrap", ddl, "v2");
    assert(!drift && !changed.is_ok());
}
