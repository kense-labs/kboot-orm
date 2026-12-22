import std;
import os;
import kboot_orm from "..";

fn current_value(db: const kboot_orm::Db&) -> i64 {
    let stmt, err = kboot_orm::db_prepare(db, "SELECT value FROM samples");
    assert(err.is_ok());
    defer kboot_orm::sqlite_finalize(stmt);
    assert(kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_ROW);
    return kboot_orm::sqlite_col_int(stmt, 0);
}

fn main() {
    var dir: u8[>..] = [];
    assert(create_temp_dir("kboot_snapshot", dir));
    defer assert(remove_dir_all(dir[..]));
    let path = str(dir[..], "/store.db");
    let snapshot = str(dir[..], "/copy.db");
    let invalid = str(dir[..], "/invalid.db");
    var db, err = kboot_orm::db_open_sqlite(path[..]);
    assert(err.is_ok());
    defer kboot_orm::db_close(db);
    assert(kboot_orm::db_exec(db, "PRAGMA journal_mode=WAL; CREATE TABLE samples(value INTEGER); INSERT INTO samples VALUES(7)").is_ok());
    assert(kboot_orm::db_backup_to_file(db, snapshot[..]).is_ok());
    assert(kboot_orm::db_exec(db, "UPDATE samples SET value = 19").is_ok());
    for i in kboot_orm::STMT_CACHE_CAP + 1 {
        let sql = str("SELECT value FROM samples WHERE value >= 0 /* ", i, " */");
        let stmt, prepared = kboot_orm::db_prepare(db, sql[..]);
        assert(prepared.is_ok());
        assert(kboot_orm::sqlite_step(stmt) == kboot_orm::SQLITE_ROW);
        kboot_orm::sqlite_finalize(stmt);
    }
    assert(current_value(db) == 19);
    assert(kboot_orm::db_restore_from_file(db, snapshot[..]).is_ok());
    assert(current_value(db) == 7);
    assert(kboot_orm::db_exec(db, "UPDATE samples SET value = 23").is_ok());
    assert(!kboot_orm::db_restore_from_file(db, invalid[..]).is_ok());
    assert(write_file(invalid[..], "not a database"));
    assert(!kboot_orm::db_restore_from_file(db, invalid[..]).is_ok());
    assert(current_value(db) == 23);
    assert(write_file(invalid[..], ""));
    assert(!kboot_orm::db_restore_from_file(db, invalid[..]).is_ok());
    assert(current_value(db) == 23);
    var truncated = str(snapshot[..]);
    truncated.push(0);
    truncated.append(".old");
    assert(!kboot_orm::db_restore_from_file(db, truncated[..]).is_ok());
    assert(!kboot_orm::db_backup_to_file(db, truncated[..]).is_ok());
    assert(current_value(db) == 23);
    assert(kboot_orm::db_restore_from_file(db, snapshot[..]).is_ok());
    assert(current_value(db) == 7);
}
