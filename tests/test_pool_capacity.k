import std;
import os;
import kboot_orm from "..";

fn main() {
    var dir: u8[>..] = [];
    assert(create_temp_dir("kboot_pool_cap", dir));
    let db_path = str(dir[..], "/pool.db");
    defer {
        let _ = delete_file(db_path[..]);
        let _ = delete_file(str(db_path[..], "-wal"));
        let _ = delete_file(str(db_path[..], "-shm"));
    }

    var conns: kboot_orm::Db[>..] = [];
    // Open 72 concurrent connections: exceeds old 32 cap and exercises both 64 cached + 8 uncached slots.
    for i in 72 {
        let _ = i;
        let db, err = kboot_orm::db_open_sqlite(db_path[..]);
        assert(err.is_ok());
        assert(db.handle != 0);
        let st, perr = kboot_orm::db_prepare(db, "SELECT 1");
        assert(perr.is_ok());
        assert(st != 0);
        let rc = kboot_orm::sqlite_step(st);
        kboot_orm::sqlite_finalize(st);
        assert(rc == kboot_orm::SQLITE_ROW);
        conns.push(db);
    }
    for i in conns.len {
        kboot_orm::db_close(conns[i]);
    }
    conns.clear();
    // Re-open 40 connections to confirm cache_slot reclamation.
    for i in 40 {
        let _ = i;
        let db, err = kboot_orm::db_open_sqlite(db_path[..]);
        assert(err.is_ok());
        assert(db.handle != 0);
        conns.push(db);
    }
    for i in conns.len {
        kboot_orm::db_close(conns[i]);
    }
}
