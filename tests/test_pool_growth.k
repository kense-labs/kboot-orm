import kboot_orm from "..";

fn main() {
    var handles: u64[32] = [0; 32];
    var error: u8[>..] = [];
    assert(!kboot_orm::orm_conn_active(1));
    assert(kboot_orm::orm_raw_db(32) == 0);
    kboot_orm::sqlite_close_raw(32);
    for i in 32 {
        let h = kboot_orm::sqlite_open_raw(":memory:", error);
        assert(h == (i + 1) as u64);
        handles[i] = h;
        assert(kboot_orm::orm_conn_active(h));
        assert(!kboot_orm::orm_conn_active(h + 1));
    }
    assert(kboot_orm::sqlite_open_raw(":memory:", error) == 0);
    assert(error.len > 0);
    let first = kboot_orm::orm_raw_db(handles[0]);
    kboot_orm::sqlite_close_raw(handles[13]);
    assert(!kboot_orm::orm_conn_active(handles[13]));
    error.clear();
    assert(kboot_orm::sqlite_open_raw(":memory:", error) == handles[13]);
    assert(kboot_orm::orm_raw_db(handles[0]) == first && first != 0);
    for h in handles { kboot_orm::sqlite_close_raw(h); }
}
