/* ASan + UBSan C FFI safety harness for kboot_orm/native/kboot_sqlite.c.
 * Tests statement cache hit/miss/LRU eviction (100 > 64 slots), concurrent active
 * statements on identical SQL, DDL idle-cache invalidation, JSON row escaping,
 * and null/zero-length/error edge cases with zero leaks and zero UB.
 */
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Minimal k_rref / k_bld_append mock matching klang.h ABI */
typedef struct {
    char *data;
    size_t len;
    size_t cap;
} TestBuf;

typedef TestBuf *k_rref;

void k_bld_append(k_rref out, const void *ptr, int64_t len) {
    if (!out || !ptr || len <= 0) return;
    size_t n = (size_t)len;
    if (out->len + n + 1 > out->cap) {
        size_t ncap = out->cap ? out->cap * 2 : 128;
        while (ncap < out->len + n + 1) ncap *= 2;
        out->data = (char *)realloc(out->data, ncap);
        assert(out->data != NULL);
        out->cap = ncap;
    }
    memcpy(out->data + out->len, ptr, n);
    out->len += n;
    out->data[out->len] = '\0';
}

#define klang_h_mocked
#include "../native/kboot_sqlite.c"

static k_sl_u8 sl(const char *s) {
    k_sl_u8 r = { (const uint8_t *)s, s ? (int64_t)strlen(s) : 0 };
    return r;
}

int main(void) {
    TestBuf err = {0};
    uint64_t db = kboot_sqlite_open(sl(":memory:"), &err);
    assert(db != 0 && err.len == 0);

    /* 1. DDL + stack/heap SQL exec */
    assert(kboot_sqlite_exec(db, sl("CREATE TABLE t (id INTEGER PRIMARY KEY, txt TEXT, score REAL, empty TEXT);"), &err) == 0);
    assert(kboot_sqlite_exec(db, sl("INSERT INTO t VALUES (1, 'a\"b\\c\nd\te\x01', 3.5, NULL);"), &err) == 0);

    /* 2. Statement cache hit + concurrent active statement on identical SQL */
    k_sl_u8 q = sl("SELECT id, txt, score, empty FROM t WHERE id = ?");
    uint64_t s1 = kboot_sqlite_prepare(db, q, &err);
    assert(s1 != 0);
    assert(kboot_sqlite_cache_misses(db) == 1);
    assert(kboot_sqlite_cache_hits(db) == 0);

    /* Second simultaneous prepare while s1 is in_use must NOT alias s1 */
    uint64_t s2 = kboot_sqlite_prepare(db, q, &err);
    assert(s2 != 0 && s2 != s1);
    kboot_sqlite_finalize(s1);
    kboot_sqlite_finalize(s2);

    /* Third prepare hits idle cached statement */
    uint64_t s3 = kboot_sqlite_prepare(db, q, &err);
    assert(s3 != 0);
    assert(kboot_sqlite_cache_hits(db) >= 1);
    assert(kboot_sqlite_bind_int(s3, 1, 1) == SQLITE_OK);
    assert(kboot_sqlite_step(s3) == SQLITE_ROW);

    /* 3. Native JSON row serialization with quotes, backslash, newline, tab, control char & NULL */
    TestBuf row = {0};
    kboot_sqlite_row_json(s3, &row);
    assert(row.data != NULL);
    assert(strstr(row.data, "\"id\":1") != NULL);
    assert(strstr(row.data, "\"txt\":\"a\\\"b\\\\c\\nd\\te\\u0001\"") != NULL);
    assert(strstr(row.data, "\"score\":3.5") != NULL);
    assert(strstr(row.data, "\"empty\":null") != NULL);
    kboot_sqlite_finalize(s3);

    /* 4. Force LRU eviction across > 64 distinct queries (100 distinct queries) */
    for (int i = 0; i < 100; i++) {
        char sqlbuf[128];
        snprintf(sqlbuf, sizeof(sqlbuf), "SELECT %d AS v", i);
        uint64_t st = kboot_sqlite_prepare(db, sl(sqlbuf), &err);
        assert(st != 0);
        assert(kboot_sqlite_step(st) == SQLITE_ROW);
        assert(kboot_sqlite_col_int(st, 0) == i);
        kboot_sqlite_finalize(st);
    }

    /* 5. Re-query recent slot -> cache hit! */
    int64_t hits_before = kboot_sqlite_cache_hits(db);
    uint64_t sh = kboot_sqlite_prepare(db, sl("SELECT 99 AS v"), &err);
    assert(sh != 0 && kboot_sqlite_cache_hits(db) == hits_before + 1);
    kboot_sqlite_finalize(sh);

    /* 6. DDL invalidates idle cache cleanly */
    assert(kboot_sqlite_exec(db, sl("CREATE TABLE t2 (k TEXT);"), &err) == 0);
    int64_t misses_before = kboot_sqlite_cache_misses(db);
    uint64_t sh2 = kboot_sqlite_prepare(db, sl("SELECT 99 AS v"), &err);
    assert(sh2 != 0 && kboot_sqlite_cache_misses(db) == misses_before + 1);
    kboot_sqlite_finalize(sh2);

    /* 7. Fast cache & monotonic fencing distributed lock C kernels */
    assert(kboot_sqlite_exec(db, sl(
        "CREATE TABLE _kboot_cache (key TEXT PRIMARY KEY, value TEXT NOT NULL, expires_at_ms INTEGER NOT NULL) WITHOUT ROWID;"
        "CREATE TABLE _kboot_locks (name TEXT PRIMARY KEY, owner_token TEXT NOT NULL, lease_epoch INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL) WITHOUT ROWID;"
    ), &err) == 0);
    assert(kboot_sqlite_cache_put_fast(db, sl("k1"), sl("v1"), 5000) == 0);
    TestBuf cval = {0};
    assert(kboot_sqlite_cache_get_fast(db, sl("k1"), 1000, &cval) == 1);
    assert(strcmp(cval.data, "v1") == 0);
    cval.len = 0;
    assert(kboot_sqlite_cache_get_fast(db, sl("k1"), 6000, &cval) == 0);
    int64_t ep1 = kboot_sqlite_lock_acquire_fast(db, sl("l1"), sl("ownerA"), 5000, 1000);
    assert(ep1 == 1);
    assert(kboot_sqlite_lock_acquire_fast(db, sl("l1"), sl("ownerB"), 6000, 2000) == 0); /* still held */
    assert(kboot_sqlite_lock_release_fast(db, sl("l1"), sl("ownerB"), ep1) == 0); /* wrong owner */
    assert(kboot_sqlite_lock_release_fast(db, sl("l1"), sl("ownerA"), ep1) == 1);
    int64_t ep2 = kboot_sqlite_lock_acquire_fast(db, sl("l1"), sl("ownerB"), 8000, 2500);
    assert(ep2 == 2); /* strictly monotonic fencing epoch */
    free(cval.data);

    /* 8. v0.8.0 kernels: rows_json (100 rows + empty), prepare_fast MRU, query_text_i64, job queue fast path */
    assert(kboot_sqlite_exec(db, sl("CREATE TABLE items_b (id INTEGER PRIMARY KEY, slug TEXT, name TEXT);"), &err) == 0);
    for (int i = 1; i <= 100; i++) {
        char qins[128];
        snprintf(qins, sizeof(qins), "INSERT INTO items_b VALUES (%d, 'item-%d', 'Item %d');", i, i, i);
        assert(kboot_sqlite_exec(db, sl(qins), &err) == 0);
    }
    uint64_t sr = kboot_sqlite_prepare_fast(db, sl("SELECT id, slug, name FROM items_b ORDER BY id ASC LIMIT 100"));
    assert(sr != 0);
    TestBuf arr = {0};
    assert(kboot_sqlite_rows_json(sr, &arr) == 100);
    assert(arr.data[0] == '[' && arr.data[arr.len - 1] == ']');
    assert(strstr(arr.data, "\"slug\":\"item-100\"") != NULL);
    kboot_sqlite_finalize(sr);
    /* Second prepare_fast hits 1-slot MRU path */
    int64_t mru_before = kboot_sqlite_cache_hits(db);
    uint64_t sr2 = kboot_sqlite_prepare_fast(db, sl("SELECT id, slug, name FROM items_b ORDER BY id ASC LIMIT 100"));
    assert(sr2 != 0 && kboot_sqlite_cache_hits(db) == mru_before + 1);
    kboot_sqlite_finalize(sr2);
    /* Empty rows_json returns [] */
    uint64_t se = kboot_sqlite_prepare_fast(db, sl("SELECT id FROM items_b WHERE id = 99999"));
    assert(se != 0);
    arr.len = 0;
    assert(kboot_sqlite_rows_json(se, &arr) == 0);
    assert(strcmp(arr.data, "[]") == 0);
    kboot_sqlite_finalize(se);
    free(arr.data);

    /* Scalar i64 text, single-row JSON, and multi-row JSON queries */
    TestBuf qtxt = {0};
    assert(kboot_sqlite_query_text_i64(db, sl("SELECT slug FROM items_b WHERE id = ? LIMIT 1"), 42, 0, &qtxt) == 1);
    assert(strcmp(qtxt.data, "item-42") == 0);
    qtxt.len = 0;
    assert(kboot_sqlite_query_text_i64(db, sl("SELECT slug FROM items_b WHERE id = ? LIMIT 1"), 9999, 0, &qtxt) == 0);
    qtxt.len = 0;
    assert(kboot_sqlite_query_row_json_i64(db, sl("SELECT id, slug, name FROM items_b WHERE id = ? LIMIT 1"), 42, &qtxt) == 1);
    assert(strstr(qtxt.data, "\"slug\":\"item-42\"") != NULL);
    qtxt.len = 0;
    assert(kboot_sqlite_query_row_json_i64(db, sl("SELECT id, slug, name FROM items_b WHERE id = ? LIMIT 1"), 9999, &qtxt) == 0);
    qtxt.len = 0;
    assert(kboot_sqlite_query_rows_json(db, sl("SELECT id, slug, name FROM items_b ORDER BY id ASC LIMIT 100"), &qtxt) == 100);
    assert(qtxt.data[0] == '[' && strstr(qtxt.data, "\"slug\":\"item-100\"") != NULL);
    free(qtxt.data);

    /* Single-statement UPDATE ... RETURNING job queue fast kernels + stale epoch fencing */
    assert(kboot_sqlite_exec(db, sl(
        "CREATE TABLE _kboot_jobs ("
        "  id TEXT PRIMARY KEY, queue TEXT NOT NULL, job_name TEXT NOT NULL, payload_json TEXT NOT NULL,"
        "  status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,"
        "  max_retries INTEGER NOT NULL DEFAULT 3, lease_epoch INTEGER NOT NULL DEFAULT 0,"
        "  lease_expires_at_ms INTEGER NOT NULL DEFAULT 0, batch_id TEXT NOT NULL DEFAULT '',"
        "  chain_next_id TEXT NOT NULL DEFAULT '', available_at_ms INTEGER NOT NULL,"
        "  reserved_at_ms INTEGER NOT NULL DEFAULT 0, completed_at_ms INTEGER NOT NULL DEFAULT 0,"
        "  created_at_ms INTEGER NOT NULL);"
        "CREATE INDEX idx_jobs_c ON _kboot_jobs(queue, available_at_ms, created_at_ms) WHERE status = 'pending';"
    ), &err) == 0);
    assert(kboot_sqlite_job_enqueue_fast(db, sl("job_1"), sl("default"), sl("mail"), sl("{\"ok\":1}"), 3, sl(""), 1000, 1000) == 0);
    int64_t jmeta[3] = {0, 0, 0};
    TestBuf jid = {0}, jnm = {0}, jpy = {0}, jbt = {0}, jch = {0};
    assert(kboot_sqlite_job_claim_fast(db, sl("default"), 1000, 30000, jmeta, &jid, &jnm, &jpy, &jbt, &jch) == 1);
    assert(strcmp(jid.data, "job_1") == 0 && strcmp(jnm.data, "mail") == 0 && jmeta[0] == 1 && jmeta[2] == 1);
    /* Empty queue returns 0 */
    assert(kboot_sqlite_job_claim_fast(db, sl("default"), 1000, 30000, jmeta, &jid, &jnm, &jpy, &jbt, &jch) == 0);
    /* Stale epoch rejected; matching epoch succeeds once */
    assert(kboot_sqlite_job_complete_fast(db, sl("job_1"), 99, 1050) == 0);
    assert(kboot_sqlite_job_complete_fast(db, sl("job_1"), 1, 1050) == 1);
    assert(kboot_sqlite_job_complete_fast(db, sl("job_1"), 1, 1051) == 0);
    free(jid.data); free(jnm.data); free(jpy.data); free(jbt.data); free(jch.data);

    /* 9. Null/zero/invalid edge cases */
    k_sl_u8 null_sl = { NULL, 0 };
    assert(kboot_sqlite_prepare(0, q, &err) == 0);
    assert(kboot_sqlite_prepare(db, sl("SELECT * FROM nonexistent_tbl"), &err) == 0);
    assert(err.len > 0);
    assert(kboot_sqlite_bind_text(0, 1, null_sl) == -1);
    kboot_sqlite_finalize(0);

    kboot_sqlite_close(db);
    free(err.data);
    free(row.data);
    printf("kboot_sqlite.c ASan+UBSan C FFI safety suite passed!\n");
    return 0;
}
