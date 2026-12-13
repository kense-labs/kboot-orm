# kboot-orm

100% Pure-K typed ORM, persistence engine, and distributed coordination primitives for [**KBoot**](https://github.com/kense-labs/kboot) — the full-stack web and microservices framework for the [K programming language](https://github.com/kense-labs/klang).

## Core Capabilities

- **Module**: `kboot_orm` (`kboot_orm.k`) — zero custom C/C++ wrappers; binds SQLite3 directly via K's `extern "sqlite3"` dynamic library mechanism (`libsqlite3.dylib` / `libsqlite3.so.0` / `sqlite3.dll`) alongside a Pure-K PostgreSQL v3 wire driver.
- **Compile-Time Schema & Typed Hydration**: `@Table`, `@Column`, `@PrimaryKey`, `@Indexed` DDL auto-migration, fluent `QueryBuilder`, `insert_model`, `update_model`, `find_by_id`, `delete_by_id`, `count_models`, and `paginate_model_json`.
- **Enterprise Resilience & Concurrency**: 256-connection pool, 64-slot LRU prepared statement cache per connection, `SQLITE_BUSY`/`SQLITE_LOCKED` backoff retry, SQL identifier guard (`is_safe_sql_ident`), nested transactions via Savepoints (`db_savepoint`/`db_rollback_to`), checksum drift-checked migrations (`run_migration_checked`), CAS optimistic locking, durable TTL Cache, lease-fenced `DistributedLock`, and Transactional Outbox Relay (formally verified by `OutboxRelay.tla`, `OptimisticLock.tla`, and `DistributedLock.tla`).

## Development & Testing

Mounted as a Git submodule at `packages/kboot-orm` inside [`kense-labs/kboot`](https://github.com/kense-labs/kboot):

```bash
git clone --recursive https://github.com/kense-labs/kboot.git
cd kboot/packages/kboot-orm
k test --locked
```

## License

MIT © Kense Labs
