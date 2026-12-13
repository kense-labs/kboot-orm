# kboot-orm

Part of [**KBoot**](https://github.com/kense-labs/kboot) — the full-stack DDD web framework for the [K programming language](https://github.com/kense-labs/klang) (inspired by Laravel for Rust).

## Overview

- **Module**: `kboot_orm` (`kboot_orm.k`)
- **Description**: Eloquent-inspired K ORM: `@Table`/`@Column`/`@PrimaryKey` DDL generation, native SQLite3 WAL C FFI with 64-slot LRU prepared statement cache & single-call JSON row serialization, pure-K PostgreSQL v3 wire driver, CAS optimistic locking, migrations, and lease-fenced Transactional Outbox Relay.

## Development & Testing

This repository is mounted as a Git submodule at `packages/kboot-orm` inside [`kense-labs/kboot`](https://github.com/kense-labs/kboot):

```bash
git clone --recursive https://github.com/kense-labs/kboot.git
cd kboot/packages/kboot-orm
k test --locked
```

## License

MIT © Kense Labs
