**English** | [Türkçe](README.tr.md)

# perkey

[![CI](https://github.com/yilmazmurad/perkey/actions/workflows/ci.yml/badge.svg)](https://github.com/yilmazmurad/perkey/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Runtime-agnostic, zero-dependency async per-key mutex and per-key semaphore for Rust.**

Lock *a key* instead of a whole value: serialise work per user id, file path,
cache key or tenant, while different keys keep running in parallel — on Tokio,
smol, async-std, `futures` executors or your own executor.

## Why?

Existing keyed-lock crates either depend on Tokio (`key-lock`, `keyed-lock`,
`key-mutex` with its async feature) or are synchronous only (`lockmap`).
Libraries that want to stay executor-neutral had no small, std-only option.
`perkey` uses nothing but `std::task` — no timers, no runtime calls, no
dependencies.

## Features

- 🔑 **`KeyedMutex<K>`** – one holder per key.
- 🎚️ **`KeyedSemaphore<K>`** – up to *N* holders per key (e.g. 2 downloads per host).
- 🌍 **Runtime-agnostic** – tested on Tokio (multi-thread), smol, `futures` thread pool and plain threads.
- 📦 **Zero dependencies**, `#![forbid(unsafe_code)]`.
- ⚖️ **Fair** – FIFO per key with direct hand-off; `try_lock` cannot jump the queue.
- 🛑 **Cancel-safe** – dropping a pending future removes it from the queue; dropping a future that was already granted passes the lock on (works with `timeout`, `select!`).
- 🧹 **Self-cleaning** – a key's entry disappears as soon as nobody holds or waits for it.
- 🚚 **Owned guards** – `Permit<K>` is `'static` and `Send`, so it can move into spawned tasks.
- 🔍 Introspection: `is_locked`, `waiting`, `active`, `tracked_keys`, `is_idle` (with `Borrow` lookups, e.g. `&str` for `String` keys).

## Installation

Not published to crates.io; add it from Git:

```sh
cargo add --git https://github.com/yilmazmurad/perkey
```

or in `Cargo.toml`:

```toml
[dependencies]
perkey = { git = "https://github.com/yilmazmurad/perkey", tag = "v0.1.0" }
```

MSRV: Rust 1.85.

## Usage

### Per-key mutex

```rust
use perkey::KeyedMutex;

async fn update_balance(locks: &KeyedMutex<u64>, user_id: u64) {
    let _guard = locks.lock(user_id).await; // other users are not blocked
    // read-modify-write for this user only
} // unlocked here
```

`KeyedMutex` is cheap to clone (clones share state), so pass a clone to each task:

```rust
let locks = perkey::KeyedMutex::new();
for id in 0..10u64 {
    let locks = locks.clone();
    tokio::spawn(async move {
        let _g = locks.lock(id % 3).await;
        // ...
    });
}
```

### Non-blocking attempt

```rust
if let Some(guard) = locks.try_lock("report:2026-12") {
    // we got it
} else {
    // someone else is generating this report
}
```

### Per-key semaphore

```rust
use perkey::KeyedSemaphore;

let per_host = KeyedSemaphore::new(2); // max 2 concurrent requests per host
let _permit = per_host.acquire("example.com").await;
```

### Timeouts / cancellation

Any executor's timeout works, because dropping the future is clean:

```rust
match tokio::time::timeout(Duration::from_secs(1), locks.lock(key)).await {
    Ok(guard) => { /* locked */ }
    Err(_) => { /* gave up; no trace left in the queue */ }
}
```

A runnable example lives in [`examples/per_user.rs`](examples/per_user.rs):

```sh
cargo run --example per_user
```

## API overview

| Type | Methods |
|------|---------|
| `KeyedMutex<K>` | `new`, `lock`, `try_lock`, `is_locked`, `waiting`, `tracked_keys`, `is_idle` |
| `KeyedSemaphore<K>` | `new(permits_per_key)`, `acquire`, `try_acquire`, `active`, `waiting`, `permits_per_key`, `tracked_keys`, `is_idle` |
| `Permit<K>` / `KeyedMutexGuard<K>` | `key()`; released on drop |
| `Acquire<K>` | the `Future` returned by `lock` / `acquire` |

Keys need `Eq + Hash + Clone`.

## Testing

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```

The suite contains deterministic hand-polled tests (FIFO order, hand-off,
cancellation, waker updates, cleanup), stress tests on Tokio, smol, the
`futures` thread pool and plain threads, and doc tests. CI also checks the MSRV.

## License

[MIT](LICENSE) © 2026 Murat Yılmaz
