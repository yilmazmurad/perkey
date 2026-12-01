[English](README.md) | **Türkçe**

# perkey

[![CI](https://github.com/yilmazmurad/perkey/actions/workflows/ci.yml/badge.svg)](https://github.com/yilmazmurad/perkey/actions/workflows/ci.yml)
[![Lisans: MIT](https://img.shields.io/badge/lisans-MIT-blue.svg)](LICENSE)

**Rust için runtime'dan bağımsız, sıfır bağımlılıklı, anahtar bazlı async mutex ve semafor.**

Tüm değeri değil, *bir anahtarı* kilitleyin: işleri kullanıcı kimliği, dosya
yolu, önbellek anahtarı veya kiracı bazında sıraya koyun; farklı anahtarlar
paralel çalışmaya devam etsin — Tokio, smol, async-std, `futures`
executor'ları ya da kendi executor'ünüzde.

## Neden?

Mevcut anahtar bazlı kilit crate'leri ya Tokio'ya bağımlı (`key-lock`,
`keyed-lock`, async özelliğiyle `key-mutex`) ya da yalnızca senkron
(`lockmap`). Executor'den bağımsız kalmak isteyen kütüphaneler için küçük,
sadece std kullanan bir seçenek yoktu. `perkey` yalnızca `std::task` kullanır —
zamanlayıcı yok, runtime çağrısı yok, bağımlılık yok.

## Özellikler

- 🔑 **`KeyedMutex<K>`** – her anahtar için tek sahip.
- 🎚️ **`KeyedSemaphore<K>`** – anahtar başına en fazla *N* sahip (ör. host başına 2 indirme).
- 🌍 **Runtime'dan bağımsız** – Tokio (çok iş parçacıklı), smol, `futures` thread pool ve düz thread'lerde test edildi.
- 📦 **Sıfır bağımlılık**, `#![forbid(unsafe_code)]`.
- ⚖️ **Adil** – anahtar başına FIFO ve doğrudan devir; `try_lock` sırayı atlayamaz.
- 🛑 **İptal güvenli** – bekleyen bir future düşürülürse kuyruktan çıkar; kilit verilmiş ama kullanılmamış bir future düşürülürse kilit sıradakine geçer (`timeout`, `select!` ile çalışır).
- 🧹 **Kendini temizler** – kimse tutmuyor ya da beklemiyorsa anahtarın kaydı hemen silinir.
- 🚚 **Sahipli guard'lar** – `Permit<K>` `'static` ve `Send`'dir; spawn edilen görevlere taşınabilir.
- 🔍 İnceleme: `is_locked`, `waiting`, `active`, `tracked_keys`, `is_idle` (`Borrow` desteğiyle, ör. `String` anahtarlar için `&str`).

## Kurulum

crates.io'da yayınlanmadı; Git üzerinden ekleyin:

```sh
cargo add --git https://github.com/yilmazmurad/perkey
```

ya da `Cargo.toml` içinde:

```toml
[dependencies]
perkey = { git = "https://github.com/yilmazmurad/perkey", tag = "v0.1.0" }
```

MSRV: Rust 1.85.

## Kullanım

### Anahtar bazlı mutex

```rust
use perkey::KeyedMutex;

async fn update_balance(locks: &KeyedMutex<u64>, user_id: u64) {
    let _guard = locks.lock(user_id).await; // diğer kullanıcılar engellenmez
    // yalnızca bu kullanıcı için oku-değiştir-yaz
} // burada kilit açılır
```

`KeyedMutex` klonlaması ucuzdur (klonlar durumu paylaşır); her göreve bir klon verin:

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

### Beklemeden deneme

```rust
if let Some(guard) = locks.try_lock("report:2026-12") {
    // kilit bizde
} else {
    // bu raporu başka biri üretiyor
}
```

### Anahtar bazlı semafor

```rust
use perkey::KeyedSemaphore;

let per_host = KeyedSemaphore::new(2); // host başına en fazla 2 eşzamanlı istek
let _permit = per_host.acquire("example.com").await;
```

### Zaman aşımı / iptal

Future'ı düşürmek temiz olduğu için herhangi bir executor'ün timeout'u çalışır:

```rust
match tokio::time::timeout(Duration::from_secs(1), locks.lock(key)).await {
    Ok(guard) => { /* kilitlendi */ }
    Err(_) => { /* vazgeçildi; kuyrukta iz kalmaz */ }
}
```

Çalıştırılabilir örnek: [`examples/per_user.rs`](examples/per_user.rs)

```sh
cargo run --example per_user
```

## API özeti

| Tür | Metotlar |
|-----|----------|
| `KeyedMutex<K>` | `new`, `lock`, `try_lock`, `is_locked`, `waiting`, `tracked_keys`, `is_idle` |
| `KeyedSemaphore<K>` | `new(permits_per_key)`, `acquire`, `try_acquire`, `active`, `waiting`, `permits_per_key`, `tracked_keys`, `is_idle` |
| `Permit<K>` / `KeyedMutexGuard<K>` | `key()`; düşürülünce serbest kalır |
| `Acquire<K>` | `lock` / `acquire`'ın döndürdüğü `Future` |

Anahtarlar `Eq + Hash + Clone` olmalıdır.

## Testler

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```

Test paketi; elle poll edilen deterministik testler (FIFO sırası, devir, iptal,
waker güncelleme, temizlik), Tokio, smol, `futures` thread pool ve düz
thread'ler üzerinde stres testleri ile doc testlerden oluşur. CI ayrıca MSRV'yi
de kontrol eder.

## Lisans

[MIT](LICENSE) © 2026 Murat Yılmaz
