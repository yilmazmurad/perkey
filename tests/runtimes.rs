//! The same crate, unchanged, on three different executors.

use perkey::{KeyedMutex, KeyedSemaphore};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Counters that detect overlapping critical sections per key.
#[derive(Default)]
struct Probe {
    inside: Mutex<HashMap<u32, usize>>,
    max_seen: AtomicUsize,
    done: AtomicUsize,
}

impl Probe {
    fn enter(&self, key: u32) {
        let mut m = self.inside.lock().unwrap();
        let n = m.entry(key).or_default();
        *n += 1;
        self.max_seen.fetch_max(*n, Ordering::SeqCst);
    }
    fn leave(&self, key: u32) {
        *self.inside.lock().unwrap().get_mut(&key).unwrap() -= 1;
        self.done.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tokio_mutual_exclusion_per_key() {
    let locks = KeyedMutex::new();
    let probe = Arc::new(Probe::default());
    let mut tasks = Vec::new();
    for i in 0..64u32 {
        let (locks, probe) = (locks.clone(), probe.clone());
        tasks.push(tokio::spawn(async move {
            for _ in 0..20 {
                let key = i % 4;
                let _g = locks.lock(key).await;
                probe.enter(key);
                tokio::task::yield_now().await;
                probe.leave(key);
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(probe.max_seen.load(Ordering::SeqCst), 1);
    assert_eq!(probe.done.load(Ordering::SeqCst), 64 * 20);
    assert!(locks.is_idle());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tokio_semaphore_bounds_concurrency() {
    let sem = KeyedSemaphore::new(3);
    let probe = Arc::new(Probe::default());
    let mut tasks = Vec::new();
    for _ in 0..30 {
        let (sem, probe) = (sem.clone(), probe.clone());
        tasks.push(tokio::spawn(async move {
            let _p = sem.acquire(1u32).await;
            probe.enter(1);
            tokio::time::sleep(Duration::from_millis(5)).await;
            probe.leave(1);
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(probe.max_seen.load(Ordering::SeqCst), 3);
    assert!(sem.is_idle());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tokio_cancellation_via_timeout_leaves_no_trace() {
    let locks = KeyedMutex::new();
    let g = locks.lock("busy").await;
    for _ in 0..10 {
        let r = tokio::time::timeout(Duration::from_millis(2), locks.lock("busy")).await;
        assert!(r.is_err());
    }
    assert_eq!(locks.waiting("busy"), 0);
    drop(g);
    assert!(locks.is_idle());
}

#[tokio::test]
async fn guard_can_move_into_spawned_task() {
    let locks = KeyedMutex::new();
    let g = locks.lock("job".to_string()).await;
    let handle = tokio::spawn(async move {
        assert_eq!(g.key(), "job");
        // dropped here
    });
    handle.await.unwrap();
    assert!(locks.is_idle());
}

#[test]
fn smol_mutual_exclusion_per_key() {
    smol::block_on(async {
        let ex = Arc::new(smol::Executor::new());
        let locks = KeyedMutex::new();
        let probe = Arc::new(Probe::default());
        let mut tasks = Vec::new();
        for i in 0..32u32 {
            let (locks, probe) = (locks.clone(), probe.clone());
            tasks.push(ex.spawn(async move {
                for _ in 0..10 {
                    let key = i % 3;
                    let _g = locks.lock(key).await;
                    probe.enter(key);
                    smol::future::yield_now().await;
                    probe.leave(key);
                }
            }));
        }
        ex.run(async {
            for t in tasks {
                t.await;
            }
        })
        .await;
        assert_eq!(probe.max_seen.load(Ordering::SeqCst), 1);
        assert_eq!(probe.done.load(Ordering::SeqCst), 32 * 10);
        assert!(locks.is_idle());
    });
}

#[test]
fn futures_thread_pool_mutual_exclusion() {
    use futures_executor::ThreadPool;
    let pool = ThreadPool::builder().pool_size(4).create().unwrap();
    let locks = KeyedMutex::new();
    let probe = Arc::new(Probe::default());
    let (tx, rx) = std::sync::mpsc::channel();
    for i in 0..32u32 {
        let (locks, probe, tx) = (locks.clone(), probe.clone(), tx.clone());
        pool.spawn_ok(async move {
            for _ in 0..25 {
                let key = i % 2;
                let _g = locks.lock(key).await;
                probe.enter(key);
                std::thread::yield_now();
                probe.leave(key);
            }
            tx.send(()).unwrap();
        });
    }
    drop(tx);
    assert_eq!(rx.iter().count(), 32);
    assert_eq!(probe.max_seen.load(Ordering::SeqCst), 1);
    assert_eq!(probe.done.load(Ordering::SeqCst), 32 * 25);
    assert!(locks.is_idle());
}

#[test]
fn std_threads_with_block_on() {
    let locks = KeyedMutex::new();
    let counter = Arc::new(Mutex::new(0u64));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let (locks, counter) = (locks.clone(), counter.clone());
            std::thread::spawn(move || {
                for _ in 0..200 {
                    futures_executor::block_on(async {
                        let _g = locks.lock("shared").await;
                        let v = *counter.lock().unwrap();
                        std::thread::yield_now();
                        *counter.lock().unwrap() = v + 1;
                    });
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(*counter.lock().unwrap(), 8 * 200);
    assert!(locks.is_idle());
}
