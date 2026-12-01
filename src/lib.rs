//! # perkey
//!
//! Runtime-agnostic, zero-dependency **async per-key mutex** and **per-key
//! semaphore** for Rust.
//!
//! Use it when you need to serialise (or bound) work *per resource* — per user
//! id, per file path, per cache key, per tenant — without one global lock and
//! without tying your library to a particular executor.
//!
//! * Works on any executor (Tokio, smol, async-std, `futures` executors,
//!   embassy-style custom executors…): only `std::task` is used, no timers and
//!   no runtime calls.
//! * Zero dependencies.
//! * Fair: waiters for the same key are served in FIFO order with direct
//!   hand-off, so a key cannot be "barged" by late arrivals.
//! * Cancel-safe: dropping a pending [`Acquire`] future removes it from the
//!   queue; dropping one that was already granted passes the permit on.
//! * Self-cleaning: a key's bookkeeping entry is removed as soon as nobody
//!   holds or waits for it, so memory does not grow with the key space.
//! * Owned guards: [`Permit`] is `'static` (and `Send`/`Sync` when `K` is), so
//!   it can be moved into spawned tasks.
//!
//! ```
//! use perkey::KeyedMutex;
//!
//! # futures_executor::block_on(async {
//! let locks = KeyedMutex::new();
//!
//! let guard = locks.lock("user:42").await;
//! assert!(locks.is_locked("user:42"));
//! assert!(locks.try_lock("user:42").is_none()); // same key: busy
//! assert!(locks.try_lock("user:7").is_some()); // other keys are independent
//! drop(guard);
//!
//! assert!(locks.is_idle()); // entry cleaned up automatically
//! # });
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]

use std::borrow::Borrow;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::hash::Hash;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // No user code ever runs while our internal locks are held, so a poisoned
    // lock can only come from an aborted panic elsewhere; the data is still
    // consistent.
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug)]
struct Waiter {
    granted: bool,
    waker: Option<Waker>,
}

type WaiterRef = Arc<Mutex<Waiter>>;

#[derive(Debug)]
struct Slot {
    /// Number of permits currently held for this key.
    active: usize,
    /// Tasks waiting for a permit, oldest first.
    waiters: VecDeque<WaiterRef>,
}

struct Inner<K> {
    limit: usize,
    slots: Mutex<HashMap<K, Slot>>,
}

impl<K: Eq + Hash> Inner<K> {
    fn slots(&self) -> MutexGuard<'_, HashMap<K, Slot>> {
        lock(&self.slots)
    }

    /// Gives one permit for `key` back: hands it to the oldest waiter, or
    /// frees it (and drops the entry when the key becomes idle).
    fn release(&self, key: &K) {
        let waker = {
            let mut slots = self.slots();
            let Some(slot) = slots.get_mut(key) else {
                debug_assert!(false, "released a key that is not tracked");
                return;
            };
            if let Some(next) = slot.waiters.pop_front() {
                let mut next = lock(&next);
                next.granted = true;
                next.waker.take()
            } else {
                slot.active -= 1;
                if slot.active == 0 {
                    slots.remove(key);
                }
                None
            }
        };
        // Wake outside of the lock.
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// An async semaphore that keeps an independent permit count for every key.
///
/// Each key may be held by at most `permits_per_key` holders at the same time;
/// different keys never block each other. Cloning is cheap and clones share
/// state.
///
/// ```
/// use perkey::KeyedSemaphore;
///
/// # futures_executor::block_on(async {
/// // At most 2 concurrent downloads per host.
/// let per_host = KeyedSemaphore::new(2);
///
/// let a = per_host.acquire("example.com").await;
/// let b = per_host.acquire("example.com").await;
/// assert!(per_host.try_acquire("example.com").is_none());
/// assert!(per_host.try_acquire("rust-lang.org").is_some());
///
/// drop(a);
/// assert!(per_host.try_acquire("example.com").is_some());
/// # drop(b);
/// # });
/// ```
pub struct KeyedSemaphore<K> {
    inner: Arc<Inner<K>>,
}

impl<K> Clone for KeyedSemaphore<K> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<K: Eq + Hash> fmt::Debug for KeyedSemaphore<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyedSemaphore")
            .field("permits_per_key", &self.inner.limit)
            .field("tracked_keys", &self.tracked_keys())
            .finish()
    }
}

impl<K: Eq + Hash> KeyedSemaphore<K> {
    /// Creates a semaphore that allows `permits_per_key` concurrent holders
    /// for each key.
    ///
    /// # Panics
    ///
    /// Panics if `permits_per_key` is zero.
    pub fn new(permits_per_key: usize) -> Self {
        assert!(permits_per_key > 0, "permits_per_key must be at least 1");
        Self {
            inner: Arc::new(Inner {
                limit: permits_per_key,
                slots: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// The configured number of permits per key.
    pub fn permits_per_key(&self) -> usize {
        self.inner.limit
    }

    /// Waits for a permit for `key`.
    ///
    /// The returned future is cancel-safe: dropping it before completion
    /// leaves the semaphore exactly as if it had never been created.
    pub fn acquire(&self, key: K) -> Acquire<K> {
        Acquire {
            inner: Arc::clone(&self.inner),
            key: Some(key),
            waiter: None,
        }
    }

    /// Takes a permit for `key` immediately if one is free and nobody is
    /// already queued for it.
    pub fn try_acquire(&self, key: K) -> Option<Permit<K>>
    where
        K: Clone,
    {
        let mut slots = self.inner.slots();
        match slots.get_mut(&key) {
            None => {
                slots.insert(
                    key.clone(),
                    Slot {
                        active: 1,
                        waiters: VecDeque::new(),
                    },
                );
            }
            Some(slot) if slot.active < self.inner.limit && slot.waiters.is_empty() => {
                slot.active += 1;
            }
            Some(_) => return None,
        }
        drop(slots);
        Some(Permit {
            inner: Arc::clone(&self.inner),
            key,
        })
    }

    /// Number of permits currently held for `key`.
    pub fn active<Q>(&self, key: &Q) -> usize
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.inner.slots().get(key).map_or(0, |s| s.active)
    }

    /// Number of tasks currently waiting for `key`.
    pub fn waiting<Q>(&self, key: &Q) -> usize
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.inner.slots().get(key).map_or(0, |s| s.waiters.len())
    }

    /// Number of keys that are currently held or waited for.
    pub fn tracked_keys(&self) -> usize {
        self.inner.slots().len()
    }

    /// `true` when no key is held or waited for.
    pub fn is_idle(&self) -> bool {
        self.inner.slots().is_empty()
    }
}

/// Future returned by [`KeyedSemaphore::acquire`] and [`KeyedMutex::lock`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct Acquire<K: Eq + Hash> {
    inner: Arc<Inner<K>>,
    key: Option<K>,
    waiter: Option<WaiterRef>,
}

// We never pin-project into `K`, so the future is always `Unpin`.
impl<K: Eq + Hash> Unpin for Acquire<K> {}

impl<K: Eq + Hash + fmt::Debug> fmt::Debug for Acquire<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Acquire")
            .field("key", &self.key)
            .field("queued", &self.waiter.is_some())
            .finish()
    }
}

impl<K: Eq + Hash + Clone> Acquire<K> {
    fn finish(&mut self) -> Permit<K> {
        self.waiter = None;
        Permit {
            inner: Arc::clone(&self.inner),
            key: self.key.take().expect("Acquire polled after completion"),
        }
    }
}

impl<K: Eq + Hash + Clone> Future for Acquire<K> {
    type Output = Permit<K>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let key = this.key.as_ref().expect("Acquire polled after completion");

        match &this.waiter {
            None => {
                let mut slots = this.inner.slots();
                match slots.get_mut(key) {
                    None => {
                        slots.insert(
                            key.clone(),
                            Slot {
                                active: 1,
                                waiters: VecDeque::new(),
                            },
                        );
                    }
                    Some(slot) if slot.active < this.inner.limit && slot.waiters.is_empty() => {
                        slot.active += 1;
                    }
                    Some(slot) => {
                        let waiter = Arc::new(Mutex::new(Waiter {
                            granted: false,
                            waker: Some(cx.waker().clone()),
                        }));
                        slot.waiters.push_back(Arc::clone(&waiter));
                        drop(slots);
                        this.waiter = Some(waiter);
                        return Poll::Pending;
                    }
                }
                drop(slots);
                Poll::Ready(this.finish())
            }
            Some(waiter) => {
                // `granted` is only written while the slot map is locked.
                let slots = this.inner.slots();
                let mut state = lock(waiter);
                if state.granted {
                    drop(state);
                    drop(slots);
                    return Poll::Ready(this.finish());
                }
                match &state.waker {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    _ => state.waker = Some(cx.waker().clone()),
                }
                Poll::Pending
            }
        }
    }
}

impl<K: Eq + Hash> Drop for Acquire<K> {
    fn drop(&mut self) {
        let Some(waiter) = self.waiter.take() else {
            return;
        };
        let Some(key) = self.key.take() else {
            return;
        };
        let granted = {
            let mut slots = self.inner.slots();
            let granted = lock(&waiter).granted;
            if !granted {
                if let Some(slot) = slots.get_mut(&key) {
                    slot.waiters.retain(|w| !Arc::ptr_eq(w, &waiter));
                }
            }
            granted
        };
        if granted {
            // We were handed a permit but nobody will use it: pass it on.
            self.inner.release(&key);
        }
    }
}

/// An owned permit for one key. The permit is released when dropped.
///
/// Also used as the guard type of [`KeyedMutex`] (see [`KeyedMutexGuard`]).
pub struct Permit<K: Eq + Hash> {
    inner: Arc<Inner<K>>,
    key: K,
}

impl<K: Eq + Hash> Permit<K> {
    /// The key this permit belongs to.
    pub fn key(&self) -> &K {
        &self.key
    }
}

impl<K: Eq + Hash + fmt::Debug> fmt::Debug for Permit<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Permit").field("key", &self.key).finish()
    }
}

impl<K: Eq + Hash> Drop for Permit<K> {
    fn drop(&mut self) {
        self.inner.release(&self.key);
    }
}

/// Guard returned by [`KeyedMutex::lock`]; unlocks the key when dropped.
pub type KeyedMutexGuard<K> = Permit<K>;

/// An async mutex that locks individual keys instead of a whole value.
///
/// `KeyedMutex<K>` is a [`KeyedSemaphore`] with one permit per key. Locking
/// `"a"` never blocks tasks locking `"b"`. Cloning is cheap and clones share
/// state.
pub struct KeyedMutex<K> {
    sem: KeyedSemaphore<K>,
}

impl<K> Clone for KeyedMutex<K> {
    fn clone(&self) -> Self {
        Self {
            sem: self.sem.clone(),
        }
    }
}

impl<K: Eq + Hash> fmt::Debug for KeyedMutex<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyedMutex")
            .field("tracked_keys", &self.tracked_keys())
            .finish()
    }
}

impl<K: Eq + Hash> Default for KeyedMutex<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Eq + Hash> KeyedMutex<K> {
    /// Creates an empty keyed mutex.
    pub fn new() -> Self {
        Self {
            sem: KeyedSemaphore::new(1),
        }
    }

    /// Waits until `key` is free and locks it.
    ///
    /// Waiters for the same key are served in FIFO order. The future is
    /// cancel-safe.
    pub fn lock(&self, key: K) -> Acquire<K> {
        self.sem.acquire(key)
    }

    /// Locks `key` immediately if it is free.
    pub fn try_lock(&self, key: K) -> Option<KeyedMutexGuard<K>>
    where
        K: Clone,
    {
        self.sem.try_acquire(key)
    }

    /// `true` if `key` is currently locked.
    pub fn is_locked<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.sem.active(key) > 0
    }

    /// Number of tasks waiting for `key`.
    pub fn waiting<Q>(&self, key: &Q) -> usize
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.sem.waiting(key)
    }

    /// Number of keys that are currently locked or waited for.
    pub fn tracked_keys(&self) -> usize {
        self.sem.tracked_keys()
    }

    /// `true` when no key is locked or waited for.
    pub fn is_idle(&self) -> bool {
        self.sem.is_idle()
    }
}
