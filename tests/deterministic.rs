//! Deterministic tests that poll futures by hand (no runtime involved).

use perkey::{KeyedMutex, KeyedSemaphore, Permit};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

#[derive(Default)]
struct CountingWaker(AtomicUsize);

impl Wake for CountingWaker {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn waker() -> (Arc<CountingWaker>, Waker) {
    let c = Arc::new(CountingWaker::default());
    (c.clone(), Waker::from(c))
}

fn poll<F: Future + Unpin>(f: &mut F, w: &Waker) -> Poll<F::Output> {
    Pin::new(f).poll(&mut Context::from_waker(w))
}

#[test]
fn try_lock_and_cleanup() {
    let m = KeyedMutex::new();
    assert!(m.is_idle());
    let g = m.try_lock("a").expect("free");
    assert_eq!(*g.key(), "a");
    assert!(m.is_locked("a"));
    assert!(m.try_lock("a").is_none());
    assert_eq!(m.tracked_keys(), 1);
    drop(g);
    assert!(!m.is_locked("a"));
    assert!(m.is_idle());
}

#[test]
fn different_keys_are_independent() {
    let m = KeyedMutex::new();
    let a = m.try_lock(1).unwrap();
    let b = m.try_lock(2).unwrap();
    let c = m.try_lock(3).unwrap();
    assert_eq!(m.tracked_keys(), 3);
    drop((a, b, c));
    assert!(m.is_idle());
}

#[test]
fn lock_ready_immediately_when_free() {
    let m = KeyedMutex::new();
    let (_c, w) = waker();
    let mut f = m.lock("k");
    assert!(matches!(poll(&mut f, &w), Poll::Ready(_)));
    assert!(m.is_idle(), "guard was dropped right away");
}

#[test]
fn waiter_is_woken_and_receives_lock() {
    let m = KeyedMutex::new();
    let g = m.try_lock("k").unwrap();
    let (count, w) = waker();
    let mut f = m.lock("k");
    assert!(poll(&mut f, &w).is_pending());
    assert_eq!(m.waiting("k"), 1);
    assert_eq!(count.0.load(Ordering::SeqCst), 0);

    drop(g);
    assert_eq!(count.0.load(Ordering::SeqCst), 1, "woken on release");
    // Hand-off: key is still locked on behalf of the waiter.
    assert!(m.is_locked("k"));
    assert!(m.try_lock("k").is_none(), "no barging after hand-off");

    let g2 = match poll(&mut f, &w) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("should be ready"),
    };
    assert_eq!(m.waiting("k"), 0);
    drop(g2);
    assert!(m.is_idle());
}

#[test]
fn fifo_order() {
    let m = KeyedMutex::new();
    let first = m.try_lock("k").unwrap();
    let (_c, w) = waker();
    let mut futs: Vec<_> = (0..4).map(|_| m.lock("k")).collect();
    for f in futs.iter_mut() {
        assert!(poll(f, &w).is_pending());
    }
    assert_eq!(m.waiting("k"), 4);
    drop(first);

    let mut order = Vec::new();
    let mut held: Option<Permit<&str>> = None;
    for _round in 0..4 {
        let mut granted = None;
        for (i, f) in futs.iter_mut().enumerate() {
            if order.contains(&i) {
                continue;
            }
            if let Poll::Ready(g) = poll(f, &w) {
                assert!(granted.is_none(), "only one waiter may hold the lock");
                granted = Some((i, g));
            }
        }
        let (i, g) = granted.expect("someone must be granted");
        order.push(i);
        held = Some(g);
        drop(held.take());
    }
    assert_eq!(order, vec![0, 1, 2, 3]);
    drop(held);
    drop(futs);
    assert!(m.is_idle());
}

#[test]
fn cancelling_pending_waiter_removes_it() {
    let m = KeyedMutex::new();
    let g = m.try_lock("k").unwrap();
    let (_c, w) = waker();
    let mut a = m.lock("k");
    let mut b = m.lock("k");
    assert!(poll(&mut a, &w).is_pending());
    assert!(poll(&mut b, &w).is_pending());
    assert_eq!(m.waiting("k"), 2);
    drop(a);
    assert_eq!(m.waiting("k"), 1);
    drop(g);
    assert!(matches!(poll(&mut b, &w), Poll::Ready(_)));
    drop(b);
    assert!(m.is_idle());
}

#[test]
fn cancelling_granted_waiter_passes_lock_on() {
    let m = KeyedMutex::new();
    let g = m.try_lock("k").unwrap();
    let (count_b, wb) = waker();
    let (_ca, wa) = waker();
    let mut a = m.lock("k");
    let mut b = m.lock("k");
    assert!(poll(&mut a, &wa).is_pending());
    assert!(poll(&mut b, &wb).is_pending());

    drop(g); // granted to `a`
    assert_eq!(count_b.0.load(Ordering::SeqCst), 0);
    drop(a); // `a` never used it -> must go to `b`
    assert_eq!(count_b.0.load(Ordering::SeqCst), 1);
    let gb = match poll(&mut b, &wb) {
        Poll::Ready(g) => g,
        Poll::Pending => panic!("b should own the lock"),
    };
    drop(gb);
    assert!(m.is_idle());
}

#[test]
fn cancelling_last_granted_waiter_cleans_up() {
    let m = KeyedMutex::new();
    let g = m.try_lock("k").unwrap();
    let (_c, w) = waker();
    let mut a = m.lock("k");
    assert!(poll(&mut a, &w).is_pending());
    drop(g);
    drop(a);
    assert!(m.is_idle());
}

#[test]
fn dropping_unpolled_future_is_noop() {
    let m: KeyedMutex<u8> = KeyedMutex::new();
    let f = m.lock(1);
    drop(f);
    assert!(m.is_idle());
}

#[test]
fn repoll_with_new_waker_uses_latest_waker() {
    let m = KeyedMutex::new();
    let g = m.try_lock("k").unwrap();
    let (old, w_old) = waker();
    let (new, w_new) = waker();
    let mut f = m.lock("k");
    assert!(poll(&mut f, &w_old).is_pending());
    assert!(poll(&mut f, &w_new).is_pending());
    drop(g);
    assert_eq!(old.0.load(Ordering::SeqCst), 0);
    assert_eq!(new.0.load(Ordering::SeqCst), 1);
    assert!(poll(&mut f, &w_new).is_ready());
}

#[test]
fn semaphore_limits_per_key() {
    let s = KeyedSemaphore::new(2);
    assert_eq!(s.permits_per_key(), 2);
    let a = s.try_acquire("k").unwrap();
    let b = s.try_acquire("k").unwrap();
    assert_eq!(s.active("k"), 2);
    assert!(s.try_acquire("k").is_none());
    let other = s.try_acquire("x").unwrap();

    let (count, w) = waker();
    let mut c = s.acquire("k");
    assert!(poll(&mut c, &w).is_pending());
    assert_eq!(s.waiting("k"), 1);

    drop(a);
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert_eq!(s.active("k"), 2, "permit handed off, not freed");
    let c = match poll(&mut c, &w) {
        Poll::Ready(p) => p,
        Poll::Pending => panic!("c should have a permit"),
    };
    drop((b, c, other));
    assert!(s.is_idle());
}

#[test]
fn semaphore_try_acquire_does_not_barge_queue() {
    let s = KeyedSemaphore::new(1);
    let a = s.try_acquire(7).unwrap();
    let (_c, w) = waker();
    let mut b = s.acquire(7);
    assert!(poll(&mut b, &w).is_pending());
    drop(a);
    assert!(s.try_acquire(7).is_none(), "queued waiter owns the permit");
    drop(b);
    assert!(s.try_acquire(7).is_some());
}

#[test]
#[should_panic(expected = "permits_per_key must be at least 1")]
fn zero_permits_panics() {
    let _ = KeyedSemaphore::<u8>::new(0);
}

#[test]
fn borrowed_lookups_with_string_keys() {
    let m: KeyedMutex<String> = KeyedMutex::new();
    let _g = m.try_lock("user:1".to_string()).unwrap();
    assert!(m.is_locked("user:1"));
    assert!(!m.is_locked("user:2"));
    assert_eq!(m.waiting("user:1"), 0);
}

#[test]
fn clones_share_state() {
    let m = KeyedMutex::new();
    let m2 = m.clone();
    let _g = m.try_lock(1).unwrap();
    assert!(m2.is_locked(&1));
    assert!(m2.try_lock(1).is_none());
}

#[test]
fn types_are_send_sync_static() {
    fn assert_send_sync<T: Send + Sync + 'static>() {}
    assert_send_sync::<KeyedMutex<String>>();
    assert_send_sync::<KeyedSemaphore<u64>>();
    assert_send_sync::<Permit<String>>();
    assert_send_sync::<perkey::Acquire<String>>();
}

#[test]
fn debug_output() {
    let m = KeyedMutex::new();
    let g = m.try_lock("k").unwrap();
    assert_eq!(format!("{m:?}"), "KeyedMutex { tracked_keys: 1 }");
    assert_eq!(format!("{g:?}"), "Permit { key: \"k\" }");
    let s: KeyedSemaphore<u8> = KeyedSemaphore::new(3);
    assert_eq!(
        format!("{s:?}"),
        "KeyedSemaphore { permits_per_key: 3, tracked_keys: 0 }"
    );
}
