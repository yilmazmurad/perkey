//! Serialise balance updates per user while different users run in parallel.
//!
//! Run with: `cargo run --example per_user`

use perkey::KeyedMutex;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[tokio::main]
async fn main() {
    let locks: KeyedMutex<u32> = KeyedMutex::new();
    let balances = Arc::new(Mutex::new(HashMap::<u32, i64>::new()));

    let mut tasks = Vec::new();
    for i in 0..30 {
        let (locks, balances) = (locks.clone(), balances.clone());
        tasks.push(tokio::spawn(async move {
            let user = i % 3;
            // Only one read-modify-write per user at a time.
            let _guard = locks.lock(user).await;
            let current = *balances.lock().unwrap().get(&user).unwrap_or(&0);
            tokio::time::sleep(Duration::from_millis(5)).await; // e.g. a DB call
            balances.lock().unwrap().insert(user, current + 10);
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    let balances = balances.lock().unwrap();
    for user in 0..3 {
        println!("user {user}: {}", balances[&user]);
        assert_eq!(balances[&user], 100);
    }
    assert!(locks.is_idle());
    println!("all balances consistent, no leftover lock entries");
}
