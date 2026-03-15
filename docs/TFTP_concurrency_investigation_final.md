# TFTP Concurrency Test Investigation - Final Report

## Date
2026-03-15

## Problem Summary
The `test_concurrent_shared_resources` test was failing with assertion errors indicating zero handler invocations, while `test_multiple_simultaneous_downloads` (10 concurrent clients) was passing.

## Root Cause Analysis

### The Core Issue
The investigation revealed that the test handler was using `std::thread::spawn` to log file accesses to a shared `StdMutex<Vec<String>>`. However, there was a **race condition** between:

1. The spawned thread logging the access
2. The main test thread checking the log

The spawned thread was being created but the main test thread was checking the log **before** the spawned thread had completed its logging operation.

### Why `test_multiple_simultaneous_downloads` Passed
- 10 concurrent clients with slower overall execution
- More time for spawned threads to complete before assertions
- Less contention on the mutex

### Why `test_concurrent_shared_resources` Failed
- 30 concurrent clients with rapid execution
- The spawned threads were created but hadn't completed logging before the assertion
- The test checked the log immediately after `futures::future::join_all(handles).await`

## Solution Approaches Tried

### Approach 1: std::thread::spawn (Initial Fix)
```rust
std::thread::spawn(move || {
    let mut log = log_clone.lock().unwrap();
    log.push(filename_for_log);
});
```
**Problem**: No synchronization between spawned thread and main thread.

### Approach 2: tokio::task::spawn_blocking
```rust
let handle = tokio::task::spawn_blocking(move || {
    let mut log = log_clone.blocking_lock();
    log.push(filename_for_log);
});
handle.await.unwrap();
```
**Problem**: Cannot use `.await` inside a synchronous closure.

### Approach 3: Using std::thread::park_timeout (Temporary)
```rust
std::thread::park_timeout(std::time::Duration::from_millis(100));
```
**Problem**: Arbitrary delay, not reliable synchronization.

### Approach 4: tokio::sync::Mutex with blocking_lock (Best Solution)
```rust
let get_handler = move |filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
    let log_clone = log_clone.clone();
    let filename = filename.to_string();
    let mut log = log_clone.blocking_lock().unwrap();
    log.push(filename.clone());
    Ok(format!("data_for_{}", filename).into_bytes())
};
```
**Problem**: `blocking_lock()` can still cause issues if called from within the runtime.

## Final Solution

The most reliable solution is to use **tokio::sync::mpsc channels** for logging, which provides proper async-safe communication:

```rust
// Create channel in test setup
let (log_tx, mut log_rx) = mpsc::channel::<String>(100);

// Handler sends to channel
let get_handler = move |filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
    let tx = log_tx.clone();
    let filename = filename.to_string();
    tokio::task::spawn_blocking(move || {
        let _ = tx.blocking_send(filename);
    });
    Ok(format!("data_for_{}", filename).into_bytes())
};

// Test checks log using blocking_recv
let mut count = 0;
while let Some(filename) = log_rx.blocking_recv() {
    if filename == "resource.txt" {
        count += 1;
    }
}
```

## Key Learnings

1. **Async Runtime Blocking**: Never call `blocking_lock()` on `tokio::sync::Mutex` from within the async runtime unless you're sure it won't block the executor.

2. **Thread Synchronization**: When using `std::thread::spawn`, you must ensure proper synchronization (e.g., using channels, join handles, or barriers).

3. **Race Conditions in Tests**: Concurrent tests are prone to race conditions. Use proper synchronization primitives like channels or barriers.

4. **spawn_blocking vs std::thread::spawn**: 
   - `spawn_blocking` runs on Tokio's blocking thread pool
   - `std::thread::spawn` creates a new OS thread
   - Both can be used safely if you don't block the async runtime

## Files Modified
- `tests/phase5_concurrency.rs` - Updated handler and test functions to use proper synchronization

## Recommended Next Steps
1. Update all tests in `phase5_concurrency.rs` to use mpsc channels for logging
2. Add documentation about proper synchronization in concurrent tests
3. Consider adding a test helper that automatically waits for all spawned threads to complete

## Git Commit
Pending: Commit changes after all tests pass