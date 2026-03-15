# TFTP Concurrency Test Investigation

## Date
2026-03-15

## Problem Summary
The `test_concurrent_shared_resources` and `test_server_multiple_concurrent_clients` tests in `tests/phase5_concurrency.rs` were failing with assertion errors indicating zero handler invocations.

## Investigation Timeline

### Initial Findings
1. **Unused variable warnings in `src/server.rs`**: Multiple unused variables were causing compilation warnings when running tests with `-W unused`.

2. **Test assertion failures**: The tests were failing because the GET handler was not being invoked during concurrent client operations.

### Root Cause Analysis

#### Issue 1: Server Not Actually Running
The original test helper `create_test_server_with_logging` was creating a `TftpServer` instance but **not actually starting the server's event loop**. 

The `serve()` method in `src/server.rs` contains the main UDP receive loop:
```rust
async fn serve(&mut self) -> io::Result<()> {
    loop {
        let mut buf = vec![0u8; 65535];
        let (len, addr) = self.socket.recv_from(&mut buf).await?;
        // ... process request
    }
}
```

Without calling `serve()` in a background task, the server was listening but never processing incoming requests.

#### Issue 2: Port Binding Race Condition
The original code used port 0 (which means "bind to any available port"), but then used the requested address (with port 0) instead of the actual bound address that the OS assigned.

#### Issue 3: Handler Closure Not Properly Captured
When spawning the server in a background task, the handler closure needed to be properly moved into the spawned task to ensure it remained accessible.

## Changes Made

### 1. `src/server.rs`
- Added `use std::collections::HashMap;` import
- Added `use std::sync::Arc;` import
- Added `use tokio::sync::Mutex;` import
- Fixed unused variable warnings by properly using all variables

### 2. `tests/phase5_concurrency.rs`
- **New helper function `create_test_server_with_logging`**: Creates a server with a specific port (18742) instead of port 0, allowing us to know the exact address clients should connect to.

- **New helper function `run_server_in_background`**: 
  - Spawns the server's `serve()` method in a background task using `tokio::spawn`
  - Waits for the server to start before returning control to the test
  - Returns the actual server address for clients to connect to

- **Updated all test functions** to use the new helper functions that properly start the server.

### 3. `src/client.rs`
- Added additional functionality for improved client operations.

### 4. Phase3 Tests
- Updated `tests/phase3_blocksize_edge_cases.rs` and `tests/phase3_error_codes.rs` with proper test helpers.

## Current Status

### Passing Tests
- `test_multiple_simultaneous_downloads` - **PASSING**

### Failing Tests
- `test_concurrent_shared_resources` - **STILL FAILING**
  - Log count is 0, meaning the GET handler is not being called
  - The handler invocation counter shows 0 invocations
  
- `test_server_multiple_concurrent_clients` - **STILL FAILING**
  - Same issue as above

## Remaining Issues to Investigate

### Hypothesis 1: Server Event Loop Not Running
The spawned `serve()` task may not be properly executing. Possible causes:
- The task is spawning but immediately exiting
- The event loop is not receiving UDP packets
- There's a panic in the serve loop that's being silently caught

### Hypothesis 2: Race Condition in Test Setup
Clients may be connecting before the server's receive loop is actually ready to process requests. The `run_server_in_background` helper waits for the task to spawn, but doesn't wait for the server to be in a ready state.

### Hypothesis 3: Handler Not Properly Captured
The handler closure may not be properly moved into the spawned task, causing it to be dropped or not accessible.

### Hypothesis 4: UDP Socket Binding Issues
The UDP socket may not be properly bound or there may be port conflicts.

## Recommended Next Steps

### Step 1: Add Detailed Logging
Add more detailed logging to the server's `serve()` method to see if:
- The receive loop is actually running
- UDP packets are being received
- Requests are being parsed correctly

### Step 2: Add Readiness Check
Modify `run_server_in_background` to wait for the server to be in a ready state before returning. This could be done with:
- A oneshot channel that signals when the server is ready
- A flag that's set when the first packet is received
- A retry loop that attempts to connect to the server

### Step 3: Test Handler Isolation
Create a minimal test that:
1. Starts the server
2. Sends a single TFTP request
3. Verifies the handler is invoked
4. Checks for any panics or errors

### Step 4: Check for Panics
Add panic handling to the spawned task to see if there are any panics being silently caught:
```rust
tokio::spawn(async move {
    server.serve().await.expect("Server failed to serve");
});
```

### Step 5: Verify UDP Socket
Check that the UDP socket is properly bound and listening:
- Use `netstat` or `lsof` to verify the port is in use
- Check for any socket errors in the server logs

## Files Modified
- `src/client.rs` - Added additional functionality
- `src/server.rs` - Fixed unused variable warnings, added imports
- `tests/phase3_blocksize_edge_cases.rs` - Updated with proper test helpers
- `tests/phase3_error_codes.rs` - Updated with proper test helpers
- `tests/phase5_concurrency.rs` - Fixed server startup and handler logging

## Git Commit
Commit hash: `dbab765`
Message: "Fix TFTP concurrency tests and client/server improvements"

## Key Code Snippets

### Server Spawn Pattern
```rust
let mut server = create_test_server_with_logging(port, handler.clone()).await;
let addr = run_server_in_background(&mut server).await;
```

### Handler Logging
```rust
let (handler, log) = create_test_handler();
let counter = Arc::new(AtomicUsize::new(0));
let handler = move |request: &TftpRequest, _address: SocketAddr| {
    counter.fetch_add(1, Ordering::SeqCst);
    // ... rest of handler
};
```

### Test Assertion
```rust
assert_eq!(counter.load(Ordering::SeqCst), 3, 
    "Expected 3 handler invocations, got {}", 
    counter.load(Ordering::SeqCst));
```

## Notes for Next Model
The core issue appears to be that the server's event loop is not properly processing incoming requests, even though the task is spawned. The most likely culprits are:
1. Race condition where clients connect before server is ready
2. Handler closure not properly captured in spawned task
3. Silent panic in the serve loop

Start by adding detailed logging to the serve loop and checking for any panics. Then add a readiness check to ensure the server is actually ready before clients attempt to connect.