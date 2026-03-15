# TFTP Implementation Improvement Plan

## Executive Summary

Based on RFC coverage analysis, this plan outlines the priority improvements needed to achieve comprehensive TFTP protocol compliance.

---

## Priority 1: RFC 1350 Edge Cases (Week 1)

### Task 1.1: Netascii Mode Support
**File**: `src/client.rs`, `src/server.rs`, `tests/phase1_base_protocol.rs`

**Implementation**:
- Add mode conversion in client: CRLF → LF for netascii uploads
- Add mode conversion in server: LF → CRLF for netascii downloads
- Handle 8-bit ASCII as specified

**Tests**:
```rust
#[tokio::test]
async fn test_netascii_upload_crlf_conversion()
#[tokio::test]
async fn test_netascii_download_crlf_conversion()
#[tokio::test]
async fn test_netascii_binary_data_preserved()
```

**Estimated effort**: 2 hours

---

### Task 1.2: Zero-Length File Transfer
**File**: `tests/phase1_base_protocol.rs`

**Scenario**: File with 0 bytes (not 512n bytes)
- Client sends RRQ for empty file
- Server responds with DATA block 1, 0 bytes
- Client ACKs and terminates

**Tests**:
```rust
#[tokio::test]
async fn test_zero_length_file_download()
#[tokio::test]
async fn test_zero_length_file_upload()
```

**Estimated effort**: 1 hour

---

### Task 1.3: Filename Edge Cases
**File**: `tests/phase1_base_protocol.rs`, `src/server.rs`

**Scenarios**:
- Empty filename → ERROR 1 (FILE_NOT_FOUND) or ERROR 4 (ILLEGAL_OPERATION)
- Very long filename (>255 chars) → handle or reject
- Path traversal (../) → reject for security

**Tests**:
```rust
#[tokio::test]
async fn test_empty_filename_rejected()
#[tokio::test]
async fn test_very_long_filename()
#[tokio::test]
async fn test_path_traversal_rejected()
```

**Estimated effort**: 2 hours

---

### Task 1.4: Complete Error Code Coverage
**File**: `tests/phase1_base_protocol.rs`

**Missing**: Error code 7 (NO_SUCH_USER)

**Tests**:
```rust
#[tokio::test]
async fn test_error_code_7_no_such_user()
#[tokio::test]
async fn test_error_code_0_custom_message()
```

**Estimated effort**: 1 hour

---

## Priority 2: RFC 2347 Robustness (Week 1-2)

### Task 2.1: Multiple Options in Single Request
**File**: `tests/phase2_option_negotiation.rs`

**Scenario**: Client requests blksize + tsize + timeout together

**Tests**:
```rust
#[tokio::test]
async fn test_multiple_options_blksize_tsize()
#[tokio::test]
async fn test_multiple_options_all_three()
#[tokio::test]
async fn test_options_different_order()
```

**Estimated effort**: 2 hours

---

### Task 2.2: Partial Option Acceptance
**File**: `tests/phase2_option_negotiation.rs`, `src/server.rs`

**Scenario**: Server accepts some options, ignores others

**Tests**:
```rust
#[tokio::test]
async fn test_server_accepts_blksize_ignores_timeout()
#[tokio::test]
async fn test_server_accepts_none_uses_defaults()
#[tokio::test]
async fn test_client_uses_only_acknowledged_options()
```

**Estimated effort**: 3 hours

---

### Task 2.3: Case-Insensitive Option Names
**File**: `tests/phase2_option_negotiation.rs`

**Scenario**: BLKSIZE, BlkSize, blksize should all work

**Tests**:
```rust
#[tokio::test]
async fn test_option_name_uppercase()
#[tokio::test]
async fn test_option_name_mixed_case()
#[tokio::test]
async fn test_option_name_lowercase()
```

**Estimated effort**: 1 hour

---

### Task 2.4: OACK Error Handling
**File**: `tests/phase2_option_negotiation.rs`

**Scenario**: Server sends OACK with unrequested option → client should ERROR 8

**Tests**:
```rust
#[tokio::test]
async fn test_oack_with_unrequested_option_error()
#[tokio::test]
async fn test_option_negotiation_failed_error_code_8()
```

**Estimated effort**: 2 hours

---

## Priority 3: RFC 2348 Blocksize Edge Cases (Week 2)

### Task 3.1: Blocksize Boundary Tests
**File**: `tests/phase3_blocksize.rs`

**Tests**:
```rust
#[tokio::test]
async fn test_blocksize_minimum_8_bytes()
#[tokio::test]
async fn test_blocksize_maximum_65464_bytes()
#[tokio::test]
async fn test_blocksize_just_below_minimum_rejected()
#[tokio::test]
async fn test_blocksize_just_above_maximum_rejected()
```

**Estimated effort**: 2 hours

---

### Task 3.2: Blocksize vs File Size
**File**: `tests/phase3_blocksize.rs`

**Tests**:
```rust
#[tokio::test]
async fn test_blocksize_larger_than_file()
#[tokio::test]
async fn test_blocksize_equals_file_size()
#[tokio::test]
async fn test_server_negotiates_smaller_blocksize()
```

**Estimated effort**: 2 hours

---

## Priority 4: RFC 2349 Timeout and Tsize (Week 2-3)

### Task 4.1: Tsize Option in RRQ
**File**: `src/server.rs`, `src/client.rs`, `tests/phase4_timeout_tsize.rs`

**Implementation**:
- Server reads file size and includes in OACK
- Client receives size for progress tracking

**Tests**:
```rust
#[tokio::test]
async fn test_tsize_in_rrq_response()
#[tokio::test]
async fn test_tsize_zero_for_unknown()
#[tokio::test]
async fn test_tsize_mismatch_detection()
```

**Estimated effort**: 4 hours

---

### Task 4.2: Tsize Option in WRQ
**File**: `src/server.rs`, `src/client.rs`, `tests/phase4_timeout_tsize.rs`

**Implementation**:
- Client sends expected file size
- Server echoes back in OACK
- Server validates size (error code 3 if too large)

**Tests**:
```rust
#[tokio::test]
async fn test_tsize_in_wrq_echo()
#[tokio::test]
async fn test_tsize_too_large_disk_full_error()
#[tokio::test]
async fn test_tsize_zero_in_wrq()
```

**Estimated effort**: 4 hours

---

### Task 4.3: Timeout Option
**File**: `src/server.rs`, `src/client.rs`, `tests/phase4_timeout_tsize.rs`

**Implementation**:
- Parse timeout option (1-255 seconds)
- Apply to retransmission logic
- Validate range

**Tests**:
```rust
#[tokio::test]
async fn test_timeout_option_negotiation()
#[tokio::test]
async fn test_timeout_minimum_1_second()
#[tokio::test]
async fn test_timeout_maximum_255_seconds()
#[tokio::test]
async fn test_timeout_out_of_range_rejected()
```

**Estimated effort**: 6 hours

---

## Priority 5: RFC 2090 Multicast (Optional, Week 4+)

### Task 5.1: Multicast Option Parsing
**File**: `src/packet.rs`, `tests/phase5_multicast.rs`

**Tests**:
```rust
#[tokio::test]
async fn test_multicast_option_parse()
#[tokio::test]
async fn test_multicast_oack_format()
```

**Estimated effort**: 2 hours

---

### Task 5.2: Multicast Data Flow
**File**: `src/server.rs`, `tests/phase5_multicast.rs`

**Implementation**:
- Master client selection
- Multicast packet transmission
- ACK handling from master only

**Tests**:
```rust
#[tokio::test]
async fn test_multicast_basic_flow()
#[tokio::test]
async fn test_multicast_master_client_rotation()
```

**Estimated effort**: 8 hours

---

## Summary

### Total Estimated Effort
- **Priority 1**: 6 hours
- **Priority 2**: 8 hours
- **Priority 3**: 4 hours
- **Priority 4**: 14 hours
- **Priority 5**: 10 hours (optional)

**Total**: 42 hours (32 hours without multicast)

### New Test Files
1. `tests/phase1_base_protocol.rs` - RFC 1350 edge cases
2. `tests/phase4_timeout_tsize.rs` - RFC 2349 features
3. `tests/phase5_multicast.rs` - RFC 2090 (optional)

### Enhanced Test Files
1. `tests/phase2_option_negotiation.rs` - Add 6+ tests
2. `tests/phase3_blocksize.rs` - Add 4+ tests

### Target Metrics
- **Additional tests**: 40+
- **Total tests**: 140+
- **RFC coverage**: 85%+ (excluding multicast)

---

## Next Steps

1. **Immediate**: Create `tests/phase1_base_protocol.rs` with RFC 1350 edge cases
2. **This week**: Complete Priority 1 (netascii, zero-length, filenames, error codes)
3. **Next week**: Priorities 2-3 (option robustness, blocksize edges)
4. **Following week**: Priority 4 (tsize, timeout)
5. **Future**: Evaluate multicast requirements
