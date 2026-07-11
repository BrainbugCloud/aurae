# Task: Fix Remaining CRI Conformance Failures

## Context

**Current status: 87/100 specs passed** (commit 7862d26).

## Remaining 13 Failures (from full suite)

### Security Context (2 failures)
- `Security Context bucket runtime should support Privileged is true`
- `Security Context bucket runtime should support adding ALL capabilities`

### Seccomp (4 failures)  
- `SeccompProfilePath should support seccomp localhost profile on the container`
- `SeccompProfilePath should support seccomp default on the container`
- `SeccompProfilePath runtime should ignore a seccomp profile that blocks setting hostname when privileged`

### Mount Propagation (3 failures)
- `mount with 'rprivate' should not support propagation`
- `mount with 'rshared' should support propagation from host to container and vice versa`
- `mount with 'rslave' should support propagation from host to container`

### Streaming (4 failures - expected, deferred)
- exec with tty=false/stdin=false
- exec with tty=true/stdin=true
- attach
- portforward

## Requirements

1. Fix privileged container handling (unconfined, not blocked by seccomp)
2. Fix localhost seccomp profile loading (path resolution)
3. Fix mount propagation enforcement (rprivate/rshared/rslave)
4. Re-run focused tests to validate fixes

## Files to Modify

- `auraed/src/cri/container.rs` - privileged handling, mount propagation
- `auraed/src/cri/seccomp.rs` - localhost profile loading path resolution