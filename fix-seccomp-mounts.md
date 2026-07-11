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

## Acceptance Criteria

- [x] CRI mount propagation maps to the OCI `rootfsPropagation` values youki
      accepts (`shared`/`slave`, not the `r`-prefixed forms it rejects), so
      `rshared`/`rslave` bind-mount containers build a valid spec and start
      instead of failing spec validation. Covered by
      `build_tenant_spec_maps_mount_propagation_to_rootfs_propagation`.
- [x] The per-mount OCI option keeps the recursive `rshared`/`rslave`/
      `rprivate` form (youki parses these as mount options), verified in the
      same test.
- [x] Localhost seccomp profiles are loaded from the kubelet's absolute
      `localhost_ref` path and the exact cri-tools block-chmod / block-hostname
      profiles parse and resolve into the OCI `linux.seccomp` object. Covered by
      `localhost_profile_loads_critest_block_profiles`.
- [x] An empty/zero-valued `SecurityProfile` resolves to the runtime-default
      errno allowlist profile (the "seccomp default" case). Covered by
      `empty_security_profile_resolves_to_runtime_default`.
- [x] Privileged containers resolve to unconfined seccomp regardless of the
      requested profile (including an explicit localhost profile). Covered by
      `privileged_ignores_localhost_profile` and `privileged_is_always_unconfined`.
- [ ] Full end-to-end critest conformance for the mount-propagation, seccomp,
      and privileged/all-capabilities buckets re-run and passing. Not validated
      in this workspace: critest requires running auraed as root with real
      privileged pod sandboxes, which this environment cannot exercise. The
      remaining runtime-only behaviours (seccomp enforcement through the
      tenant-exec intermediate; privileged / all-capabilities `ExecSync`) were
      analysed but not reproduced here, so they are left unchecked.