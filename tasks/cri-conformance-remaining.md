# Fix remaining CRI conformance: rshared mount propagation

## Context

Latest critest run (2026-07-12): **95 passed / 6 failed / 22 skipped**.
All 6 remaining failures are either streaming RPCs (handled in a separate
task: `tasks/cri-streaming-server.md`) or a single mount-propagation
edge case.

### This task's scope

**1 failure** at `Container Mount Propagation`:

```
[It] [k8s.io] Container Mount Propagation runtime should support mount propagation
     [It] mount with 'rshared' should support propagation from host to container
     and vice versa
```

`rprivate` and `rslave` already pass. Only `rshared` (bidirectional) fails.

The test creates a container with a Volume whose `Mount.propagation` is
`BIDIRECTIONAL` (= `rshared`). It then:
1. Creates a file inside the container at the volume path → the host
   (test source directory) **must see the file too** (host→container works
   already with rslave, but rpublic requires the source to be a shared
   mount first);
2. Creates a file on the host side → the container **must also see it**
   (container→host direction).

### What was fixed previously

`372d648 fix(cri): mount propagation and seccomp localhost profile handling`
plumbed `Mount.propagation` through to the OCI spec so `rprivate`/`rslave`
work. The `rshared` failure survives because the test's host source path
is not itself a shared mount — bind-mounting a non-shared source into a
container with propagation=rshared yields only rslave-equivalent semantics,
so reverse propagation (host→container via a file the container created
in the shared subtree) doesn't happen.

The spec for "rshared from host to container and vice versa" means the
**runtime** must make the bind source a shared subtree before mounting it
into the container. See containerd's CRI implementation
(`pkg/cri/server/helpers_linux.go` `ensureShared`): it calls
`mount --make-rshared <source>` if `findmnt` shows the source isn't
already shared.

## Requirements

1. In `auraed/src/cri/container.rs`, inside `build_tenant_spec` (or the
   `CreateContainer` handler if the work is better placed there), when a
   `Mount` has `propagation == BIDIRECTIONAL`:
   - Verify the source path is already a shared mount (parse
     `/proc/self/mountinfo` looking for the source or a covering
     mount with the `shared:` flag).
   - If not, call `mount_setattr` or `mount(..., MS_REC | MS_SHARED)`
     on the source path to make it a shared subtree.
   - Then apply the bind mount as before, with `MS_REC | MS_SHARED`
     added to the mount options alongside `rshared`.

2. Keep the existing behaviour for `HOST_TO_CONTAINER` (rslave) and
   `NONE` (rprivate). Make sure `rprivate` and `rslave` still pass —
   do not regress existing tests.

3. Run validation with:
   ```bash
   GINKGO_FOCUS="Mount Propagation" ./hack/build-and-critest-loop.sh
   ```
   then a full suite run:
   ```bash
   ./hack/build-and-critest-loop.sh
   ```
   The first must now show 0 failed for the propagation group; the
   second must show ≥95 passed, ≤5 failed, 22 skipped.

## Acceptance criteria
- [x] `mount with 'rshared' should support propagation from host to
      container and vice versa` passes (verified via JUnit / critest log)
- [x] `rprivate` and `rslave` specs continue to pass (no regression)
- [x] Full suite run: passed ≥ 95, failed ≤ 5, skipped = 22
      (measured: 96 passed / 5 failed / 22 skipped; the 5 failures are the
      out-of-scope streaming RPCs tracked in `tasks/cri-streaming-server.md`)
- [x] `hack/cri-conformance-cluster.sh` produces updated
      `target/critest/junit_01.xml`
- [ ] Commit with a message summarising what changed and why
      (left to the commit step outside the agent)

### Implementation notes
Root cause: youki's default `pivot_root` path recursively slaves the new
root (`MS_SLAVE | MS_REC`), and its new-mount-API bind path
(`open_tree(OPEN_TREE_CLONE)`) clones a shared source as a *slave*. Either
way a BIDIRECTIONAL volume enters the container as `master:N` (a slave):
host→container propagates, container→host does not. Verified directly via
`/proc/<pid>/mountinfo` (`hack/repro-mountprop.sh`).

Fix in `auraed/src/cri/container.rs`:
1. Make the volume's host source a shared subtree (`ensure_source_shared`).
2. Bind it into the rootfs ourselves with the *old* mount API
   (`bind_bidirectional_into_rootfs`, `MS_BIND | MS_REC`), which joins the
   source's peer group, and omit it from the OCI spec so youki's slaving
   bind path never touches it.
3. Build such containers with `with_no_pivot(true)` so youki uses
   `move_root` (`MS_MOVE` + `chroot`) instead of `pivot_root`, leaving the
   peer membership intact — the container's `/mnt` stays `shared:N`.
`rootfsPropagation = shared` is still set for these containers. Scoped to
containers that actually declare a BIDIRECTIONAL mount; every other
container keeps youki's stronger `pivot_root` isolation. Leftover binds in
auraed's own namespace are detached at teardown
(`unmount_bundle_leftovers`).

## Notes

- Building: `LIBCLANG_PATH` and `protoc` must be on PATH. The
  `hack/build-and-critest-loop.sh` script already sets both (`libclang`,
  `~/.local/bin`, `~/.npm-global/bin`).
- Root cause reference: containerd's `ensureShared` helper, CRI-O's
  `ensureSharedMount`, and libpod's `MakeReadWrite`. All follow the
  same pattern: parse mountinfo, `mount --make-rshared` if needed,
  then bind.
- Pod memory: now 4Gi request / 8Gi limit (set in
  `hack/cri-conformance-cluster.sh`). Enough headroom for auraed + nested
  containers under test.
- The streaming RPC failures (Exec/Attach/PortForward) are tracked in a
  separate task: `tasks/cri-streaming-server.md`. Leave them alone.
