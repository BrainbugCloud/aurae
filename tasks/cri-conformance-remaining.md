# Fix Remaining CRI Conformance Failures (Phase 3b)

## Context

CRI conformance run completed on 2026-07-11: **87 passed / 13 failed / 22 skipped**.
Reports: `target/critest/junit_01.xml` + `target/critest/critest-cluster-run.log`.

### 13 Failures (3 groups)

**Security Context (5 failures)** — all produce `rpc error: code = Internal desc = container '<id>' fail` (container creation fails):
1. `runtime should support Privileged is true` — spec passes `security_context.privileged=true`; we likely don't propagate this to the OCI spec (the container's security context)
2. `runtime should support adding ALL capabilities` — spec passes extra caps via `security_context.capabilities`; must map to OCI `process.capabilities`
3. `should support seccomp localhost profile on the container` — container-level seccomp, not sandbox-level; spec sets `seccomp_profile_path: "localhost/path"` on the container config
4. `should support seccomp default on the container` — same, container-level seccomp with default profile
5. `runtime should ignore a seccomp profile that blocks setting hostname when privileged` — privileged container should override seccomp restrictions

**Streaming (4 failures)** — all return `UNIMPLEMENTED`:
6. `exec with tty=false, stdin=false` — ExecSync exists but critest wants the streaming `Exec` endpoint (HTTP via streaming server)
7. `exec with tty=true, stdin=true` — same
8. `attach` — streaming Attach
9. `portforward` — streaming PortForward

**Mount Propagation (4 failures)**:
10. `mount with 'rprivate' should not support propagation`
11. `mount with 'rshared' should support propagation host→container and vice versa`
12. `mount with 'rslave' should support propagation from host to container`
13. `portforward in host network` (this one is actually Streaming, not mount)

### 22 Skipped (expected, not actionable)
- 9: AppArmor disabled on host (arm64 kernel doesn't support AppArmor)
- 6: no runtime handler supporting user namespaces
- 5: generic skip (test infrastructure / optional features)
- 2: SupplementalGroupsPolicy not supported

## Requirements

1. **Quick wins first**: Fix the 5 Security Context failures. Read `auraed/src/cri/oci.rs` and `auraed/src/cri/runtime_service.rs` to find where container-level security context (privileged, capabilities, seccomp) should be applied. Container SecurityContext differs from pod-level: it comes via `ContainerConfig.Linux.SecurityContext`.

2. **Streaming Exec** (minimum viable): Implement the streaming `Exec` RPC so critest's `exec tty=false,stdin=false` passes. This needs a streaming server (HTTP on a second port) — look at how containerd/CRI-O implement it (SPDY/HTTP streaming). Reference the kubelet's streaming protocol. If a full streaming server is too complex for one pass, at minimum implement `Exec` (not Attach/PortForward) since it's needed for liveness/readiness probes.

3. **Mount propagation**: The previous commit (`372d648`) added mount propagation handling but 4 specs still fail. Check `auraed/src/cri/runtime_service.rs` CreateContainer or `tenant_container.rs` to see how `Mount.propagation` from the ContainerConfig is (not) mapped to OCI mount options (`rshared`, `rslave`, `rprivate`).

4. **Run conformance after implementing**: After each logical fix (security context, then streaming exec, then mount propagation), run `hack/build-and-critest-loop.sh` to validate progress. This script handles building with the correct environment variables (`LIBCLANG_PATH`, `protoc` on PATH) and runs the cluster conformance harness. Use `GINKGO_FOCUS` to target specific suites during dev:
   - Security context: `GINKGO_FOCUS="Security Context" ./hack/build-and-critest-loop.sh`
   - Streaming: `GINKGO_FOCUS="Streaming" ./hack/build-and-critest-loop.sh`
   - Mount: `GINKGO_FOCUS="Mount Propagation" ./hack/build-and-critest-loop.sh`

## Acceptance Criteria
- [ ] Security Context: all 5 security context specs pass (Privileged, ALL capabilities, seccomp localhost, seccomp default, seccomp + privileged hostname)
- [ ] Streaming: at minimum `exec tty=false,stdin=false` passes (the simplest exec case)
- [ ] Mount propagation: at least `rprivate` passes (the simplest case — just verify mount options are honored)
- [ ] critest re-run via `hack/cri-conformance-cluster.sh` produces updated JUnit in `target/critest/junit_01.xml`
- [ ] Plan file updated: `plans/cri-conformance-analysis.plan.md` — check off fixed items, add notes about what remains
- [ ] No regressions: pass count stays at ≥87, no new failures introduced

## Notes
- Build: `libclang` not on default path; use `export LIBCLANG_PATH="$HOME/.local/libclang/usr/lib/llvm-19/lib"` before `cargo build --target aarch64-unknown-linux-musl -p auraed`
- The "Internal" error on security context failures likely comes from `TenantContainer::create` or the libcontainer container builder — the container config may have OCI spec issues (e.g., privileged without correct namespace setup, or seccomp profile path that libcontainer can't resolve)
- Streaming exec in CRI works via a separate HTTP server — cri-tools expects the runtime to return streaming URLs from `Exec`/`Attach`/`PortForward` RPCs. The kubelet then connects to those URLs. Look at the proto: `ExecResponse` returns a `url` string.
- Mount propagation for OCI mounts maps to `mount.options` — CRI sends `Mount.propagation` as an enum (BIDIRECTIONAL=rshared, HOST_TO_CONTAINER=rslave, NONE=rprivate). Add to the mount options when building the OCI spec for tenant containers.
- For streaming exec, the simplest approach: tonic doesn't natively support SPDY, but the CRI spec supports HTTP/1.1 upgrade-based streaming. Check if `hyper` + `tokio-tungstenite` or the `streaming` crates can serve the exec endpoint. Alternatively, look at how cri-dockerd / frakti implement it (they're simpler reference implementations).
