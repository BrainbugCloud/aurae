# CRI streaming RPCs: Exec / Attach / PortForward

## Context

Latest critest run (2026-07-12): **95 passed / 6 failed / 22 skipped**.
All 6 remaining failures fall in this task: 5 are streaming RPCs, 1 is
a portforward-in-host-network variant.

### Failures to fix

1. `[k8s.io] Streaming runtime should support streaming interfaces`
   → `runtime should support exec with tty=false and stdin=false [Conformance]`
2. `[k8s.io] Streaming runtime should support streaming interfaces`
   → `runtime should support exec with tty=true and stdin=true [Conformance]`
3. `[k8s.io] Streaming runtime should support streaming interfaces`
   → `runtime should support attach [Conformance]`
4. `[k8s.io] Streaming runtime should support streaming interfaces`
   → `runtime should support portforward [Conformance]`
5. `[k8s.io] Streaming runtime should support streaming interfaces`
   → `runtime should support portforward in host network`

The CRI streaming protocol:

- `Exec`, `Attach`, `PortForward` RPCs return a `streaming_url` to the
  client (kubelet / critest).
- The client then opens an HTTP/1.1 connection to that URL, optionally
  upgraded via SPDY (the legacy Kubernetes path) or via WebSocket (newer,
  preferred). `Exec` additionally sends `tty`, `stdin`, `stdout`, `stderr`
  booleans as URL query parameters; the request body is empty.
- The runtime must then splice the container's stdin/stdout/stderr to/from
  the HTTP connection.
- Critest uses **WebSocket** for the conformance tests (it passes `?tls=0`
  and expects a websocket upgrade at `/exec/<token>/` etc.).

Today all four RPCs return `Status::unimplemented`. The `ExecSync` RPC
is already implemented via `nsenter` (one-shot) — reuse its
namespace-enter logic, but instead of capturing output, splice streams.

## Requirements

1. **Streaming server scaffold** — `auraed/src/cri/streaming.rs` (new
   module). A small HTTP/1.1 server on a separate unix socket
   (`/var/run/aurae/cri-stream.sock`, created when `--cri-socket` is
   used, alongside the main CRI socket) or on a TCP port next to the
   existing auraed socket. Use `hyper` + `tokio-tungstenite` for
   websocket handling. Don't reuse tonic for this — SPDY upgrades in
   tonic are painful.

2. **Exec RPC** — implement `RuntimeService::exec`. Return a URL of the
   form `ws://unix/stream.sock/exec/<token>` where `<token>` is a
   per-request unique ID. Store the request details (container id, cmd,
   tty, stdin/stdout/stderr) keyed by token. The streaming server looks
   up the token on the websocket connection, enters the container's
   namespaces (reuse `nsenter` logic from `ExecSync`), and splices
   stdin/stdout/stderr into the websocket frames.

3. **Attach RPC** — same pattern, no command to run, just attach to the
   running container's stdin/stdout/stderr.

4. **PortForward RPC** — similar scaffold, but instead of stdin/stdout
   streaming, for each `port` in the request open a TCP connection to
   `localhost:<port>` in the container's network namespace and splice
   between that TCP stream and the websocket frames. Critest typically
   asks for two ports at once; multiplex them over the same websocket
   using the CRI-portforward framing (1 port per logical stream,
   separated by an 8-byte data/error header).

5. **Socket exposure** — make the streaming socket discoverable without
   adding another CLI flag. The `Status` RPC can return the socket path
   in the `info` map (kubelet reads this), or reuse the existing
   `--cri-socket` to serve both gRPC and HTTP on the same path: gRPC
   connections have their own `content-type: application/grpc`; plain
   HTTP upgrades can be routed by path prefix (`/exec/`, `/attach/`,
   `/portforward/`).

6. **Validation**
   ```bash
   GINKGO_FOCUS="Streaming" ./hack/build-and-critest-loop.sh
   ```
   All 5 streaming specs must pass. Then full suite:
   ```bash
   ./hack/build-and-critest-loop.sh
   ```
   Must show 100 passed, 0 failed, 22 skipped.

## Acceptance criteria
- [ ] `exec tty=false stdin=false` passes
- [ ] `exec tty=true stdin=true` passes
- [ ] `attach` passes
- [ ] `portforward` passes
- [ ] `portforward in host network` passes
- [ ] Full suite: 100 passed, 0 failed, 22 skipped
- [ ] `hack/cri-conformance-cluster.sh` produces updated
      `target/critest/junit_01.xml`
- [ ] Commit with a message summarising what changed and why

## Notes

- Building: `LIBCLANG_PATH` and `protoc` must be on PATH.
  `hack/build-and-critest-loop.sh` handles both.
- Reference implementations to study:
  - **cri-dockerd**: simplest, websocket-based streaming, Go; mirrors
    the kubelet's legacy SPDY server but has a simpler websocket path.
  - **frakti**: minimal CRI, Go; good for seeing the bare minimum.
  - **containerd**: most complex; skip unless needed.
  - **rust side**: `tokio-tungstenite` for the ws server; `hyper` 1.x
    for HTTP routing + upgrades.
- Wire format for `PortForward`: CRI streaming uses the
  "SPDY multiplex" style, with 8-byte headers
  `{channel|u8|streamid|u32|payloadlen|u32}`. Critest expects this on
  the websocket.
- Keep `ExecSync` (the one-shot variant) untouched — it remains the
  fallback for exec probes without streams. Do not break existing
  passing specs (95 of them).
- Streaming and the remaining mount-propagation fix (rshared bidirection)
  are independent — fix whichever is easier to verify first, but validate
  with `./hack/build-and-critest-loop.sh` at the end for the combined
  score.
