/* -------------------------------------------------------------------------- *\
 *                |   █████╗ ██╗   ██╗██████╗  █████╗ ███████╗ |              *
 *                |  ██╔══██╗██║   ██║██╔══██╗██╔══██╗██╔════╝ |              *
 *                |  ███████║██║   ██║██████╔╝███████║█████╗   |              *
 *                |  ██╔══██║██║   ██║██╔══██╗██╔══██║██╔══╝   |              *
 *                |  ██║  ██║╚██████╔╝██║  ██║██║  ██║███████╗ |              *
 *                |  ╚═╝  ╚═╝ ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝ |              *
 *                +--------------------------------------------+              *
 *                                                                            *
 *                         Distributed Systems Runtime                        *
 * -------------------------------------------------------------------------- *
 * Copyright 2022 - 2024, the aurae contributors                              *
 * SPDX-License-Identifier: Apache-2.0                                        *
\* -------------------------------------------------------------------------- */

//! CRI streaming server: the `Exec`, `Attach`, and `PortForward` RPCs return
//! an `http://<addr>/{exec,attach,portforward}/<token>` URL; the client
//! (kubelet / critest) opens that URL and upgrades the HTTP/1.1 connection to
//! SPDY/3.1 — the protocol the Kubernetes `remotecommand` and `portforward`
//! clients speak by default (`critest` only switches to WebSocket when the
//! `--use-websocket-for-*` flags are passed, which the conformance harness
//! does not).
//!
//! This module implements just enough of SPDY/3.1 to serve those three RPCs:
//! the framing, the zlib header (de)compression with the fixed SPDY dictionary
//! (via `flate2`'s `set_dictionary`), and the small `*.channel.k8s.io` /
//! `portforward.k8s.io` stream protocols layered on top. The streams are
//! always created by the client; the server replies (`SYN_REPLY`) and splices
//! bytes to/from the container.

use super::container;
use super::sandbox_cache::SandboxCache;
use flate2::{
    Compress, Compression, Decompress, FlushCompress, FlushDecompress,
};
use proto::cri::ContainerState;
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::{Mutex, mpsc};
use tracing::{debug, warn};
use uuid::Uuid;

/// The SPDY/3 header-compression dictionary. Both peers initialise their
/// zlib contexts with this dictionary; it is byte-for-byte the dictionary
/// used by `github.com/moby/spdystream`, which the Kubernetes apimachinery
/// SPDY client is built on, so the two interoperate.
static SPDY_DICTIONARY: &[u8] = &[
    0x00, 0x00, 0x00, 0x07, 0x6f, 0x70, 0x74, 0x69, 0x6f, 0x6e, 0x73, 0x00,
    0x00, 0x00, 0x04, 0x68, 0x65, 0x61, 0x64, 0x00, 0x00, 0x00, 0x04, 0x70,
    0x6f, 0x73, 0x74, 0x00, 0x00, 0x00, 0x03, 0x70, 0x75, 0x74, 0x00, 0x00,
    0x00, 0x06, 0x64, 0x65, 0x6c, 0x65, 0x74, 0x65, 0x00, 0x00, 0x00, 0x05,
    0x74, 0x72, 0x61, 0x63, 0x65, 0x00, 0x00, 0x00, 0x06, 0x61, 0x63, 0x63,
    0x65, 0x70, 0x74, 0x00, 0x00, 0x00, 0x0e, 0x61, 0x63, 0x63, 0x65, 0x70,
    0x74, 0x2d, 0x63, 0x68, 0x61, 0x72, 0x73, 0x65, 0x74, 0x00, 0x00, 0x00,
    0x0f, 0x61, 0x63, 0x63, 0x65, 0x70, 0x74, 0x2d, 0x65, 0x6e, 0x63, 0x6f,
    0x64, 0x69, 0x6e, 0x67, 0x00, 0x00, 0x00, 0x0f, 0x61, 0x63, 0x63, 0x65,
    0x70, 0x74, 0x2d, 0x6c, 0x61, 0x6e, 0x67, 0x75, 0x61, 0x67, 0x65, 0x00,
    0x00, 0x00, 0x0d, 0x61, 0x63, 0x63, 0x65, 0x70, 0x74, 0x2d, 0x72, 0x61,
    0x6e, 0x67, 0x65, 0x73, 0x00, 0x00, 0x00, 0x03, 0x61, 0x67, 0x65, 0x00,
    0x00, 0x00, 0x05, 0x61, 0x6c, 0x6c, 0x6f, 0x77, 0x00, 0x00, 0x00, 0x0d,
    0x61, 0x75, 0x74, 0x68, 0x6f, 0x72, 0x69, 0x7a, 0x61, 0x74, 0x69, 0x6f,
    0x6e, 0x00, 0x00, 0x00, 0x0d, 0x63, 0x61, 0x63, 0x68, 0x65, 0x2d, 0x63,
    0x6f, 0x6e, 0x74, 0x72, 0x6f, 0x6c, 0x00, 0x00, 0x00, 0x0a, 0x63, 0x6f,
    0x6e, 0x6e, 0x65, 0x63, 0x74, 0x69, 0x6f, 0x6e, 0x00, 0x00, 0x00, 0x0c,
    0x63, 0x6f, 0x6e, 0x74, 0x65, 0x6e, 0x74, 0x2d, 0x62, 0x61, 0x73, 0x65,
    0x00, 0x00, 0x00, 0x10, 0x63, 0x6f, 0x6e, 0x74, 0x65, 0x6e, 0x74, 0x2d,
    0x65, 0x6e, 0x63, 0x6f, 0x64, 0x69, 0x6e, 0x67, 0x00, 0x00, 0x00, 0x10,
    0x63, 0x6f, 0x6e, 0x74, 0x65, 0x6e, 0x74, 0x2d, 0x6c, 0x61, 0x6e, 0x67,
    0x75, 0x61, 0x67, 0x65, 0x00, 0x00, 0x00, 0x0e, 0x63, 0x6f, 0x6e, 0x74,
    0x65, 0x6e, 0x74, 0x2d, 0x6c, 0x65, 0x6e, 0x67, 0x74, 0x68, 0x00, 0x00,
    0x00, 0x10, 0x63, 0x6f, 0x6e, 0x74, 0x65, 0x6e, 0x74, 0x2d, 0x6c, 0x6f,
    0x63, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x00, 0x00, 0x00, 0x0b, 0x63, 0x6f,
    0x6e, 0x74, 0x65, 0x6e, 0x74, 0x2d, 0x6d, 0x64, 0x35, 0x00, 0x00, 0x00,
    0x0d, 0x63, 0x6f, 0x6e, 0x74, 0x65, 0x6e, 0x74, 0x2d, 0x72, 0x61, 0x6e,
    0x67, 0x65, 0x00, 0x00, 0x00, 0x0c, 0x63, 0x6f, 0x6e, 0x74, 0x65, 0x6e,
    0x74, 0x2d, 0x74, 0x79, 0x70, 0x65, 0x00, 0x00, 0x00, 0x04, 0x64, 0x61,
    0x74, 0x65, 0x00, 0x00, 0x00, 0x04, 0x65, 0x74, 0x61, 0x67, 0x00, 0x00,
    0x00, 0x06, 0x65, 0x78, 0x70, 0x65, 0x63, 0x74, 0x00, 0x00, 0x00, 0x07,
    0x65, 0x78, 0x70, 0x69, 0x72, 0x65, 0x73, 0x00, 0x00, 0x00, 0x04, 0x66,
    0x72, 0x6f, 0x6d, 0x00, 0x00, 0x00, 0x04, 0x68, 0x6f, 0x73, 0x74, 0x00,
    0x00, 0x00, 0x08, 0x69, 0x66, 0x2d, 0x6d, 0x61, 0x74, 0x63, 0x68, 0x00,
    0x00, 0x00, 0x11, 0x69, 0x66, 0x2d, 0x6d, 0x6f, 0x64, 0x69, 0x66, 0x69,
    0x65, 0x64, 0x2d, 0x73, 0x69, 0x6e, 0x63, 0x65, 0x00, 0x00, 0x00, 0x0d,
    0x69, 0x66, 0x2d, 0x6e, 0x6f, 0x6e, 0x65, 0x2d, 0x6d, 0x61, 0x74, 0x63,
    0x68, 0x00, 0x00, 0x00, 0x08, 0x69, 0x66, 0x2d, 0x72, 0x61, 0x6e, 0x67,
    0x65, 0x00, 0x00, 0x00, 0x13, 0x69, 0x66, 0x2d, 0x75, 0x6e, 0x6d, 0x6f,
    0x64, 0x69, 0x66, 0x69, 0x65, 0x64, 0x2d, 0x73, 0x69, 0x6e, 0x63, 0x65,
    0x00, 0x00, 0x00, 0x0d, 0x6c, 0x61, 0x73, 0x74, 0x2d, 0x6d, 0x6f, 0x64,
    0x69, 0x66, 0x69, 0x65, 0x64, 0x00, 0x00, 0x00, 0x08, 0x6c, 0x6f, 0x63,
    0x61, 0x74, 0x69, 0x6f, 0x6e, 0x00, 0x00, 0x00, 0x0c, 0x6d, 0x61, 0x78,
    0x2d, 0x66, 0x6f, 0x72, 0x77, 0x61, 0x72, 0x64, 0x73, 0x00, 0x00, 0x00,
    0x06, 0x70, 0x72, 0x61, 0x67, 0x6d, 0x61, 0x00, 0x00, 0x00, 0x12, 0x70,
    0x72, 0x6f, 0x78, 0x79, 0x2d, 0x61, 0x75, 0x74, 0x68, 0x65, 0x6e, 0x74,
    0x69, 0x63, 0x61, 0x74, 0x65, 0x00, 0x00, 0x00, 0x13, 0x70, 0x72, 0x6f,
    0x78, 0x79, 0x2d, 0x61, 0x75, 0x74, 0x68, 0x6f, 0x72, 0x69, 0x7a, 0x61,
    0x74, 0x69, 0x6f, 0x6e, 0x00, 0x00, 0x00, 0x05, 0x72, 0x61, 0x6e, 0x67,
    0x65, 0x00, 0x00, 0x00, 0x07, 0x72, 0x65, 0x66, 0x65, 0x72, 0x65, 0x72,
    0x00, 0x00, 0x00, 0x0b, 0x72, 0x65, 0x74, 0x72, 0x79, 0x2d, 0x61, 0x66,
    0x74, 0x65, 0x72, 0x00, 0x00, 0x00, 0x06, 0x73, 0x65, 0x72, 0x76, 0x65,
    0x72, 0x00, 0x00, 0x00, 0x02, 0x74, 0x65, 0x00, 0x00, 0x00, 0x07, 0x74,
    0x72, 0x61, 0x69, 0x6c, 0x65, 0x72, 0x00, 0x00, 0x00, 0x11, 0x74, 0x72,
    0x61, 0x6e, 0x73, 0x66, 0x65, 0x72, 0x2d, 0x65, 0x6e, 0x63, 0x6f, 0x64,
    0x69, 0x6e, 0x67, 0x00, 0x00, 0x00, 0x07, 0x75, 0x70, 0x67, 0x72, 0x61,
    0x64, 0x65, 0x00, 0x00, 0x00, 0x0a, 0x75, 0x73, 0x65, 0x72, 0x2d, 0x61,
    0x67, 0x65, 0x6e, 0x74, 0x00, 0x00, 0x00, 0x04, 0x76, 0x61, 0x72, 0x79,
    0x00, 0x00, 0x00, 0x03, 0x76, 0x69, 0x61, 0x00, 0x00, 0x00, 0x07, 0x77,
    0x61, 0x72, 0x6e, 0x69, 0x6e, 0x67, 0x00, 0x00, 0x00, 0x10, 0x77, 0x77,
    0x77, 0x2d, 0x61, 0x75, 0x74, 0x68, 0x65, 0x6e, 0x74, 0x69, 0x63, 0x61,
    0x74, 0x65, 0x00, 0x00, 0x00, 0x06, 0x6d, 0x65, 0x74, 0x68, 0x6f, 0x64,
    0x00, 0x00, 0x00, 0x03, 0x67, 0x65, 0x74, 0x00, 0x00, 0x00, 0x06, 0x73,
    0x74, 0x61, 0x74, 0x75, 0x73, 0x00, 0x00, 0x00, 0x06, 0x32, 0x30, 0x30,
    0x20, 0x4f, 0x4b, 0x00, 0x00, 0x00, 0x07, 0x76, 0x65, 0x72, 0x73, 0x69,
    0x6f, 0x6e, 0x00, 0x00, 0x00, 0x08, 0x48, 0x54, 0x54, 0x50, 0x2f, 0x31,
    0x2e, 0x31, 0x00, 0x00, 0x00, 0x03, 0x75, 0x72, 0x6c, 0x00, 0x00, 0x00,
    0x06, 0x70, 0x75, 0x62, 0x6c, 0x69, 0x63, 0x00, 0x00, 0x00, 0x0a, 0x73,
    0x65, 0x74, 0x2d, 0x63, 0x6f, 0x6f, 0x6b, 0x69, 0x65, 0x00, 0x00, 0x00,
    0x0a, 0x6b, 0x65, 0x65, 0x70, 0x2d, 0x61, 0x6c, 0x69, 0x76, 0x65, 0x00,
    0x00, 0x00, 0x06, 0x6f, 0x72, 0x69, 0x67, 0x69, 0x6e, 0x31, 0x30, 0x30,
    0x31, 0x30, 0x31, 0x32, 0x30, 0x31, 0x32, 0x30, 0x32, 0x32, 0x30, 0x35,
    0x32, 0x30, 0x36, 0x33, 0x30, 0x30, 0x33, 0x30, 0x32, 0x33, 0x30, 0x33,
    0x33, 0x30, 0x34, 0x33, 0x30, 0x35, 0x33, 0x30, 0x36, 0x33, 0x30, 0x37,
    0x34, 0x30, 0x32, 0x34, 0x30, 0x35, 0x34, 0x30, 0x36, 0x34, 0x30, 0x37,
    0x34, 0x30, 0x38, 0x34, 0x30, 0x39, 0x34, 0x31, 0x30, 0x34, 0x31, 0x31,
    0x34, 0x31, 0x32, 0x34, 0x31, 0x33, 0x34, 0x31, 0x34, 0x34, 0x31, 0x35,
    0x34, 0x31, 0x36, 0x34, 0x31, 0x37, 0x35, 0x30, 0x32, 0x35, 0x30, 0x34,
    0x35, 0x30, 0x35, 0x32, 0x30, 0x33, 0x20, 0x4e, 0x6f, 0x6e, 0x2d, 0x41,
    0x75, 0x74, 0x68, 0x6f, 0x72, 0x69, 0x74, 0x61, 0x74, 0x69, 0x76, 0x65,
    0x20, 0x49, 0x6e, 0x66, 0x6f, 0x72, 0x6d, 0x61, 0x74, 0x69, 0x6f, 0x6e,
    0x32, 0x30, 0x34, 0x20, 0x4e, 0x6f, 0x20, 0x43, 0x6f, 0x6e, 0x74, 0x65,
    0x6e, 0x74, 0x33, 0x30, 0x31, 0x20, 0x4d, 0x6f, 0x76, 0x65, 0x64, 0x20,
    0x50, 0x65, 0x72, 0x6d, 0x61, 0x6e, 0x65, 0x6e, 0x74, 0x6c, 0x79, 0x34,
    0x30, 0x30, 0x20, 0x42, 0x61, 0x64, 0x20, 0x52, 0x65, 0x71, 0x75, 0x65,
    0x73, 0x74, 0x34, 0x30, 0x31, 0x20, 0x55, 0x6e, 0x61, 0x75, 0x74, 0x68,
    0x6f, 0x72, 0x69, 0x7a, 0x65, 0x64, 0x34, 0x30, 0x33, 0x20, 0x46, 0x6f,
    0x72, 0x62, 0x69, 0x64, 0x64, 0x65, 0x6e, 0x34, 0x30, 0x34, 0x20, 0x4e,
    0x6f, 0x74, 0x20, 0x46, 0x6f, 0x75, 0x6e, 0x64, 0x35, 0x30, 0x30, 0x20,
    0x49, 0x6e, 0x74, 0x65, 0x72, 0x6e, 0x61, 0x6c, 0x20, 0x53, 0x65, 0x72,
    0x76, 0x65, 0x72, 0x20, 0x45, 0x72, 0x72, 0x6f, 0x72, 0x35, 0x30, 0x31,
    0x20, 0x4e, 0x6f, 0x74, 0x20, 0x49, 0x6d, 0x70, 0x6c, 0x65, 0x6d, 0x65,
    0x6e, 0x74, 0x65, 0x64, 0x35, 0x30, 0x33, 0x20, 0x53, 0x65, 0x72, 0x76,
    0x69, 0x63, 0x65, 0x20, 0x55, 0x6e, 0x61, 0x76, 0x61, 0x69, 0x6c, 0x61,
    0x62, 0x6c, 0x65, 0x4a, 0x61, 0x6e, 0x20, 0x46, 0x65, 0x62, 0x20, 0x4d,
    0x61, 0x72, 0x20, 0x41, 0x70, 0x72, 0x20, 0x4d, 0x61, 0x79, 0x20, 0x4a,
    0x75, 0x6e, 0x20, 0x4a, 0x75, 0x6c, 0x20, 0x41, 0x75, 0x67, 0x20, 0x53,
    0x65, 0x70, 0x74, 0x20, 0x4f, 0x63, 0x74, 0x20, 0x4e, 0x6f, 0x76, 0x20,
    0x44, 0x65, 0x63, 0x20, 0x30, 0x30, 0x3a, 0x30, 0x30, 0x3a, 0x30, 0x30,
    0x20, 0x4d, 0x6f, 0x6e, 0x2c, 0x20, 0x54, 0x75, 0x65, 0x2c, 0x20, 0x57,
    0x65, 0x64, 0x2c, 0x20, 0x54, 0x68, 0x75, 0x2c, 0x20, 0x46, 0x72, 0x69,
    0x2c, 0x20, 0x53, 0x61, 0x74, 0x2c, 0x20, 0x53, 0x75, 0x6e, 0x2c, 0x20,
    0x47, 0x4d, 0x54, 0x63, 0x68, 0x75, 0x6e, 0x6b, 0x65, 0x64, 0x2c, 0x74,
    0x65, 0x78, 0x74, 0x2f, 0x68, 0x74, 0x6d, 0x6c, 0x2c, 0x69, 0x6d, 0x61,
    0x67, 0x65, 0x2f, 0x70, 0x6e, 0x67, 0x2c, 0x69, 0x6d, 0x61, 0x67, 0x65,
    0x2f, 0x6a, 0x70, 0x67, 0x2c, 0x69, 0x6d, 0x61, 0x67, 0x65, 0x2f, 0x67,
    0x69, 0x66, 0x2c, 0x61, 0x70, 0x70, 0x6c, 0x69, 0x63, 0x61, 0x74, 0x69,
    0x6f, 0x6e, 0x2f, 0x78, 0x6d, 0x6c, 0x2c, 0x61, 0x70, 0x70, 0x6c, 0x69,
    0x63, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x2f, 0x78, 0x68, 0x74, 0x6d, 0x6c,
    0x2b, 0x78, 0x6d, 0x6c, 0x2c, 0x74, 0x65, 0x78, 0x74, 0x2f, 0x70, 0x6c,
    0x61, 0x69, 0x6e, 0x2c, 0x74, 0x65, 0x78, 0x74, 0x2f, 0x6a, 0x61, 0x76,
    0x61, 0x73, 0x63, 0x72, 0x69, 0x70, 0x74, 0x2c, 0x70, 0x75, 0x62, 0x6c,
    0x69, 0x63, 0x70, 0x72, 0x69, 0x76, 0x61, 0x74, 0x65, 0x6d, 0x61, 0x78,
    0x2d, 0x61, 0x67, 0x65, 0x3d, 0x67, 0x7a, 0x69, 0x70, 0x2c, 0x64, 0x65,
    0x66, 0x6c, 0x61, 0x74, 0x65, 0x2c, 0x73, 0x64, 0x63, 0x68, 0x63, 0x68,
    0x61, 0x72, 0x73, 0x65, 0x74, 0x3d, 0x75, 0x74, 0x66, 0x2d, 0x38, 0x63,
    0x68, 0x61, 0x72, 0x73, 0x65, 0x74, 0x3d, 0x69, 0x73, 0x6f, 0x2d, 0x38,
    0x38, 0x35, 0x39, 0x2d, 0x31, 0x2c, 0x75, 0x74, 0x66, 0x2d, 0x2c, 0x2a,
    0x2c, 0x65, 0x6e, 0x71, 0x3d, 0x30, 0x2e,
];

// SPDY/3 frame constants.
const SPDY_CONTROL_BIT: u8 = 0x80;
const SPDY_FLAG_FIN: u8 = 0x01;
const TYPE_SYN_STREAM: u16 = 1;
const TYPE_SYN_REPLY: u16 = 2;
const TYPE_RST_STREAM: u16 = 3;
const TYPE_PING: u16 = 6;
const TYPE_GOAWAY: u16 = 7;

/// The largest chunk of container output written in a single SPDY data
/// frame. Comfortably below the default 64 KiB flow-control window, so the
/// tiny payloads the conformance suite moves never need a `WINDOW_UPDATE`.
const MAX_DATA_CHUNK: usize = 16 * 1024;

/// How long the server waits for the client to create every stream a given
/// exec/attach request needs before giving up.
const STREAM_SETUP_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(30);

/// A pending streaming request, stored by token when the corresponding CRI
/// RPC returns a URL and consumed when the client connects to that URL.
#[derive(Debug, Clone)]
pub(crate) enum StreamSpec {
    Exec {
        container_id: String,
        cmd: Vec<String>,
        tty: bool,
        stdin: bool,
        stdout: bool,
        stderr: bool,
    },
    Attach {
        container_id: String,
        tty: bool,
        stdin: bool,
        stdout: bool,
        stderr: bool,
    },
    PortForward {
        pod_sandbox_id: String,
    },
}

/// The token registry backing the streaming URLs plus the base URL the CRI
/// RPCs advertise. Shared (`Arc`) between the [`RuntimeService`] (which
/// registers tokens) and the streaming server (which consumes them).
///
/// [`RuntimeService`]: super::runtime_service::RuntimeService
#[derive(Debug, Default)]
pub(crate) struct Streaming {
    tokens: StdMutex<HashMap<String, StreamSpec>>,
    base_url: OnceLock<String>,
}

impl Streaming {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Streaming::default())
    }

    /// Record the address the streaming server bound to, so URLs can be
    /// handed out. Called once, before any RPC is served.
    pub(crate) fn set_base_url(&self, base_url: String) {
        let _ = self.base_url.set(base_url);
    }

    /// Register a request and return the URL the client should connect to,
    /// or `None` if the streaming server never started (no base URL).
    pub(crate) fn register(
        &self,
        route: &str,
        spec: StreamSpec,
    ) -> Option<String> {
        let base = self.base_url.get()?;
        let token = Uuid::new_v4().simple().to_string();
        let _ = self
            .tokens
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(token.clone(), spec);
        Some(format!("{base}/{route}/{token}"))
    }

    fn take(&self, token: &str) -> Option<StreamSpec> {
        self.tokens.lock().unwrap_or_else(|e| e.into_inner()).remove(token)
    }
}

/// Accept SPDY streaming connections until the listener is dropped. Each
/// connection is handled on its own task; a failure never takes the loop
/// down.
pub(crate) async fn serve(
    listener: TcpListener,
    streaming: Arc<Streaming>,
    sandboxes: Arc<Mutex<SandboxCache>>,
) {
    loop {
        let (stream, _peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                warn!("CRI streaming accept failed: {e}");
                continue;
            }
        };
        let streaming = streaming.clone();
        let sandboxes = sandboxes.clone();
        let _task = tokio::spawn(async move {
            if let Err(e) =
                handle_connection(stream, streaming, sandboxes).await
            {
                debug!("CRI streaming connection ended: {e}");
            }
        });
    }
}

/// Parsed first line + headers of the client's HTTP/1.1 upgrade request.
struct UpgradeRequest {
    route: String,
    token: String,
    /// The `X-Stream-Protocol-Version` values the client offered.
    protocols: Vec<String>,
}

async fn handle_connection(
    mut stream: tokio::net::TcpStream,
    streaming: Arc<Streaming>,
    sandboxes: Arc<Mutex<SandboxCache>>,
) -> Result<(), String> {
    let request = read_upgrade_request(&mut stream).await?;
    let Some(spec) = streaming.take(&request.token) else {
        let _ = write_http_error(&mut stream, "404 Not Found").await;
        return Err(format!("unknown streaming token '{}'", request.token));
    };

    // The upgrade protocol depends on the route: exec/attach negotiate one of
    // the remotecommand channel versions; portforward has its own.
    let negotiated = negotiate_protocol(&request);
    write_upgrade_response(&mut stream, &negotiated).await?;

    let (read_half, write_half) = stream.into_split();
    let writer = Arc::new(Mutex::new(SpdyWriter::new(write_half)));

    match (request.route.as_str(), spec) {
        ("exec", spec @ StreamSpec::Exec { .. })
        | ("attach", spec @ StreamSpec::Attach { .. }) => {
            run_stream_session(read_half, writer, spec, sandboxes).await
        }
        ("portforward", StreamSpec::PortForward { pod_sandbox_id }) => {
            run_portforward_session(
                read_half,
                writer,
                pod_sandbox_id,
                sandboxes,
            )
            .await
        }
        (route, _) => Err(format!("route '{route}' does not match token spec")),
    }
}

/// Read (byte at a time, so the SPDY frames that follow the blank line stay
/// unconsumed in the socket) and parse the HTTP/1.1 request head.
async fn read_upgrade_request(
    stream: &mut tokio::net::TcpStream,
) -> Result<UpgradeRequest, String> {
    let mut head = Vec::with_capacity(512);
    let mut byte = [0u8; 1];
    loop {
        let n = stream
            .read(&mut byte)
            .await
            .map_err(|e| format!("reading request: {e}"))?;
        if n == 0 {
            return Err("client closed before sending request".to_string());
        }
        head.push(byte[0]);
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
        if head.len() > 16 * 1024 {
            return Err("request head too large".to_string());
        }
    }

    let text = String::from_utf8_lossy(&head);
    let mut lines = text.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let target = request_line.split(' ').nth(1).ok_or_else(|| {
        format!("malformed request line: {request_line:?}")
    })?;
    // /exec/<token>[/][?query]
    let path = target.split('?').next().unwrap_or(target);
    let mut segments = path.trim_matches('/').split('/');
    let route = segments.next().unwrap_or_default().to_string();
    let token = segments.next().unwrap_or_default().to_string();

    let mut protocols = Vec::new();
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.trim().eq_ignore_ascii_case("x-stream-protocol-version") {
            for part in value.split(',') {
                let part = part.trim();
                if !part.is_empty() {
                    protocols.push(part.to_string());
                }
            }
        }
    }

    if route.is_empty() || token.is_empty() {
        return Err(format!("unroutable request target: {target:?}"));
    }
    Ok(UpgradeRequest { route, token, protocols })
}

/// Pick the stream protocol version to echo in the `101` response. For
/// exec/attach prefer `v4.channel.k8s.io` (the first version to carry the
/// exit status on the error stream); otherwise echo the client's first
/// offer.
fn negotiate_protocol(request: &UpgradeRequest) -> String {
    const V4: &str = "v4.channel.k8s.io";
    if request.protocols.iter().any(|p| p == V4) {
        return V4.to_string();
    }
    request
        .protocols
        .first()
        .cloned()
        .unwrap_or_else(|| V4.to_string())
}

async fn write_upgrade_response(
    stream: &mut tokio::net::TcpStream,
    protocol: &str,
) -> Result<(), String> {
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Connection: Upgrade\r\n\
         Upgrade: SPDY/3.1\r\n\
         X-Stream-Protocol-Version: {protocol}\r\n\
         \r\n"
    );
    stream
        .write_all(response.as_bytes())
        .await
        .map_err(|e| format!("writing upgrade response: {e}"))?;
    stream.flush().await.map_err(|e| format!("flushing upgrade: {e}"))
}

async fn write_http_error(
    stream: &mut tokio::net::TcpStream,
    status: &str,
) -> std::io::Result<()> {
    let response =
        format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
    stream.write_all(response.as_bytes()).await
}

// --------------------------------------------------------------------------
// SPDY/3 framing
// --------------------------------------------------------------------------

/// The frames this server reacts to; everything else is consumed and
/// ignored.
enum Frame {
    SynStream { stream_id: u32, headers: Vec<u8> },
    Data { stream_id: u32, fin: bool, payload: Vec<u8> },
    RstStream { stream_id: u32 },
    Ping { id: u32 },
    GoAway,
    Other,
}

fn u24(bytes: &[u8]) -> usize {
    ((bytes[0] as usize) << 16) | ((bytes[1] as usize) << 8) | bytes[2] as usize
}

async fn read_frame(
    read: &mut OwnedReadHalf,
) -> std::io::Result<Option<Frame>> {
    let mut head = [0u8; 8];
    match read.read_exact(&mut head).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
            return Ok(None);
        }
        Err(e) => return Err(e),
    }

    if head[0] & SPDY_CONTROL_BIT != 0 {
        let frame_type = u16::from_be_bytes([head[2], head[3]]);
        let len = u24(&head[5..8]);
        let mut payload = vec![0u8; len];
        let _ = read.read_exact(&mut payload).await?;
        let frame = match frame_type {
            TYPE_SYN_STREAM if payload.len() >= 10 => {
                let stream_id = u32::from_be_bytes([
                    payload[0], payload[1], payload[2], payload[3],
                ]) & 0x7fff_ffff;
                Frame::SynStream { stream_id, headers: payload[10..].to_vec() }
            }
            TYPE_RST_STREAM if payload.len() >= 4 => {
                let stream_id = u32::from_be_bytes([
                    payload[0], payload[1], payload[2], payload[3],
                ]) & 0x7fff_ffff;
                Frame::RstStream { stream_id }
            }
            TYPE_PING if payload.len() >= 4 => {
                let id = u32::from_be_bytes([
                    payload[0], payload[1], payload[2], payload[3],
                ]);
                Frame::Ping { id }
            }
            TYPE_GOAWAY => Frame::GoAway,
            _ => Frame::Other,
        };
        Ok(Some(frame))
    } else {
        let stream_id = u32::from_be_bytes([
            head[0] & 0x7f,
            head[1],
            head[2],
            head[3],
        ]);
        let fin = head[4] & SPDY_FLAG_FIN != 0;
        let len = u24(&head[5..8]);
        let mut payload = vec![0u8; len];
        let _ = read.read_exact(&mut payload).await?;
        Ok(Some(Frame::Data { stream_id, fin, payload }))
    }
}

/// The write side of a SPDY connection: owns the socket and the single
/// zlib deflate context shared by every outgoing header block. Wrapped in a
/// mutex so the concurrent output pumps serialise their frames.
struct SpdyWriter {
    write: OwnedWriteHalf,
    compress: Compress,
}

impl SpdyWriter {
    fn new(write: OwnedWriteHalf) -> Self {
        let mut compress = Compress::new(Compression::default(), true);
        // The dictionary must be installed before the first byte is produced.
        let _ = compress.set_dictionary(SPDY_DICTIONARY);
        SpdyWriter { write, compress }
    }

    /// Compress a name/value header block, continuing the connection's shared
    /// deflate stream (flushed per block so the peer can inflate it alone).
    fn compress_headers(&mut self, pairs: &[(&str, &str)]) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend_from_slice(&(pairs.len() as u32).to_be_bytes());
        for (name, value) in pairs {
            raw.extend_from_slice(&(name.len() as u32).to_be_bytes());
            raw.extend_from_slice(name.as_bytes());
            raw.extend_from_slice(&(value.len() as u32).to_be_bytes());
            raw.extend_from_slice(value.as_bytes());
        }

        let mut out = Vec::with_capacity(raw.len() + 128);
        let mut input: &[u8] = &raw;
        loop {
            out.reserve(128);
            let before_in = self.compress.total_in();
            let before_out = self.compress.total_out();
            let _ = self.compress.compress_vec(
                input,
                &mut out,
                FlushCompress::Sync,
            );
            let consumed = (self.compress.total_in() - before_in) as usize;
            input = &input[consumed..];
            if input.is_empty() && self.compress.total_out() == before_out {
                break;
            }
        }
        out
    }

    async fn write_control(
        &mut self,
        frame_type: u16,
        flags: u8,
        payload: &[u8],
    ) -> std::io::Result<()> {
        let len = payload.len();
        let mut head = [0u8; 8];
        head[0] = SPDY_CONTROL_BIT | 0x00; // version high byte (3 -> 0x00,0x03)
        head[1] = 0x03;
        head[2..4].copy_from_slice(&frame_type.to_be_bytes());
        head[4] = flags;
        head[5] = (len >> 16) as u8;
        head[6] = (len >> 8) as u8;
        head[7] = len as u8;
        self.write.write_all(&head).await?;
        self.write.write_all(payload).await?;
        self.write.flush().await
    }

    async fn syn_reply(&mut self, stream_id: u32) -> std::io::Result<()> {
        let headers = self.compress_headers(&[]);
        let mut payload = Vec::with_capacity(4 + headers.len());
        payload.extend_from_slice(&(stream_id & 0x7fff_ffff).to_be_bytes());
        payload.extend_from_slice(&headers);
        self.write_control(TYPE_SYN_REPLY, 0, &payload).await
    }

    async fn data(
        &mut self,
        stream_id: u32,
        fin: bool,
        payload: &[u8],
    ) -> std::io::Result<()> {
        let len = payload.len();
        let mut head = [0u8; 8];
        head[0..4].copy_from_slice(&(stream_id & 0x7fff_ffff).to_be_bytes());
        head[4] = if fin { SPDY_FLAG_FIN } else { 0 };
        head[5] = (len >> 16) as u8;
        head[6] = (len >> 8) as u8;
        head[7] = len as u8;
        self.write.write_all(&head).await?;
        if !payload.is_empty() {
            self.write.write_all(payload).await?;
        }
        self.write.flush().await
    }

    async fn rst_stream(
        &mut self,
        stream_id: u32,
        status: u32,
    ) -> std::io::Result<()> {
        let mut payload = [0u8; 8];
        payload[0..4].copy_from_slice(&(stream_id & 0x7fff_ffff).to_be_bytes());
        payload[4..8].copy_from_slice(&status.to_be_bytes());
        self.write_control(TYPE_RST_STREAM, 0, &payload).await
    }

    async fn ping(&mut self, id: u32) -> std::io::Result<()> {
        self.write_control(TYPE_PING, 0, &id.to_be_bytes()).await
    }

    async fn goaway(&mut self) -> std::io::Result<()> {
        self.write_control(TYPE_GOAWAY, 0, &[0u8; 8]).await
    }
}

/// The connection's inflate context (also shared across every incoming
/// header block).
struct HeaderInflater {
    decompress: Decompress,
}

impl HeaderInflater {
    fn new() -> Self {
        HeaderInflater { decompress: Decompress::new(true) }
    }

    fn inflate(&mut self, input: &[u8]) -> Result<Vec<(String, String)>, String> {
        let raw = self.inflate_raw(input)?;
        parse_name_value(&raw)
    }

    fn inflate_raw(&mut self, mut input: &[u8]) -> Result<Vec<u8>, String> {
        let mut out = Vec::with_capacity(input.len() * 6 + 128);
        while !input.is_empty() {
            out.reserve(1024);
            let before_in = self.decompress.total_in();
            match self.decompress.decompress_vec(
                input,
                &mut out,
                FlushDecompress::Sync,
            ) {
                Ok(_) => {
                    let consumed =
                        (self.decompress.total_in() - before_in) as usize;
                    input = &input[consumed..];
                    if consumed == 0 {
                        break;
                    }
                }
                Err(e) => {
                    if e.needs_dictionary().is_some() {
                        let _ = self
                            .decompress
                            .set_dictionary(SPDY_DICTIONARY)
                            .map_err(|e| format!("set dictionary: {e}"))?;
                        let consumed =
                            (self.decompress.total_in() - before_in) as usize;
                        input = &input[consumed..];
                        continue;
                    }
                    return Err(format!("inflate: {e}"));
                }
            }
        }
        Ok(out)
    }
}

/// Parse a SPDY/3 name/value header block: a 4-byte count followed by that
/// many `(len, name, len, value)` records. Names are lowercased for
/// case-insensitive lookup.
fn parse_name_value(raw: &[u8]) -> Result<Vec<(String, String)>, String> {
    if raw.len() < 4 {
        return Ok(Vec::new());
    }
    let count = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) as usize;
    let mut cursor = 4;
    let mut pairs = Vec::with_capacity(count);
    let read_field = |raw: &[u8], cursor: &mut usize| -> Option<Vec<u8>> {
        if *cursor + 4 > raw.len() {
            return None;
        }
        let len = u32::from_be_bytes([
            raw[*cursor],
            raw[*cursor + 1],
            raw[*cursor + 2],
            raw[*cursor + 3],
        ]) as usize;
        *cursor += 4;
        if *cursor + len > raw.len() {
            return None;
        }
        let field = raw[*cursor..*cursor + len].to_vec();
        *cursor += len;
        Some(field)
    };
    for _ in 0..count {
        let Some(name) = read_field(raw, &mut cursor) else { break };
        let Some(value) = read_field(raw, &mut cursor) else { break };
        pairs.push((
            String::from_utf8_lossy(&name).to_ascii_lowercase(),
            String::from_utf8_lossy(&value).into_owned(),
        ));
    }
    Ok(pairs)
}

fn header<'a>(
    pairs: &'a [(String, String)],
    name: &str,
) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

// --------------------------------------------------------------------------
// exec / attach session
// --------------------------------------------------------------------------

/// One message routed from the reader loop to a stream's consumer.
enum StreamMsg {
    Data(Vec<u8>),
    Eof,
}

/// A stream the client created: its id, and the receiver of its inbound
/// data (empty for the streams the server only writes to).
struct IncomingStream {
    stream_type: String,
    stream_id: u32,
    data: mpsc::UnboundedReceiver<StreamMsg>,
}

/// Run the reader loop on its own task: reply to every `SYN_STREAM`, route
/// `DATA` frames to the matching stream, answer pings, and forward each new
/// stream to the controller.
fn spawn_reader(
    mut read: OwnedReadHalf,
    writer: Arc<Mutex<SpdyWriter>>,
    events: mpsc::UnboundedSender<IncomingStream>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut inflater = HeaderInflater::new();
        let mut streams: HashMap<u32, mpsc::UnboundedSender<StreamMsg>> =
            HashMap::new();
        loop {
            match read_frame(&mut read).await {
                Ok(Some(Frame::SynStream { stream_id, headers })) => {
                    let pairs = match inflater.inflate(&headers) {
                        Ok(pairs) => pairs,
                        Err(e) => {
                            warn!("SPDY header inflate failed: {e}");
                            break;
                        }
                    };
                    let stream_type = header(&pairs, "streamtype")
                        .or_else(|| header(&pairs, "streamType"))
                        .unwrap_or_default()
                        .to_string();
                    let port = header(&pairs, "port").map(str::to_string);
                    {
                        let mut w = writer.lock().await;
                        if let Err(e) = w.syn_reply(stream_id).await {
                            warn!("SPDY syn_reply failed: {e}");
                            break;
                        }
                    }
                    let (tx, rx) = mpsc::unbounded_channel();
                    let _ = streams.insert(stream_id, tx);
                    // Port-forward carries the port in a header; smuggle it into
                    // the stream_type suffix so the controller can read it
                    // without another channel.
                    let stream_type = match port {
                        Some(port) => format!("{stream_type}:{port}"),
                        None => stream_type,
                    };
                    if events
                        .send(IncomingStream { stream_type, stream_id, data: rx })
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(Some(Frame::Data { stream_id, fin, payload })) => {
                    if let Some(tx) = streams.get(&stream_id) {
                        if !payload.is_empty() {
                            let _ = tx.send(StreamMsg::Data(payload));
                        }
                        if fin {
                            let _ = tx.send(StreamMsg::Eof);
                        }
                    }
                }
                Ok(Some(Frame::RstStream { stream_id })) => {
                    let _ = streams.remove(&stream_id);
                }
                Ok(Some(Frame::Ping { id })) => {
                    let mut w = writer.lock().await;
                    let _ = w.ping(id).await;
                }
                Ok(Some(Frame::Other)) => {}
                Ok(Some(Frame::GoAway)) | Ok(None) => break,
                Err(e) => {
                    debug!("SPDY read ended: {e}");
                    break;
                }
            }
        }
    })
}

async fn run_stream_session(
    read: OwnedReadHalf,
    writer: Arc<Mutex<SpdyWriter>>,
    spec: StreamSpec,
    sandboxes: Arc<Mutex<SandboxCache>>,
) -> Result<(), String> {
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let reader = spawn_reader(read, writer.clone(), ev_tx);

    let expected = expected_streams(&spec);
    let mut collected: HashMap<String, IncomingStream> = HashMap::new();
    while !expected.iter().all(|name| collected.contains_key(*name)) {
        match tokio::time::timeout(STREAM_SETUP_TIMEOUT, ev_rx.recv()).await {
            Ok(Some(stream)) => {
                let key = base_type(&stream.stream_type);
                let _ = collected.insert(key, stream);
            }
            Ok(None) => {
                reader.abort();
                return Err("client closed before creating streams".to_string());
            }
            Err(_) => {
                reader.abort();
                return Err("timed out waiting for client streams".to_string());
            }
        }
    }

    let result = match spec {
        StreamSpec::Exec { container_id, cmd, tty, stdin, stdout, stderr } => {
            drive_exec(
                &writer,
                collected,
                &sandboxes,
                container_id,
                cmd,
                tty,
                stdin,
                stdout,
                stderr,
            )
            .await
        }
        StreamSpec::Attach { container_id, tty, stdin, stdout, stderr } => {
            drive_attach(
                &writer,
                collected,
                &sandboxes,
                container_id,
                tty,
                stdin,
                stdout,
                stderr,
            )
            .await
        }
        StreamSpec::PortForward { .. } => unreachable!("routed elsewhere"),
    };

    {
        let mut w = writer.lock().await;
        let _ = w.goaway().await;
    }
    reader.abort();
    result
}

/// The header block's stream type without the `:port` smuggled suffix.
fn base_type(stream_type: &str) -> String {
    stream_type.split(':').next().unwrap_or_default().to_string()
}

/// The set of stream types a given exec/attach request needs the client to
/// create before the command can be driven.
fn expected_streams(spec: &StreamSpec) -> Vec<&'static str> {
    let (tty, stdin, stdout, stderr) = match spec {
        StreamSpec::Exec { tty, stdin, stdout, stderr, .. } => {
            (*tty, *stdin, *stdout, *stderr)
        }
        StreamSpec::Attach { tty, stdin, stdout, stderr, .. } => {
            (*tty, *stdin, *stdout, *stderr)
        }
        StreamSpec::PortForward { .. } => return Vec::new(),
    };
    let mut expected = vec!["error"];
    if stdin {
        expected.push("stdin");
    }
    if stdout {
        expected.push("stdout");
    }
    // With a TTY there is no demultiplexed stderr; the client sends a resize
    // stream instead.
    if stderr && !tty {
        expected.push("stderr");
    }
    if tty {
        expected.push("resize");
    }
    expected
}

/// A metav1.Status marking a non-zero exec exit, written to the error
/// stream. This is the shape the remotecommand v4 client parses to recover
/// the exit code.
fn exit_status_json(exit_code: i32) -> String {
    format!(
        "{{\"metadata\":{{}},\"status\":\"Failure\",\
         \"reason\":\"NonZeroExitCode\",\
         \"details\":{{\"causes\":[{{\"reason\":\"ExitCode\",\
         \"message\":\"{exit_code}\"}}]}},\
         \"message\":\"command terminated with exit code {exit_code}\"}}"
    )
}

#[allow(clippy::too_many_arguments)]
async fn drive_exec(
    writer: &Arc<Mutex<SpdyWriter>>,
    mut streams: HashMap<String, IncomingStream>,
    sandboxes: &Arc<Mutex<SandboxCache>>,
    container_id: String,
    cmd: Vec<String>,
    tty: bool,
    stdin: bool,
    _stdout: bool,
    _stderr: bool,
) -> Result<(), String> {
    let error_id = streams.get("error").map(|s| s.stream_id);

    // Resolve the container's bundle under the lock, then run the exec
    // without it — an exec streams for as long as the client stays connected.
    let paths = {
        let mut cache = sandboxes.lock().await;
        match cache.get_tenant_mut(&container_id) {
            Ok(tenant) => {
                tenant.refresh();
                if tenant.cri_state() != ContainerState::ContainerRunning {
                    Err(format!("container '{container_id}' is not running"))
                } else {
                    let runtime = crate::AURAED_RUNTIME.get();
                    match (runtime, tenant.bundle_dir()) {
                        (Some(runtime), Some(bundle_dir)) => Ok((
                            runtime.pods_dir().join(&tenant.spec.sandbox_id),
                            bundle_dir,
                        )),
                        _ => Err("auraed runtime not initialized".to_string()),
                    }
                }
            }
            Err(e) => Err(e.to_string()),
        }
    };
    let (pod_dir, bundle_dir) = match paths {
        Ok(paths) => paths,
        Err(e) => return fail_error_stream(writer, error_id, &e).await,
    };

    let session = match container::tenant_exec_stream(
        container_id,
        pod_dir,
        bundle_dir,
        cmd,
        stdin,
        tty,
    )
    .await
    {
        Ok(session) => session,
        Err(e) => return fail_error_stream(writer, error_id, &e).await,
    };

    let container::ExecStreams { stdin: proc_stdin, stdout, stderr, wait } =
        session;

    // stdin: copy client stdin data into the process, closing its stdin on
    // EOF (drop of the sender).
    if stdin
        && let (Some(mut proc_stdin), Some(stream)) =
            (proc_stdin, streams.remove("stdin"))
    {
        let mut rx = stream.data;
        let _ = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                match msg {
                    StreamMsg::Data(bytes) => {
                        if proc_stdin.write_all(&bytes).await.is_err() {
                            break;
                        }
                    }
                    StreamMsg::Eof => break,
                }
            }
            // Dropping proc_stdin closes the process's stdin.
        });
    }

    // resize: the process has no PTY, so drain the events.
    if let Some(stream) = streams.remove("resize") {
        drain_stream(stream.data);
    }

    // stdout / stderr: pump the process output to the client's streams.
    let stdout_task = streams.remove("stdout").map(|stream| {
        pump_output(writer.clone(), stream.stream_id, stdout)
    });
    let stderr_task = match (stderr, streams.remove("stderr")) {
        (Some(stderr), Some(stream)) => {
            Some(pump_output(writer.clone(), stream.stream_id, stderr))
        }
        _ => None,
    };

    if let Some(task) = stdout_task {
        let _ = task.await;
    }
    if let Some(task) = stderr_task {
        let _ = task.await;
    }

    let exit_code = wait.await.unwrap_or(255);
    close_error_stream(writer, error_id, exit_code).await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn drive_attach(
    writer: &Arc<Mutex<SpdyWriter>>,
    mut streams: HashMap<String, IncomingStream>,
    sandboxes: &Arc<Mutex<SandboxCache>>,
    container_id: String,
    _tty: bool,
    stdin: bool,
    _stdout: bool,
    _stderr: bool,
) -> Result<(), String> {
    let error_id = streams.get("error").map(|s| s.stream_id);

    // Grab clonable handles to the already-running container's stdio.
    let handles = {
        let mut cache = sandboxes.lock().await;
        match cache.get_tenant_mut(&container_id) {
            Ok(tenant) => tenant.attach_handles(),
            Err(e) => {
                return fail_error_stream(writer, error_id, &e.to_string())
                    .await;
            }
        }
    };
    let container::AttachHandles { stdin: cont_stdin, stdout, stderr, closed } =
        handles;

    // stdin: forward client stdin to the container, closing it on EOF.
    if stdin
        && let (Some(cont_stdin), Some(stream)) =
            (cont_stdin, streams.remove("stdin"))
    {
        let mut rx = stream.data;
        let _ = tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                match msg {
                    StreamMsg::Data(bytes) => {
                        let mut guard = cont_stdin.lock().await;
                        let Some(sender) = guard.as_mut() else { break };
                        if sender.write_all(&bytes).await.is_err() {
                            break;
                        }
                    }
                    StreamMsg::Eof => {
                        // StdinOnce: dropping the sender closes the
                        // container's stdin, which lets a shell exit.
                        *cont_stdin.lock().await = None;
                        break;
                    }
                }
            }
        });
    }

    let stdout_task = streams.remove("stdout").map(|stream| {
        pump_broadcast(writer.clone(), stream.stream_id, stdout, closed.clone())
    });
    let stderr_task = streams.remove("stderr").map(|stream| {
        pump_broadcast(writer.clone(), stream.stream_id, stderr, closed.clone())
    });

    if let Some(task) = stdout_task {
        let _ = task.await;
    }
    if let Some(task) = stderr_task {
        let _ = task.await;
    }

    // Attach reports no exit code; close the error stream cleanly.
    close_error_stream(writer, error_id, 0).await;
    Ok(())
}

/// Copy a container output pipe into a SPDY stream, terminating it with a
/// FIN once the pipe hits EOF.
fn pump_output(
    writer: Arc<Mutex<SpdyWriter>>,
    stream_id: u32,
    mut reader: tokio::net::unix::pipe::Receiver,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut buffer = [0u8; MAX_DATA_CHUNK];
        loop {
            match reader.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => {
                    let mut w = writer.lock().await;
                    if w.data(stream_id, false, &buffer[..n]).await.is_err() {
                        return;
                    }
                }
                Err(_) => break,
            }
        }
        let mut w = writer.lock().await;
        let _ = w.data(stream_id, true, &[]).await;
    })
}

/// Copy a container's broadcast stdio into a SPDY stream until the container
/// signals its stdio is closed, then FIN.
fn pump_broadcast(
    writer: Arc<Mutex<SpdyWriter>>,
    stream_id: u32,
    mut rx: tokio::sync::broadcast::Receiver<Vec<u8>>,
    mut closed: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // The broadcast never signals EOF on its own (the container keeps a
        // producer handle), so the container's stdio-closed watch is what
        // ends the loop. Skip the recv loop entirely if the container had
        // already closed its stdio before this client attached.
        if !*closed.borrow() {
            loop {
                tokio::select! {
                    msg = rx.recv() => match msg {
                        Ok(bytes) => {
                            let mut w = writer.lock().await;
                            if w.data(stream_id, false, &bytes).await.is_err() {
                                return;
                            }
                        }
                        Err(
                            tokio::sync::broadcast::error::RecvError::Lagged(_),
                        ) => continue,
                        Err(_) => break,
                    },
                    changed = closed.changed() => {
                        // The container closed its stdio (or the sender was
                        // dropped): drain the remainder below and finish.
                        if changed.is_err() || *closed.borrow() {
                            break;
                        }
                    }
                }
            }
        }
        // Drain any buffered output the container produced before closing.
        while let Ok(bytes) = rx.try_recv() {
            let mut w = writer.lock().await;
            if w.data(stream_id, false, &bytes).await.is_err() {
                return;
            }
        }
        let mut w = writer.lock().await;
        let _ = w.data(stream_id, true, &[]).await;
    })
}

fn drain_stream(mut rx: mpsc::UnboundedReceiver<StreamMsg>) {
    let _ = tokio::spawn(async move { while rx.recv().await.is_some() {} });
}

/// Close the error stream to signal exec/attach completion: an empty FIN for
/// success, a `NonZeroExitCode` status otherwise.
async fn close_error_stream(
    writer: &Arc<Mutex<SpdyWriter>>,
    error_id: Option<u32>,
    exit_code: i32,
) {
    let Some(error_id) = error_id else { return };
    let mut w = writer.lock().await;
    if exit_code == 0 {
        let _ = w.data(error_id, true, &[]).await;
    } else {
        let status = exit_status_json(exit_code);
        let _ = w.data(error_id, true, status.as_bytes()).await;
    }
}

/// Report a setup failure to the client via the error stream, then succeed
/// (the failure is the streamed payload, not a transport error).
async fn fail_error_stream(
    writer: &Arc<Mutex<SpdyWriter>>,
    error_id: Option<u32>,
    message: &str,
) -> Result<(), String> {
    if let Some(error_id) = error_id {
        let status = format!(
            "{{\"metadata\":{{}},\"status\":\"Failure\",\
             \"message\":\"{}\"}}",
            message.replace('"', "'")
        );
        let mut w = writer.lock().await;
        let _ = w.data(error_id, true, status.as_bytes()).await;
    }
    Err(message.to_string())
}

// --------------------------------------------------------------------------
// port-forward session
// --------------------------------------------------------------------------

async fn run_portforward_session(
    read: OwnedReadHalf,
    writer: Arc<Mutex<SpdyWriter>>,
    pod_sandbox_id: String,
    sandboxes: Arc<Mutex<SandboxCache>>,
) -> Result<(), String> {
    // The pod's network namespace: every forwarded connection is dialed from
    // inside it, so both regular and host-network pods reach the container's
    // localhost.
    let init_pid = {
        let mut cache = sandboxes.lock().await;
        let sandbox = cache
            .get_mut(&pod_sandbox_id)
            .map_err(|e| e.to_string())?;
        sandbox
            .init
            .pid()
            .ok_or_else(|| "sandbox has no init pid".to_string())?
            .as_raw()
    };

    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let reader = spawn_reader(read, writer.clone(), ev_tx);

    while let Some(stream) = ev_rx.recv().await {
        let base = base_type(&stream.stream_type);
        if base != "data" {
            // The error stream (and anything else) is accepted but unused;
            // draining keeps the reader's channel from filling.
            drain_stream(stream.data);
            continue;
        }
        let Some(port) = stream
            .stream_type
            .split(':')
            .nth(1)
            .and_then(|p| p.parse::<u16>().ok())
        else {
            let mut w = writer.lock().await;
            let _ = w.rst_stream(stream.stream_id, 1).await;
            drain_stream(stream.data);
            continue;
        };

        let writer = writer.clone();
        let _ = tokio::spawn(async move {
            forward_port(writer, stream.stream_id, stream.data, init_pid, port)
                .await;
        });
    }

    reader.abort();
    Ok(())
}

/// Splice one SPDY data stream to a TCP connection opened to
/// `127.0.0.1:<port>` inside the pod's network namespace.
async fn forward_port(
    writer: Arc<Mutex<SpdyWriter>>,
    stream_id: u32,
    mut inbound: mpsc::UnboundedReceiver<StreamMsg>,
    init_pid: i32,
    port: u16,
) {
    let tcp = match dial_in_netns(init_pid, port).await {
        Ok(tcp) => tcp,
        Err(e) => {
            warn!("port-forward dial 127.0.0.1:{port} failed: {e}");
            let mut w = writer.lock().await;
            let _ = w.rst_stream(stream_id, 1).await;
            return;
        }
    };
    let (mut tcp_read, mut tcp_write) = tcp.into_split();

    // SPDY -> TCP
    let to_tcp = tokio::spawn(async move {
        while let Some(msg) = inbound.recv().await {
            match msg {
                StreamMsg::Data(bytes) => {
                    if tcp_write.write_all(&bytes).await.is_err() {
                        break;
                    }
                }
                StreamMsg::Eof => break,
            }
        }
        let _ = tcp_write.shutdown().await;
    });

    // TCP -> SPDY
    let mut buffer = [0u8; MAX_DATA_CHUNK];
    loop {
        match tcp_read.read(&mut buffer).await {
            Ok(0) => break,
            Ok(n) => {
                let mut w = writer.lock().await;
                if w.data(stream_id, false, &buffer[..n]).await.is_err() {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    {
        let mut w = writer.lock().await;
        let _ = w.data(stream_id, true, &[]).await;
    }
    to_tcp.abort();
}

/// Connect to `127.0.0.1:<port>` from inside the network namespace of
/// `init_pid`. The `setns(2)` runs on a throwaway OS thread so it never
/// pins a tokio worker (or its blocking pool, where DNS lives) into the
/// wrong namespace; the connected socket works from any thread afterwards.
async fn dial_in_netns(
    init_pid: i32,
    port: u16,
) -> Result<tokio::net::TcpStream, String> {
    let std_stream = tokio::task::spawn_blocking(move || {
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let result = (|| {
                let ns = std::fs::File::open(format!(
                    "/proc/{init_pid}/ns/net"
                ))
                .map_err(|e| format!("opening netns: {e}"))?;
                nix::sched::setns(&ns, nix::sched::CloneFlags::CLONE_NEWNET)
                    .map_err(|e| format!("setns: {e}"))?;
                std::net::TcpStream::connect(("127.0.0.1", port))
                    .map_err(|e| format!("connect: {e}"))
            })();
            let _ = tx.send(result);
        });
        let result = rx.recv().map_err(|e| format!("netns dial: {e}"))?;
        let _ = handle.join();
        result
    })
    .await
    .map_err(|e| format!("netns dial task: {e}"))??;

    std_stream
        .set_nonblocking(true)
        .map_err(|e| format!("set_nonblocking: {e}"))?;
    tokio::net::TcpStream::from_std(std_stream)
        .map_err(|e| format!("from_std: {e}"))
}
