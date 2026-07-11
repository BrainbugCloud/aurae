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

//! Container stdout/stderr capture in the kubelet's CRI log format.
//!
//! Each log line is written as
//! `<RFC3339Nano timestamp> <stream> <P|F> <content>\n`, the format the
//! kubelet (and `kubectl logs`) parses from
//! `PodSandboxConfig.log_directory/ContainerConfig.log_path`. `F` marks a
//! full line, `P` a partial line (flushed before its newline arrived).

use chrono::{SecondsFormat, Utc};
use std::os::fd::OwnedFd;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::unix::pipe;
use tokio::sync::Mutex;
use tracing::warn;

/// Flush a partial (`P`) record once a line exceeds this many bytes.
const MAX_LINE_BYTES: usize = 16 * 1024;

/// A shared, reopenable handle to a container's CRI log file. Cloned by
/// the stdout and stderr pump tasks; writes are serialized by the mutex.
#[derive(Debug, Clone)]
pub struct LogSink {
    path: PathBuf,
    file: Arc<Mutex<tokio::fs::File>>,
}

impl LogSink {
    /// Open (create or append to) the log file at `path`, creating parent
    /// directories as needed.
    pub async fn open(path: PathBuf) -> std::io::Result<LogSink> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await?;
        Ok(LogSink { path, file: Arc::new(Mutex::new(file)) })
    }

    /// Reopen the log file (log rotation): subsequent writes go to a fresh
    /// file at the original path.
    pub async fn reopen(&self) -> std::io::Result<()> {
        let file = tokio::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .await?;
        *self.file.lock().await = file;
        Ok(())
    }

    /// An anonymous pipe for capturing one container stdio stream: the
    /// write end goes to the container process, the read end to
    /// [`pump`](Self::pump) or [`drain`](Self::drain).
    pub fn stdio_pipe() -> std::io::Result<(pipe::Receiver, OwnedFd)> {
        let (read_fd, write_fd) = nix::unistd::pipe()?;
        let receiver = pipe::Receiver::from_owned_fd(read_fd)?;
        Ok((receiver, write_fd))
    }

    /// Spawn the task converting one stdio stream into CRI log records
    /// until the container closes it. The returned handle completes once
    /// the stream hit EOF and every record landed in the log file —
    /// callers gate the container's EXITED state on it so a reader that
    /// polls status never sees an exited container with a half-written
    /// log.
    pub fn pump(
        &self,
        mut receiver: pipe::Receiver,
        stream: &'static str,
    ) -> tokio::task::JoinHandle<()> {
        let sink = self.clone();
        tokio::spawn(async move {
            let mut buffer = [0u8; 8192];
            let mut pending: Vec<u8> = Vec::new();
            loop {
                match receiver.read(&mut buffer).await {
                    Ok(0) => break,
                    Ok(n) => {
                        pending.extend_from_slice(&buffer[..n]);
                        while let Some(newline) =
                            pending.iter().position(|b| *b == b'\n')
                        {
                            let line: Vec<u8> =
                                pending.drain(..=newline).collect();
                            sink.write_record(stream, true, &line[..newline])
                                .await;
                        }
                        if pending.len() > MAX_LINE_BYTES {
                            let partial = std::mem::take(&mut pending);
                            sink.write_record(stream, false, &partial).await;
                        }
                    }
                    Err(e) => {
                        warn!("log pump for {stream} failed: {e}");
                        break;
                    }
                }
            }
            if !pending.is_empty() {
                sink.write_record(stream, true, &pending).await;
            }
        })
    }

    /// Spawn a task discarding a stdio stream (container without a
    /// configured log path — the pipe still needs a reader).
    pub fn drain(mut receiver: pipe::Receiver) {
        let _task = tokio::spawn(async move {
            let mut buffer = [0u8; 8192];
            while let Ok(n) = receiver.read(&mut buffer).await {
                if n == 0 {
                    break;
                }
            }
        });
    }

    async fn write_record(&self, stream: &str, full: bool, content: &[u8]) {
        let mut record = format!(
            "{} {stream} {} ",
            Utc::now().to_rfc3339_opts(SecondsFormat::Nanos, true),
            if full { "F" } else { "P" },
        )
        .into_bytes();
        record.extend_from_slice(content);
        record.push(b'\n');
        let mut file = self.file.lock().await;
        if let Err(e) = file.write_all(&record).await {
            warn!("failed to write container log {}: {e}", self.path.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pump_writes_cri_format_records() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("pod").join("web_0.log");
        let sink = LogSink::open(path.clone()).await.expect("open sink");

        let (receiver, write_fd) = LogSink::stdio_pipe().expect("pipe");
        sink.pump(receiver, "stdout");

        let mut writer = pipe::Sender::from_owned_fd(write_fd).expect("sender");
        writer.write_all(b"hello\nwor").await.expect("write");
        drop(writer); // EOF flushes the partial tail

        // The pump runs on its own task; give it a moment to drain.
        for _ in 0..100 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            let contents =
                tokio::fs::read_to_string(&path).await.unwrap_or_default();
            if contents.lines().count() == 2 {
                break;
            }
        }

        let contents =
            tokio::fs::read_to_string(&path).await.expect("read log");
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 2, "unexpected log contents: {contents:?}");
        assert!(lines[0].ends_with(" stdout F hello"), "line: {}", lines[0]);
        assert!(lines[1].ends_with(" stdout F wor"), "line: {}", lines[1]);
        // Timestamps must parse as RFC3339.
        let timestamp = lines[0].split(' ').next().expect("timestamp field");
        assert!(chrono::DateTime::parse_from_rfc3339(timestamp).is_ok());
    }

    #[tokio::test]
    async fn reopen_switches_to_a_fresh_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("c.log");
        let sink = LogSink::open(path.clone()).await.expect("open sink");
        sink.write_record("stdout", true, b"before").await;

        // Simulate rotation: move the file away, then reopen.
        tokio::fs::rename(&path, dir.path().join("c.log.1"))
            .await
            .expect("rotate");
        sink.reopen().await.expect("reopen");
        sink.write_record("stdout", true, b"after").await;

        let contents =
            tokio::fs::read_to_string(&path).await.expect("read log");
        assert!(contents.contains("after"));
        assert!(!contents.contains("before"));
    }
}
