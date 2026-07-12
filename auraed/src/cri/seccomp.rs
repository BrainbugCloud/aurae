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

//! CRI seccomp profile resolution: maps the kubelet's `SecurityProfile`
//! (or the deprecated `seccomp_profile_path` string) onto the OCI
//! `linux.seccomp` object youki enforces.

use oci_spec::runtime::{
    LinuxSeccomp, LinuxSeccompAction, LinuxSeccompBuilder, LinuxSyscallBuilder,
};
use proto::cri::security_profile::ProfileType;
use proto::cri::{LinuxContainerSecurityContext, SecurityProfile};

/// The syscalls the runtime-default profile allows; everything else fails
/// with EPERM. This is containerd's/runc's default allowlist (minus the
/// argument-filtered special cases, which are allowed outright here).
const DEFAULT_ALLOWED_SYSCALLS: &[&str] = &[
    "accept", "accept4", "access", "adjtimex", "alarm", "bind", "brk",
    "cachestat", "capget", "capset", "chdir", "chmod", "chown", "chown32",
    "clock_adjtime", "clock_adjtime64", "clock_getres", "clock_getres_time64",
    "clock_gettime", "clock_gettime64", "clock_nanosleep",
    "clock_nanosleep_time64", "clone", "clone3", "close", "close_range",
    "connect", "copy_file_range", "creat", "dup", "dup2", "dup3",
    "epoll_create", "epoll_create1", "epoll_ctl", "epoll_ctl_old",
    "epoll_pwait", "epoll_pwait2", "epoll_wait", "epoll_wait_old", "eventfd",
    "eventfd2", "execve", "execveat", "exit", "exit_group", "faccessat",
    "faccessat2", "fadvise64", "fadvise64_64", "fallocate", "fanotify_mark",
    "fchdir", "fchmod", "fchmodat", "fchmodat2", "fchown", "fchown32",
    "fchownat", "fcntl", "fcntl64", "fdatasync", "fgetxattr", "flistxattr",
    "flock", "fork", "fremovexattr", "fsetxattr", "fstat", "fstat64",
    "fstatat64", "fstatfs", "fstatfs64", "fsync", "ftruncate", "ftruncate64",
    "futex", "futex_requeue", "futex_time64", "futex_wait", "futex_waitv",
    "futex_wake", "futimesat", "getcpu", "getcwd", "getdents", "getdents64",
    "getegid", "getegid32", "geteuid", "geteuid32", "getgid", "getgid32",
    "getgroups", "getgroups32", "getitimer", "getpeername", "getpgid",
    "getpgrp", "getpid", "getppid", "getpriority", "getrandom", "getresgid",
    "getresgid32", "getresuid", "getresuid32", "getrlimit", "get_robust_list",
    "getrusage", "getsid", "getsockname", "getsockopt", "get_thread_area",
    "gettid", "gettimeofday", "getuid", "getuid32", "getxattr", "inotify_add_watch",
    "inotify_init", "inotify_init1", "inotify_rm_watch", "io_cancel",
    "ioctl", "io_destroy", "io_getevents", "io_pgetevents",
    "io_pgetevents_time64", "ioprio_get", "ioprio_set", "io_setup",
    "io_submit", "io_uring_enter", "io_uring_register", "io_uring_setup",
    "ipc", "kill", "landlock_add_rule", "landlock_create_ruleset",
    "landlock_restrict_self", "lchown", "lchown32", "lgetxattr", "link",
    "linkat", "listen", "listxattr", "llistxattr", "_llseek", "lremovexattr",
    "lseek", "lsetxattr", "lstat", "lstat64", "madvise", "map_shadow_stack",
    "membarrier", "memfd_create", "memfd_secret", "mincore", "mkdir",
    "mkdirat", "mknod", "mknodat", "mlock", "mlock2", "mlockall", "mmap",
    "mmap2", "mprotect", "mq_getsetattr", "mq_notify", "mq_open",
    "mq_timedreceive", "mq_timedreceive_time64", "mq_timedsend",
    "mq_timedsend_time64", "mq_unlink", "mremap", "msgctl", "msgget",
    "msgrcv", "msgsnd", "msync", "munlock", "munlockall", "munmap",
    "nanosleep", "newfstatat", "_newselect", "open", "openat", "openat2",
    "pause", "personality", "pidfd_open", "pidfd_send_signal", "pipe",
    "pipe2", "pkey_alloc", "pkey_free", "pkey_mprotect", "poll", "ppoll",
    "ppoll_time64", "prctl", "pread64", "preadv", "preadv2", "prlimit64",
    "process_mrelease", "pselect6", "pselect6_time64", "pwrite64", "pwritev",
    "pwritev2", "read", "readahead", "readlink", "readlinkat", "readv",
    "recv", "recvfrom", "recvmmsg", "recvmmsg_time64", "recvmsg",
    "remap_file_pages", "removexattr", "rename", "renameat", "renameat2",
    "restart_syscall", "rmdir", "rseq", "rt_sigaction", "rt_sigpending",
    "rt_sigprocmask", "rt_sigqueueinfo", "rt_sigreturn", "rt_sigsuspend",
    "rt_sigtimedwait", "rt_sigtimedwait_time64", "rt_tgsigqueueinfo",
    "sched_getaffinity", "sched_getattr", "sched_getparam",
    "sched_get_priority_max", "sched_get_priority_min", "sched_getscheduler",
    "sched_rr_get_interval", "sched_rr_get_interval_time64",
    "sched_setaffinity", "sched_setattr", "sched_setparam",
    "sched_setscheduler", "sched_yield", "seccomp", "select", "semctl",
    "semget", "semop", "semtimedop", "semtimedop_time64", "send", "sendfile",
    "sendfile64", "sendmmsg", "sendmsg", "sendto", "setfsgid", "setfsgid32",
    "setfsuid", "setfsuid32", "setgid", "setgid32", "setgroups",
    "setgroups32", "setitimer", "setpgid", "setpriority", "setregid",
    "setregid32", "setresgid", "setresgid32", "setresuid", "setresuid32",
    "setreuid", "setreuid32", "setrlimit", "set_robust_list", "setsid",
    "setsockopt", "set_thread_area", "set_tid_address", "setuid", "setuid32",
    "setxattr", "shmat", "shmctl", "shmdt", "shmget", "shutdown",
    "sigaltstack", "signalfd", "signalfd4", "sigprocmask", "sigreturn",
    "socket", "socketcall", "socketpair", "splice", "stat", "stat64",
    "statfs", "statfs64", "statx", "symlink", "symlinkat", "sync",
    "sync_file_range", "syncfs", "sysinfo", "tee", "tgkill", "time",
    "timer_create", "timer_delete", "timer_getoverrun", "timer_gettime",
    "timer_gettime64", "timer_settime", "timer_settime64", "timerfd_create",
    "timerfd_gettime", "timerfd_gettime64", "timerfd_settime",
    "timerfd_settime64", "times", "tkill", "truncate", "truncate64",
    "ugetrlimit", "umask", "uname", "unlink", "unlinkat", "utime",
    "utimensat", "utimensat_time64", "utimes", "vfork", "vmsplice", "wait4",
    "waitid", "waitpid", "write", "writev",
    // Needed by the exec path: the filter is applied before the tenant
    // process joins the container's namespaces and drops in.
    "setns", "unshare", "arch_prctl",
];

/// Resolve the CRI seccomp profile of a container into the OCI
/// `linux.seccomp` object. `None` means unconfined. Privileged containers
/// are always unconfined, per the CRI contract.
pub(crate) fn resolve_seccomp(
    security_context: Option<&LinuxContainerSecurityContext>,
    privileged: bool,
) -> Result<Option<LinuxSeccomp>, String> {
    if privileged {
        return Ok(None);
    }
    let Some(security_context) = security_context else {
        return Ok(None);
    };
    match &security_context.seccomp {
        Some(profile) => resolve_security_profile(profile),
        // Deprecated string form, still sent by older kubelets.
        #[allow(deprecated)]
        None => match security_context.seccomp_profile_path.as_str() {
            "" | "unconfined" => Ok(None),
            "runtime/default" | "docker/default" => {
                Ok(Some(default_profile()?))
            }
            path => match path.strip_prefix("localhost/") {
                Some(localhost_path) => {
                    load_localhost_profile(localhost_path).map(Some)
                }
                None => {
                    Err(format!("unsupported seccomp profile path '{path}'"))
                }
            },
        },
    }
}

fn resolve_security_profile(
    profile: &SecurityProfile,
) -> Result<Option<LinuxSeccomp>, String> {
    match ProfileType::try_from(profile.profile_type) {
        Ok(ProfileType::Unconfined) => Ok(None),
        Ok(ProfileType::RuntimeDefault) => Ok(Some(default_profile()?)),
        Ok(ProfileType::Localhost) => {
            load_localhost_profile(&profile.localhost_ref).map(Some)
        }
        Err(_) => Err(format!(
            "unknown seccomp profile type {}",
            profile.profile_type
        )),
    }
}

/// Load a node-local profile file (OCI/docker seccomp JSON format).
fn load_localhost_profile(path: &str) -> Result<LinuxSeccomp, String> {
    let contents = std::fs::read(path)
        .map_err(|e| format!("reading seccomp profile '{path}': {e}"))?;
    serde_json::from_slice(&contents)
        .map_err(|e| format!("parsing seccomp profile '{path}': {e}"))
}

/// Syscalls youki's tenant-exec setup performs *before* the workload runs
/// — it re-applies the container's readonly/masked paths with `mount(2)` —
/// which the runtime-default profile otherwise denies. The container init
/// applies its seccomp filter last (after these mounts), so init is
/// unaffected; but youki drops `linux.seccomp` when adapting the spec for
/// an exec, so [`super::container::tenant_exec`] applies the filter itself
/// in an intermediate that runs before youki's tenant machinery. Without
/// allowing these the exec fails with "failed to mount path as readonly"
/// or "as masked". youki masks a *file* path by bind-mounting /dev/null
/// over it through the new mount API (`open_tree` + `move_mount`), so
/// those are needed alongside plain `mount`/`umount2`. They are added only
/// to the exec-path copy of the filter.
const EXEC_SETUP_SYSCALLS: &[&str] =
    &["mount", "umount2", "open_tree", "move_mount"];

/// Append an allow rule for youki's tenant-exec setup syscalls to a copy of
/// the container's profile. A no-op'd allow rule is harmless when the
/// profile's default action is already allow.
pub(crate) fn allow_exec_setup_syscalls(seccomp: &mut LinuxSeccomp) {
    let Ok(rule) = LinuxSyscallBuilder::default()
        .names(
            EXEC_SETUP_SYSCALLS
                .iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>(),
        )
        .action(LinuxSeccompAction::ScmpActAllow)
        .build()
    else {
        return;
    };
    let mut syscalls = seccomp.syscalls().clone().unwrap_or_default();
    syscalls.push(rule);
    let _ = seccomp.set_syscalls(Some(syscalls));
}

/// The runtime default profile: deny with EPERM by default, allow the
/// standard container workload syscalls.
pub(crate) fn default_profile() -> Result<LinuxSeccomp, String> {
    let allowed = LinuxSyscallBuilder::default()
        .names(
            DEFAULT_ALLOWED_SYSCALLS
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>(),
        )
        .action(LinuxSeccompAction::ScmpActAllow)
        .build()
        .map_err(|e| format!("default seccomp profile: {e}"))?;
    LinuxSeccompBuilder::default()
        .default_action(LinuxSeccompAction::ScmpActErrno)
        .default_errno_ret(nix::libc::EPERM as u32)
        .syscalls(vec![allowed])
        .build()
        .map_err(|e| format!("default seccomp profile: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::cri::SecurityProfile;

    fn context_with(profile: SecurityProfile) -> LinuxContainerSecurityContext {
        LinuxContainerSecurityContext {
            seccomp: Some(profile),
            ..Default::default()
        }
    }

    #[test]
    fn privileged_is_always_unconfined() {
        let sc = context_with(SecurityProfile {
            profile_type: ProfileType::RuntimeDefault as i32,
            localhost_ref: String::new(),
        });
        assert!(
            resolve_seccomp(Some(&sc), true).expect("resolve").is_none(),
            "privileged containers must not get a seccomp profile"
        );
    }

    #[test]
    fn runtime_default_resolves_to_allowlist_profile() {
        let sc = context_with(SecurityProfile {
            profile_type: ProfileType::RuntimeDefault as i32,
            localhost_ref: String::new(),
        });
        let profile = resolve_seccomp(Some(&sc), false)
            .expect("resolve")
            .expect("profile");
        assert_eq!(
            profile.default_action(),
            LinuxSeccompAction::ScmpActErrno
        );
        let syscalls = profile.syscalls().as_ref().expect("syscalls");
        assert!(
            syscalls[0].names().iter().any(|name| name == "execve"),
            "the allowlist must cover execve"
        );
    }

    #[test]
    fn unconfined_and_absent_resolve_to_none() {
        let sc = context_with(SecurityProfile {
            profile_type: ProfileType::Unconfined as i32,
            localhost_ref: String::new(),
        });
        assert!(resolve_seccomp(Some(&sc), false).expect("ok").is_none());
        assert!(resolve_seccomp(None, false).expect("ok").is_none());
    }

    #[test]
    fn localhost_profile_parses_docker_format_json() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("block-chmod.json");
        std::fs::write(
            &path,
            r#"{
                "defaultAction": "SCMP_ACT_ALLOW",
                "syscalls": [
                    {"names": ["chmod", "fchmodat"], "action": "SCMP_ACT_ERRNO"}
                ]
            }"#,
        )
        .expect("write profile");

        let sc = context_with(SecurityProfile {
            profile_type: ProfileType::Localhost as i32,
            localhost_ref: path.display().to_string(),
        });
        let profile = resolve_seccomp(Some(&sc), false)
            .expect("resolve")
            .expect("profile");
        assert_eq!(
            profile.default_action(),
            LinuxSeccompAction::ScmpActAllow
        );
        let syscalls = profile.syscalls().as_ref().expect("syscalls");
        assert_eq!(syscalls[0].action(), LinuxSeccompAction::ScmpActErrno);
        assert!(syscalls[0].names().iter().any(|name| name == "chmod"));
    }

    #[test]
    fn localhost_profile_loads_critest_block_profiles() {
        // The exact profiles cri-tools writes for its SeccompProfilePath
        // suite: default action allow, one syscall group denied with errno.
        let critest_profiles = [
            (
                "block-chmod.json",
                r#"{
                    "defaultAction": "SCMP_ACT_ALLOW",
                    "syscalls": [
                        {
                            "names": ["chmod", "fchmodat"],
                            "action": "SCMP_ACT_ERRNO"
                        }
                    ]
                }"#,
                "chmod",
            ),
            (
                "block-host-name.json",
                r#"{
                    "defaultAction": "SCMP_ACT_ALLOW",
                    "syscalls": [
                        {
                            "names": ["sethostname"],
                            "action": "SCMP_ACT_ERRNO"
                        }
                    ]
                }"#,
                "sethostname",
            ),
        ];

        let dir = tempfile::tempdir().expect("tempdir");
        for (name, contents, blocked) in critest_profiles {
            let path = dir.path().join(name);
            std::fs::write(&path, contents).expect("write profile");
            let sc = context_with(SecurityProfile {
                profile_type: ProfileType::Localhost as i32,
                // cri-tools passes the absolute profile path verbatim.
                localhost_ref: path.display().to_string(),
            });
            let profile = resolve_seccomp(Some(&sc), false)
                .expect("resolve")
                .expect("profile");
            assert_eq!(
                profile.default_action(),
                LinuxSeccompAction::ScmpActAllow
            );
            let syscalls = profile.syscalls().as_ref().expect("syscalls");
            assert_eq!(
                syscalls[0].action(),
                LinuxSeccompAction::ScmpActErrno
            );
            assert!(
                syscalls[0].names().iter().any(|name| name == blocked),
                "profile {name} must deny {blocked}"
            );
        }
    }

    #[test]
    fn empty_security_profile_resolves_to_runtime_default() {
        // cri-tools' "seccomp default" test sends a zero-valued
        // SecurityProfile, whose default profile_type is RuntimeDefault.
        let sc = context_with(SecurityProfile::default());
        let profile = resolve_seccomp(Some(&sc), false)
            .expect("resolve")
            .expect("profile");
        assert_eq!(profile.default_action(), LinuxSeccompAction::ScmpActErrno);
    }

    #[test]
    fn privileged_ignores_localhost_profile() {
        // A privileged container must ignore even an explicit localhost
        // profile (cri-tools blocks sethostname, then expects it to work).
        let sc = context_with(SecurityProfile {
            profile_type: ProfileType::Localhost as i32,
            localhost_ref: "/does/not/matter.json".to_string(),
        });
        assert!(
            resolve_seccomp(Some(&sc), true).expect("resolve").is_none(),
            "privileged containers must not load any seccomp profile"
        );
    }

    #[test]
    fn allow_exec_setup_syscalls_appends_mount_allow_rule() {
        let mut profile = default_profile().expect("default profile");
        allow_exec_setup_syscalls(&mut profile);
        let syscalls = profile.syscalls().as_ref().expect("syscalls");
        let mount_rule = syscalls
            .iter()
            .find(|rule| rule.names().iter().any(|name| name == "mount"))
            .expect("mount must be allowed for the exec setup");
        assert_eq!(mount_rule.action(), LinuxSeccompAction::ScmpActAllow);
        // The container's default deny is untouched.
        assert_eq!(profile.default_action(), LinuxSeccompAction::ScmpActErrno);
    }

    #[test]
    fn legacy_string_profile_paths_resolve() {
        let sc = LinuxContainerSecurityContext {
            seccomp_profile_path: "runtime/default".to_string(),
            ..Default::default()
        };
        assert!(
            resolve_seccomp(Some(&sc), false).expect("ok").is_some(),
            "legacy runtime/default must map to the default profile"
        );

        let sc = LinuxContainerSecurityContext {
            seccomp_profile_path: "unconfined".to_string(),
            ..Default::default()
        };
        assert!(resolve_seccomp(Some(&sc), false).expect("ok").is_none());
    }
}
