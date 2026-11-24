//! Best-effort process hardening for the server.
//!
//! The database already keeps keys in zeroizing buffers and supports `mlockall`
//! through the storage configuration. This module adds process-wide settings
//! that every deployment can use: core dumps are disabled, the process may not
//! gain privileges through `execve`, capabilities are dropped, and dangerous
//! process-control syscalls are denied by a seccomp filter.

// `SonicError` is only constructed by the Linux hardening path; the other
// platforms return `Ok(())` without touching it.
#[cfg(target_os = "linux")]
use sonic_core::SonicError;
use sonic_core::SonicResult;

/// Apply process-wide hardening before the store is opened.
///
/// On Linux this disables core dumps, sets `PR_SET_NO_NEW_PRIVS`, drops the
/// core-file size limit to zero, and installs a seccomp deny-list for dangerous
/// process-control syscalls. Other platforms keep the operating-system
/// defaults; the function is still safe to call more than once.
pub fn harden_process() -> SonicResult<()> {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: these calls change process-wide settings and do not retain
        // pointers. A failure is reported instead of being hidden.
        unsafe {
            if libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) != 0 {
                return Err(SonicError::Io(std::io::Error::last_os_error()));
            }
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 {
                return Err(SonicError::Io(std::io::Error::last_os_error()));
            }
            drop_capabilities()?;
            let limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            if libc::setrlimit(libc::RLIMIT_CORE, &limit) != 0 {
                return Err(SonicError::Io(std::io::Error::last_os_error()));
            }
        }
        #[cfg(target_arch = "x86_64")]
        install_seccomp()?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[repr(C)]
struct CapabilityHeader {
    version: u32,
    pid: i32,
}

#[cfg(target_os = "linux")]
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct CapabilityData {
    effective: u32,
    permitted: u32,
    inheritable: u32,
}

#[cfg(target_os = "linux")]
unsafe fn drop_capabilities() -> SonicResult<()> {
    const VERSION_3: u32 = 0x2008_0522;
    // Drop from the bounding set first, while CAP_SETPCAP may still be held.
    if unsafe { libc::geteuid() } == 0 {
        for capability in 0..=63 {
            // SAFETY: PR_CAPBSET_DROP changes only the calling process's
            // capability bounding set.
            let status = unsafe { libc::prctl(libc::PR_CAPBSET_DROP, capability, 0, 0, 0) };
            if status != 0 {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::EINVAL) {
                    return Err(SonicError::Io(error));
                }
            }
        }
    }
    let mut header = CapabilityHeader {
        version: VERSION_3,
        pid: 0,
    };
    let mut before = [CapabilityData::default(); 2];
    // SAFETY: the kernel writes the two capability words named by the header
    // into the array, and both objects live across the call.
    let status = unsafe {
        libc::syscall(
            libc::SYS_capget,
            &mut header as *mut CapabilityHeader,
            before.as_mut_ptr(),
        )
    };
    if status != 0 {
        return Err(SonicError::Io(std::io::Error::last_os_error()));
    }
    if before
        .iter()
        .any(|data| data.effective != 0 || data.permitted != 0 || data.inheritable != 0)
    {
        let dropped = [CapabilityData::default(); 2];
        // SAFETY: `header` and the zeroed capability words live across the
        // call; dropping capabilities needs no pointer retention.
        let status = unsafe {
            libc::syscall(
                libc::SYS_capset,
                &mut header as *mut CapabilityHeader,
                dropped.as_ptr(),
            )
        };
        if status != 0 {
            return Err(SonicError::Io(std::io::Error::last_os_error()));
        }
    }
    Ok(())
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn install_seccomp() -> SonicResult<()> {
    const BPF_LD: u16 = 0x00;
    const BPF_W: u16 = 0x00;
    const BPF_ABS: u16 = 0x20;
    const BPF_JMP: u16 = 0x05;
    const BPF_JEQ: u16 = 0x10;
    const BPF_K: u16 = 0x00;
    const BPF_RET: u16 = 0x06;
    const SECCOMP_RET_ALLOW: u32 = 0x7fff_0000;
    const SECCOMP_RET_ERRNO: u32 = 0x0005_0000;

    let denied = [
        libc::SYS_ptrace as u32,
        libc::SYS_process_vm_readv as u32,
        libc::SYS_process_vm_writev as u32,
        libc::SYS_bpf as u32,
        libc::SYS_kexec_load as u32,
        libc::SYS_mount as u32,
        libc::SYS_umount2 as u32,
        libc::SYS_pivot_root as u32,
        libc::SYS_chroot as u32,
        libc::SYS_unshare as u32,
        libc::SYS_setns as u32,
    ];
    let statement = |code: u16, k: u32| libc::sock_filter {
        code,
        jt: 0,
        jf: 0,
        k,
    };
    let mut filter = Vec::with_capacity(denied.len() * 2 + 2);
    filter.push(statement(BPF_LD | BPF_W | BPF_ABS, 0));
    for syscall in denied {
        filter.push(libc::sock_filter {
            code: BPF_JMP | BPF_JEQ | BPF_K,
            jt: 0,
            jf: 1,
            k: syscall,
        });
        filter.push(statement(
            BPF_RET | BPF_K,
            SECCOMP_RET_ERRNO | libc::EPERM as u32,
        ));
    }
    filter.push(statement(BPF_RET | BPF_K, SECCOMP_RET_ALLOW));
    let mut program = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    // SAFETY: the filter and program live for the duration of the call; the
    // kernel copies them. `no_new_privs` was set immediately above.
    let result = unsafe {
        libc::prctl(
            libc::PR_SET_SECCOMP,
            libc::SECCOMP_MODE_FILTER as libc::c_ulong,
            &mut program as *mut libc::sock_fprog,
            0,
            0,
        )
    };
    if result != 0 {
        return Err(SonicError::Io(std::io::Error::last_os_error()));
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn hardening_is_idempotent_and_disables_dumpable() {
        harden_process().unwrap();
        harden_process().unwrap();
        // SAFETY: reading the process flag has no side effects.
        let dumpable = unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) };
        assert_eq!(dumpable, 0);
        let mut header = CapabilityHeader {
            version: 0x2008_0522,
            pid: 0,
        };
        let mut data = [CapabilityData::default(); 2];
        let status = unsafe {
            libc::syscall(
                libc::SYS_capget,
                &mut header as *mut CapabilityHeader,
                data.as_mut_ptr(),
            )
        };
        assert_eq!(status, 0);
        assert!(
            data.iter()
                .all(|data| data.effective == 0 && data.permitted == 0 && data.inheritable == 0)
        );
        #[cfg(target_arch = "x86_64")]
        {
            let seccomp = unsafe { libc::prctl(libc::PR_GET_SECCOMP, 0, 0, 0, 0) };
            assert_eq!(seccomp, 2, "the seccomp filter is installed");
        }
    }
}
