//! Linux CPU affinity — `sched_setaffinity(2)`.

use std::io;

/// Pin the calling thread to the `core`-th CPU it is allowed to run on.
///
/// `core` indexes the thread's *allowed* set, not the machine's CPU numbers: under
/// `taskset -c 6-11`, a cgroup cpuset or a Kubernetes static CPU manager, index 0
/// is CPU 6, not CPU 0. Pinning to the absolute number instead would either fail
/// (a cpuset refuses a CPU outside it, so the shard silently runs unpinned) or —
/// worse, under plain `taskset` — succeed and move the shard off the CPUs it was
/// given, onto CPUs another process was given, so two instances that split a
/// machine in half would both pile onto its first half.
pub(super) fn pin_current_thread_to_core(core: usize) -> io::Result<()> {
    let allowed = allowed_cpus()?;
    let Some(&cpu) = allowed.get(core) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("core {core} is out of range: {} CPUs allowed", allowed.len()),
        ));
    };

    // SAFETY: `cpu_set_t` is a plain bitmask with no invalid representations, so
    // an all-zero value is a valid (empty) set.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: `set` is a live, initialised `cpu_set_t`, and `cpu` came out of a
    // `cpu_set_t`, so it is below `CPU_SETSIZE`.
    unsafe { libc::CPU_SET(cpu, &mut set) };

    // SAFETY: pid 0 means "the calling thread"; `set` outlives the call and its
    // size is passed exactly.
    let rc = unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// The CPUs the calling thread may run on, in ascending order.
fn allowed_cpus() -> io::Result<Vec<usize>> {
    // SAFETY: as above, an all-zero `cpu_set_t` is a valid empty set.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: pid 0 is the calling thread; the kernel writes at most the size
    // passed into `set`, which outlives the call.
    let rc = unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    let max = 8 * std::mem::size_of::<libc::cpu_set_t>();
    // SAFETY: `set` is initialised and every `cpu` is below its capacity.
    Ok((0..max).filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) }).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set_affinity(cpus: &[usize]) {
        // SAFETY: see `pin_current_thread_to_core`.
        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        for &cpu in cpus {
            unsafe { libc::CPU_SET(cpu, &mut set) };
        }
        let rc = unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) };
        assert_eq!(rc, 0, "{}", io::Error::last_os_error());
    }

    /// A pinned shard asking for the CPU count must get the process's, not its
    /// own one CPU: the blocking pool sizes itself from it, lazily, usually
    /// from a shard (it came up with 4 threads on a 12-core box).
    #[test]
    fn a_pinned_thread_still_sees_the_process_cpu_count() {
        let all = allowed_cpus().unwrap();
        let expected = super::super::default_shard_count();
        assert_eq!(expected, all.len());
        if all.len() < 2 {
            return;
        }
        let seen = std::thread::spawn(move || {
            set_affinity(&all[..1]);
            super::super::default_shard_count()
        })
        .join()
        .unwrap();
        assert_eq!(seen, expected);
    }

    /// Under a restricted set (`taskset`, a cpuset), shard `i` lands on the i-th
    /// allowed CPU — never on CPU `i` outside the set.
    #[test]
    fn pins_by_index_into_the_allowed_set_not_by_cpu_number() {
        let all = allowed_cpus().unwrap();
        if all.len() < 2 {
            return; // nothing to restrict on a single-CPU box
        }
        // Allow only the upper half, as `taskset -c <upper half>` would.
        let upper: Vec<usize> = all[all.len() / 2..].to_vec();
        std::thread::spawn(move || {
            set_affinity(&upper);
            std::thread::scope(|s| {
                for (i, &want) in upper.iter().enumerate() {
                    // Each shard thread inherits the restricted set, as shards do.
                    s.spawn(move || {
                        pin_current_thread_to_core(i).unwrap();
                        assert_eq!(allowed_cpus().unwrap(), vec![want], "shard {i}");
                    });
                }
            });
            let err = pin_current_thread_to_core(upper.len()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        })
        .join()
        .unwrap();
    }
}
