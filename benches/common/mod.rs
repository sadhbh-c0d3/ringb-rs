/// Schedule this thread on a Performance core, not an Efficiency core.
///
/// On macOS (Apple Silicon) there is no hard CPU-affinity API: pinning a
/// thread to a specific CPU is not permitted, and `THREAD_AFFINITY_POLICY`
/// returns `KERN_NOT_SUPPORTED`. What we can do is request top scheduler QoS:
///
/// `pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0)` biases
/// placement onto Performance cores, not Efficiency cores. Apple's scheduler
/// picks *which* Performance CPU, but keeps latency-critical work off the
/// efficiency cluster. As a best-effort extra, we also try
/// `thread_policy_set(..., THREAD_AFFINITY_POLICY, tag, ...)` with a *separate*
/// affinity `tag` per pinned thread; on macOS this is rejected, which is
/// harmless.
///
/// Only worker threads call this; `main` is not pinned.
#[cfg(target_os = "macos")]
pub fn pin_performance_core(tag: i32) {
    unsafe {
        let qos_rc =
            libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_USER_INTERACTIVE, 0);
        if qos_rc != 0 {
            eprintln!("warning: pthread_set_qos_class_self_np failed: {qos_rc}");
        }

        let mut policy = libc::thread_affinity_policy { affinity_tag: tag };
        let kr = libc::thread_policy_set(
            libc::pthread_mach_thread_np(libc::pthread_self()),
            libc::THREAD_AFFINITY_POLICY as libc::thread_policy_flavor_t,
            &mut policy as *mut _ as libc::thread_policy_t,
            libc::THREAD_AFFINITY_POLICY_COUNT,
        );
        if kr != 0 {
            // KERN_NOT_SUPPORTED (46) on Apple Silicon; QoS already biases
            // scheduling toward Performance cores.
            eprintln!(
                "note: THREAD_AFFINITY_POLICY not supported (kern_return={kr}); using USER_INTERACTIVE QoS"
            );
        }
    }
}

/// Non-macOS builds are no-ops; the benchmark targets macOS Apple Silicon.
#[cfg(not(target_os = "macos"))]
pub fn pin_performance_core(_tag: i32) {}
