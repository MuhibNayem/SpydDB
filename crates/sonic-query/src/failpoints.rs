//! Deterministic crash points used by the fault matrix tests.
//!
//! The module is a no-op unless the `failpoints` feature is enabled. A test
//! child sets `SONIC_FAILPOINT` to the name of the boundary it wants to hit;
//! the process aborts there so recovery is exercised at an exact point.

#[cfg(feature = "failpoints")]
pub(crate) fn hit(name: &str) {
    if std::env::var_os("SONIC_FAILPOINT")
        .is_some_and(|value| value.to_string_lossy().eq_ignore_ascii_case(name))
    {
        std::process::abort();
    }
}

#[cfg(not(feature = "failpoints"))]
#[inline]
pub(crate) fn hit(_name: &str) {}
