// SPDX-License-Identifier: GPL-2.0

//! A node's own monotonic clock, in nanoseconds from a start of its own. A
//! core is told the time with every event and never reads a clock: the clocks
//! of two nodes differ in rate (doc/cluster/protocol.md, 1), and the simulator
//! makes them do so.

use core::ops::{Add, Mul, Sub};

use crate::wire::{Reader, Result, Wire, Writer};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
pub struct Instant(u64);

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default)]
pub struct Duration(u64);

impl Instant {
    pub const fn from_nanos(nanos: u64) -> Self {
        Instant(nanos)
    }

    pub const fn nanos(self) -> u64 {
        self.0
    }
}

impl Duration {
    pub const ZERO: Self = Duration(0);

    pub const fn from_nanos(nanos: u64) -> Self {
        Duration(nanos)
    }

    pub const fn from_micros(micros: u64) -> Self {
        Duration(micros.saturating_mul(1_000))
    }

    pub const fn from_millis(millis: u64) -> Self {
        Duration(millis.saturating_mul(1_000_000))
    }

    pub const fn from_secs(secs: u64) -> Self {
        Duration(secs.saturating_mul(1_000_000_000))
    }

    pub const fn nanos(self) -> u64 {
        self.0
    }

    /// self * num / den, rounded up: a wait is never short.
    pub const fn scale_up(self, num: u64, den: u64) -> Self {
        let n = (self.0 as u128 * num as u128).div_ceil(den as u128);
        Duration(if n > u64::MAX as u128 { u64::MAX } else { n as u64 })
    }
}

impl Add<Duration> for Instant {
    type Output = Instant;

    fn add(self, d: Duration) -> Instant {
        Instant(self.0.saturating_add(d.0))
    }
}

/// Zero if @earlier is the later one.
impl Sub for Instant {
    type Output = Duration;

    fn sub(self, earlier: Instant) -> Duration {
        Duration(self.0.saturating_sub(earlier.0))
    }
}

impl Add for Duration {
    type Output = Duration;

    fn add(self, d: Duration) -> Duration {
        Duration(self.0.saturating_add(d.0))
    }
}

impl Mul<u64> for Duration {
    type Output = Duration;

    fn mul(self, n: u64) -> Duration {
        Duration(self.0.saturating_mul(n))
    }
}

impl Wire for Instant {
    fn enc(&self, w: &mut Writer) {
        self.0.enc(w);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok(Instant(Wire::dec(r)?))
    }
}

impl Wire for Duration {
    fn enc(&self, w: &mut Writer) {
        self.0.enc(w);
    }

    fn dec(r: &mut Reader<'_>) -> Result<Self> {
        Ok(Duration(Wire::dec(r)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wait_too_long_to_tell_is_the_longest_there_is() {
        assert_eq!(Duration(u64::MAX).scale_up(3, 2), Duration(u64::MAX));
        assert_eq!((Duration(3) * 2, Duration(u64::MAX) * 2), (Duration(6), Duration(u64::MAX)));
    }
}
