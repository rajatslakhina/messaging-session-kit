import Foundation

/// Time, as an injected dependency.
///
/// Every deadline in this package (ack timeouts, backoff windows, resume-cursor age) reads
/// from a `SessionClock`. That is what lets the test suite exercise a 30-second backoff and a
/// 5-second ack timeout in microseconds, deterministically, with no `sleep` and no flakiness.
/// A timing-sensitive system whose tests depend on wall-clock time is a system with a flaky
/// suite, and a flaky suite is a suite people learn to ignore.
public protocol SessionClock: Sendable {
    /// Seconds elapsed since an arbitrary but fixed origin. Guaranteed non-decreasing.
    func now() -> TimeInterval
}

/// Production clock. Deliberately monotonic rather than wall-clock: NTP corrections and user
/// clock changes must never make a pending ack look like it timed out an hour ago.
public struct MonotonicClock: SessionClock {
    public init() {}
    public func now() -> TimeInterval { ProcessInfo.processInfo.systemUptime }
}

/// Test/demo clock with explicitly advanced time.
///
/// A `final class` behind a lock rather than an actor, because `SessionClock.now()` is
/// synchronous by design — making time `async` would force every pure policy type in this
/// package to become async too, which is a very high price for a value that is always available.
public final class ManualClock: SessionClock, @unchecked Sendable {
    private let lock = NSLock()
    private var _now: TimeInterval

    public init(startingAt start: TimeInterval = 0) {
        // Negative start times are meaningless for a monotonic clock; clamp instead of trap.
        self._now = max(0, start)
    }

    public func now() -> TimeInterval {
        lock.lock(); defer { lock.unlock() }
        return _now
    }

    /// Moves time forward. Negative intervals are ignored — a monotonic clock never rewinds.
    public func advance(by interval: TimeInterval) {
        guard interval > 0 else { return }
        lock.lock(); defer { lock.unlock() }
        _now += interval
    }
}
