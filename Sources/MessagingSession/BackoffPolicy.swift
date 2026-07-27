import Foundation

/// Where jitter comes from — injected so backoff is deterministic under test.
public protocol JitterSource: Sendable {
    /// Returns a value in `0...ceiling`.
    func jitter(upTo ceiling: TimeInterval) -> TimeInterval
}

/// Production jitter.
public struct RandomJitter: JitterSource {
    public init() {}
    public func jitter(upTo ceiling: TimeInterval) -> TimeInterval {
        guard ceiling > 0 else { return 0 }
        return TimeInterval.random(in: 0...ceiling)
    }
}

/// Test/demo jitter: always the same fraction of the ceiling, so backoff schedules are exact.
public struct FixedFractionJitter: JitterSource {
    public let fraction: Double
    public init(_ fraction: Double) {
        // Clamp rather than precondition: a bad literal in a config file should not crash an app.
        self.fraction = min(max(fraction, 0), 1)
    }
    public func jitter(upTo ceiling: TimeInterval) -> TimeInterval {
        guard ceiling > 0 else { return 0 }
        return ceiling * fraction
    }
}

/// Full-jitter exponential backoff with a hard retry budget.
///
/// **Why full jitter and not "exponential + a bit of randomness":** the failure mode this
/// protects against is correlated reconnection. When a server or a load balancer drops, every
/// connected device starts its backoff at the same instant. Undithered exponential backoff
/// keeps them synchronised forever — they all retry at t+1s, all retry at t+2s, and the
/// recovering server is hit by the same thundering herd on every wave. Full jitter
/// (`delay = random(0, cap)`) spreads a fleet's retries across the whole window on the very
/// first wave. AWS's published analysis of this is the standard reference, and the difference
/// at fleet scale is not marginal.
///
/// **Why a budget at all:** a client that retries forever is a client that will still be
/// hammering a dead endpoint at 3am with a flat battery. Past `maxAttempts` the session parks
/// and waits for a human or an app-lifecycle signal.
public struct BackoffPolicy: Hashable, Sendable {
    public let base: TimeInterval
    public let multiplier: Double
    public let cap: TimeInterval
    public let maxAttempts: Int

    public init(
        base: TimeInterval = 0.5,
        multiplier: Double = 2.0,
        cap: TimeInterval = 30,
        maxAttempts: Int = 8
    ) {
        // Every parameter is clamped into a sane range instead of trapping. This type is
        // routinely built from remote config, and a bad remote value must degrade, not crash.
        self.base = max(0.01, base)
        self.multiplier = max(1.0, multiplier)
        self.cap = max(max(0.01, base), cap)
        // Bounded on BOTH ends. The lower clamp stops a zero from disabling retries entirely;
        // the upper clamp exists because `worstCaseTotalDelay` is O(maxAttempts), and a config
        // carrying `Int.max` would turn a public computed property into a hang.
        self.maxAttempts = min(max(1, maxAttempts), 64)
    }

    /// The ceiling of the jitter window for a given attempt (attempt 0 == first retry).
    public func ceiling(forAttempt attempt: Int) -> TimeInterval {
        guard attempt > 0 else { return min(base, cap) }
        // `pow` on a large attempt count overflows to `.infinity`, and `.infinity * base` is
        // `.infinity` — which would silently produce a non-finite delay and an ack deadline of
        // NaN downstream. Clamp the exponent to the point where the cap is guaranteed to win.
        let safeExponent = Double(min(attempt, 64))
        let raw = base * pow(multiplier, safeExponent)
        guard raw.isFinite else { return cap }
        return min(raw, cap)
    }

    /// The delay before the given attempt, or `nil` when the retry budget is exhausted.
    ///
    /// - Parameter serverHint: a `Retry-After`-style floor from the server, honoured on top of
    ///   the client's own jitter. The server knows about load the client cannot see.
    public func delay(
        forAttempt attempt: Int,
        jitter source: some JitterSource,
        serverHint: TimeInterval? = nil
    ) -> TimeInterval? {
        guard attempt >= 0 else { return nil }
        guard attempt < maxAttempts else { return nil }
        let jittered = source.jitter(upTo: ceiling(forAttempt: attempt))
        guard let hint = serverHint else { return jittered }
        return max(jittered, max(0, hint))
    }

    /// Total worst-case time the session will spend retrying before it parks. Useful as a
    /// documented, testable SLO rather than an emergent property nobody has ever measured.
    public var worstCaseTotalDelay: TimeInterval {
        (0..<maxAttempts).reduce(0) { $0 + ceiling(forAttempt: $1) }
    }
}
