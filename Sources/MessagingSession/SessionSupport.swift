import Foundation

/// A resume cursor as it comes back off disk.
///
/// Carries **age**, not an absolute timestamp, because the session runs on a monotonic clock that
/// resets every launch — a timestamp written by a previous process cannot be compared against it.
public struct PersistedCursor: Hashable, Sendable {
    public let sequence: UInt64
    /// How long ago this cursor was last advanced, in seconds, as measured by the app's own
    /// persistence layer. Negative values are treated as zero.
    public let age: TimeInterval

    public init(sequence: UInt64, age: TimeInterval) {
        self.sequence = sequence
        self.age = max(0, age)
    }
}

/// Fan-out of session events to any number of independent subscribers.
///
/// A `final class` behind an `NSLock` rather than an actor, because subscribing must be possible
/// synchronously from a `nonisolated` context: a view model needs to start observing in `init`,
/// without an `await` hop that could let early events slip past it.
final class EventBroadcaster: @unchecked Sendable {
    private let lock = NSLock()
    private var continuations: [UUID: AsyncStream<SessionEvent>.Continuation] = [:]
    private var isFinished = false

    func register(_ continuation: AsyncStream<SessionEvent>.Continuation) -> UUID {
        let token = UUID()
        lock.lock()
        if isFinished {
            lock.unlock()
            continuation.finish()
            return token
        }
        continuations[token] = continuation
        lock.unlock()
        return token
    }

    func deregister(_ token: UUID) {
        lock.lock(); defer { lock.unlock() }
        continuations.removeValue(forKey: token)
    }

    func yield(_ event: SessionEvent) {
        lock.lock()
        let targets = Array(continuations.values)
        lock.unlock()
        // Yielded outside the lock: a subscriber's buffering policy must never be able to stall
        // every other subscriber, or the session itself.
        for continuation in targets { continuation.yield(event) }
    }

    func finishAll() {
        lock.lock()
        let targets = Array(continuations.values)
        continuations.removeAll()
        isFinished = true
        lock.unlock()
        for continuation in targets { continuation.finish() }
    }
}
