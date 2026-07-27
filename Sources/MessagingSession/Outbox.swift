import Foundation

/// The persistent send queue — where at-least-once delivery actually lives.
///
/// ## The problem this solves
///
/// `webSocket.send(frame)` returning without throwing means "the bytes left this process". It
/// does not mean the server processed the message, and it certainly does not mean the message
/// survived the radio dropping two hundred milliseconds later. A chat client that treats the
/// send call as the delivery guarantee will silently lose messages every time a user walks into
/// a lift, and it will lose them *invisibly* — the UI already showed the bubble.
///
/// The outbox inverts that: a message is only removed when the **server acknowledges it by
/// client-generated ID**. Everything else — reconnects, timeouts, app termination — merely
/// moves the message back to pending.
///
/// ## Guarantees
///
/// - **At-least-once delivery.** Nothing leaves the outbox without an ack.
/// - **Per-conversation FIFO, preserved across reconnects.** At most one message per
///   conversation is in flight at a time. This is the cheapest correct way to keep ordering:
///   with two in flight, a redelivery of the first after a lost ack lands *after* the second,
///   and the user sees their own messages out of order.
/// - **Bounded memory.** Capacity is enforced with an explicit, named overflow policy, so the
///   failure mode under a long offline period is a decision someone made, not an OOM.
/// - **Bounded retries.** Messages that exhaust their attempt budget are dead-lettered, not
///   retried forever.
///
/// ## Why this is a `struct` and not an actor
///
/// This type is pure: no I/O, no clock of its own, no concurrency. The `MessageSession` actor
/// owns exactly one instance and is the only thing that mutates it, so isolation is already
/// solved one level up. Keeping the policy synchronous means the entire delivery-semantics
/// test suite runs without `await`, without a transport, and without timing — which is why
/// those tests are exhaustive rather than aspirational.
///
/// ## Complexity note
///
/// Lookups are a linear scan of a bounded array rather than a dictionary index. With `capacity`
/// in the low hundreds this is a handful of pointer comparisons, and it keeps a single source
/// of truth. A parallel id→index dictionary would be O(1) but adds an invariant that must hold
/// across eleven mutating methods; in queue code, that class of desync bug is far more
/// expensive than the scan it saves.
public struct Outbox: Sendable {

    // MARK: Policy

    /// What to do when the outbox is full — an explicit product decision, not an accident.
    public enum OverflowPolicy: String, Hashable, Sendable, CaseIterable {
        /// Refuse the new message and tell the caller. Preserves history; the user sees a
        /// "couldn't send" state on the message they just typed.
        case rejectNewest
        /// Evict the oldest *pending* message to make room. Favours recency — appropriate for
        /// presence/typing traffic, dangerous for user-authored text.
        case dropOldest
    }

    public enum EntryState: String, Hashable, Sendable {
        case pending
        case inFlight
    }

    public struct Entry: Hashable, Sendable, Identifiable {
        public let id: ClientMessageID
        public let conversation: ConversationID
        public let body: String
        public let enqueuedAt: TimeInterval
        public internal(set) var attempts: Int
        public internal(set) var state: EntryState
        public internal(set) var sentAt: TimeInterval?

        init(message: OutboundMessage, now: TimeInterval) {
            self.id = message.id
            self.conversation = message.conversation
            self.body = message.body
            self.enqueuedAt = now
            self.attempts = 0
            self.state = .pending
            self.sentAt = nil
        }
    }

    // MARK: Outcomes

    public enum EnqueueOutcome: Hashable, Sendable {
        case enqueued
        /// The same client-generated ID is already queued. Enqueueing is idempotent, which is
        /// what makes a naive UI retry ("tap to resend") safe.
        case deduplicated
        case rejectedFull
        /// Accepted, but this older message was evicted under `.dropOldest`.
        case enqueuedEvicting(ClientMessageID)
    }

    public enum FailureOutcome: Hashable, Sendable {
        case requeued(attempts: Int)
        case deadLettered(reason: DeadLetterReason)
        /// The ID is not in the outbox — a duplicate or late nack. Ignored, by design.
        case unknown
    }

    public enum DeadLetterReason: String, Hashable, Sendable {
        case attemptsExhausted
        case rejectedByServer
        case evictedByOverflow
    }

    public struct ExpirationResult: Hashable, Sendable {
        public var requeued: [ClientMessageID] = []
        public var deadLettered: [ClientMessageID] = []
        public var isEmpty: Bool { requeued.isEmpty && deadLettered.isEmpty }
    }

    // MARK: State

    private var entries: [Entry] = []
    private(set) public var deadLetters: [Entry] = []

    public let capacity: Int
    public let overflowPolicy: OverflowPolicy
    public let maxAttempts: Int
    public let deadLetterCapacity: Int

    public init(
        capacity: Int,
        overflowPolicy: OverflowPolicy = .rejectNewest,
        maxAttempts: Int = 5,
        deadLetterCapacity: Int = 32
    ) {
        // Clamped, never trapped: these values often arrive from remote config, and a zero
        // capacity shipped by a config typo must degrade to "holds one message", not crash
        // every client in the fleet on launch.
        self.capacity = max(1, capacity)
        self.overflowPolicy = overflowPolicy
        self.maxAttempts = max(1, maxAttempts)
        self.deadLetterCapacity = max(1, deadLetterCapacity)
    }

    // MARK: Introspection

    public var count: Int { entries.count }
    public var isEmpty: Bool { entries.isEmpty }
    public var pending: [Entry] { entries.filter { $0.state == .pending } }
    public var inFlight: [Entry] { entries.filter { $0.state == .inFlight } }
    public var pendingCount: Int { entries.reduce(0) { $0 + ($1.state == .pending ? 1 : 0) } }
    public var inFlightCount: Int { entries.reduce(0) { $0 + ($1.state == .inFlight ? 1 : 0) } }
    public var all: [Entry] { entries }

    public func contains(_ id: ClientMessageID) -> Bool {
        entries.contains { $0.id == id }
    }

    // MARK: Mutation

    public mutating func enqueue(_ message: OutboundMessage, at now: TimeInterval) -> EnqueueOutcome {
        if entries.contains(where: { $0.id == message.id }) { return .deduplicated }

        var evicted: ClientMessageID?
        if entries.count >= capacity {
            switch overflowPolicy {
            case .rejectNewest:
                return .rejectedFull
            case .dropOldest:
                // Only *pending* entries may be evicted. Dropping an in-flight entry would
                // leave the server holding a message the client has forgotten, and a later ack
                // for an unknown ID — the delivery bookkeeping would be permanently wrong.
                guard let index = entries.firstIndex(where: { $0.state == .pending }) else {
                    return .rejectedFull
                }
                let victim = entries.remove(at: index)
                recordDeadLetter(victim, reason: .evictedByOverflow)
                evicted = victim.id
            }
        }

        entries.append(Entry(message: message, now: now))
        if let evicted { return .enqueuedEvicting(evicted) }
        return .enqueued
    }

    /// The next messages eligible to go on the wire.
    ///
    /// Enforces both invariants at once: a global in-flight window (flow control against the
    /// server) and at most one in-flight message per conversation (ordering).
    public func nextSendable(inFlightWindow: Int) -> [Entry] {
        guard inFlightWindow > 0, !entries.isEmpty else { return [] }

        var blockedConversations = Set<ConversationID>()
        var budget = inFlightWindow
        for entry in entries where entry.state == .inFlight {
            blockedConversations.insert(entry.conversation)
            budget -= 1
        }
        guard budget > 0 else { return [] }

        var selected: [Entry] = []
        for entry in entries where entry.state == .pending {
            guard budget > 0 else { break }
            guard !blockedConversations.contains(entry.conversation) else { continue }
            blockedConversations.insert(entry.conversation)
            selected.append(entry)
            budget -= 1
        }
        return selected
    }

    @discardableResult
    public mutating func markInFlight(_ id: ClientMessageID, at now: TimeInterval) -> Bool {
        guard let index = entries.firstIndex(where: { $0.id == id }) else { return false }
        guard entries[index].state == .pending else { return false }
        entries[index].state = .inFlight
        entries[index].sentAt = now
        entries[index].attempts += 1
        return true
    }

    /// Removes a message on server ack. Returns `nil` for an unknown ID — a duplicate ack after
    /// a redelivery is normal traffic on a lossy link, not an error worth surfacing.
    public mutating func acknowledge(_ id: ClientMessageID) -> Entry? {
        guard let index = entries.firstIndex(where: { $0.id == id }) else { return nil }
        return entries.remove(at: index)
    }

    /// Handles an explicit server nack.
    public mutating func fail(_ id: ClientMessageID, retryable: Bool) -> FailureOutcome {
        guard let index = entries.firstIndex(where: { $0.id == id }) else { return .unknown }
        if !retryable {
            let entry = entries.remove(at: index)
            recordDeadLetter(entry, reason: .rejectedByServer)
            return .deadLettered(reason: .rejectedByServer)
        }
        if entries[index].attempts >= maxAttempts {
            let entry = entries.remove(at: index)
            recordDeadLetter(entry, reason: .attemptsExhausted)
            return .deadLettered(reason: .attemptsExhausted)
        }
        entries[index].state = .pending
        entries[index].sentAt = nil
        return .requeued(attempts: entries[index].attempts)
    }

    /// Sweeps in-flight messages whose ack never arrived.
    ///
    /// This is the mechanism that turns "the socket said it sent" into a real delivery
    /// guarantee. Without it, a message whose ack is lost sits in `inFlight` forever and also
    /// head-of-line-blocks its conversation.
    public mutating func expireInFlight(
        timeout: TimeInterval,
        now: TimeInterval
    ) -> ExpirationResult {
        guard timeout >= 0 else { return ExpirationResult() }
        var result = ExpirationResult()
        var survivors: [Entry] = []
        survivors.reserveCapacity(entries.count)

        for var entry in entries {
            guard entry.state == .inFlight, let sentAt = entry.sentAt else {
                survivors.append(entry)
                continue
            }
            guard now - sentAt >= timeout else {
                survivors.append(entry)
                continue
            }
            if entry.attempts >= maxAttempts {
                result.deadLettered.append(entry.id)
                recordDeadLetter(entry, reason: .attemptsExhausted)
            } else {
                entry.state = .pending
                entry.sentAt = nil
                result.requeued.append(entry.id)
                survivors.append(entry)
            }
        }
        entries = survivors
        return result
    }

    /// Moves every in-flight message back to pending. Called on every disconnect.
    ///
    /// Skipping this is the single most common way a "reliable" client quietly becomes
    /// at-most-once: the socket dies, the messages it was carrying stay marked in-flight, and
    /// nothing ever sends them again.
    @discardableResult
    public mutating func requeueAllInFlight() -> [ClientMessageID] {
        var moved: [ClientMessageID] = []
        for index in entries.indices where entries[index].state == .inFlight {
            entries[index].state = .pending
            entries[index].sentAt = nil
            moved.append(entries[index].id)
        }
        return moved
    }

    public mutating func clearDeadLetters() { deadLetters.removeAll() }

    private mutating func recordDeadLetter(_ entry: Entry, reason: DeadLetterReason) {
        deadLetters.append(entry)
        // Bounded: a dead-letter list that grows without limit is just a slower memory leak.
        if deadLetters.count > deadLetterCapacity {
            deadLetters.removeFirst(deadLetters.count - deadLetterCapacity)
        }
    }
}
