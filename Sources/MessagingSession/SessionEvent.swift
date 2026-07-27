import Foundation

/// Everything the session tells the outside world.
///
/// The session exposes an `AsyncStream` of these rather than a delegate or a pile of published
/// properties. One ordered stream means the UI cannot observe a half-applied transition — the
/// state change, the redelivery, and the metric update it caused arrive in the order they
/// happened, not in whatever order N observers happened to fire.
public enum SessionEvent: Hashable, Sendable {
    case stateChanged(from: ConnectionState, to: ConnectionState)
    /// An event arrived that was not legal in the current state. Counted, never fatal.
    case illegalTransition(description: String)

    case messageEnqueued(id: ClientMessageID)
    case messageRejected(id: ClientMessageID, reason: String)
    case messageSent(id: ClientMessageID, attempt: Int)
    case messageDelivered(id: ClientMessageID, attempts: Int)
    case messageDeadLettered(id: ClientMessageID, reason: Outbox.DeadLetterReason)
    /// In-flight messages were moved back to pending after a disconnect. This is the moment
    /// at-least-once delivery is actually earned, so it is worth seeing in a log.
    case redeliveryScheduled(count: Int)

    case messageReceived(InboundMessage)
    case duplicateSuppressed(id: ClientMessageID)
    case staleSuppressed(conversation: ConversationID, sequence: UInt64, highWater: UInt64)
    case gapDetected(conversation: ConversationID, missing: Int)

    case coldStartRequired(reason: ColdStartReason)
    case resumeCompleted(conversations: Int)
    case backoffScheduled(delay: TimeInterval, attempt: Int)
    case parked(reason: String)
}

/// Counters worth exporting to whatever APM the app already uses.
///
/// These are chosen to be *actionable*, not merely available. `illegalTransitions` climbing means
/// a protocol or lifecycle bug. `deadLettered` climbing means users are losing messages.
/// `redelivered` climbing while `acked` stays flat means acks are being lost, which points at the
/// network rather than the client. Each one maps to a different on-call decision.
public struct SessionMetrics: Hashable, Sendable {
    public var connectAttempts = 0
    public var handshakes = 0
    public var resumes = 0
    public var coldStarts = 0
    public var illegalTransitions = 0

    public var enqueued = 0
    public var rejected = 0
    public var sent = 0
    public var redelivered = 0
    public var acked = 0
    public var deadLettered = 0

    public var inboundAccepted = 0
    public var inboundDuplicates = 0
    public var inboundStale = 0
    public var gapsDetected = 0

    public init() {}

    /// Fraction of sends that were redeliveries. A useful single number for a dashboard: it
    /// rises with ack loss and with reconnect churn, both of which cost the user latency.
    public var redeliveryRate: Double {
        guard sent > 0 else { return 0 }
        return Double(redelivered) / Double(sent)
    }
}

/// A consistent, `Sendable` view of the session for UI rendering.
///
/// Taken atomically inside the actor, so the UI can never render a state that never existed —
/// for example `state == .active` next to an in-flight list from before the reconnect.
public struct SessionSnapshot: Sendable {
    public let state: ConnectionState
    public let pending: [Outbox.Entry]
    public let inFlight: [Outbox.Entry]
    public let deadLetters: [Outbox.Entry]
    public let inbound: [InboundMessage]
    public let metrics: SessionMetrics
    /// Seconds until the next reconnect attempt, when backing off.
    public let retryIn: TimeInterval?
    public let consecutiveFailures: Int
    public let lastColdStart: ColdStartReason?
}
