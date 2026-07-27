import Foundation

/// Every tuning knob in the session, validated once at the boundary.
///
/// Each field is clamped in `init` rather than precondition-checked. These values are exactly
/// the kind that arrive from a remote config service, and the correct response to
/// `inFlightWindow: 0` shipped by a typo is a client that sends one message at a time — not a
/// fleet-wide launch crash that requires an App Store release to undo.
public struct SessionConfiguration: Hashable, Sendable {
    /// Maximum messages held in the outbox.
    public let outboxCapacity: Int
    public let overflowPolicy: Outbox.OverflowPolicy
    /// Maximum messages on the wire awaiting acknowledgement, across all conversations.
    public let inFlightWindow: Int
    /// How long to wait for an ack before assuming it was lost and redelivering.
    public let ackTimeout: TimeInterval
    /// How long the session may sit in `.connecting`, `.authenticating` or `.resuming` before it
    /// declares the connection hung.
    ///
    /// Without this, a half-open socket — the single most characteristic realtime failure, where
    /// the TCP connection is alive but the peer will never answer — parks the session in a
    /// send-blocked state forever, with no event, no metric and no recovery path. Backoff cannot
    /// help: backoff only runs after something has *failed*, and a hung server never fails.
    public let handshakeTimeout: TimeInterval
    /// Delivery attempts per message before it is dead-lettered.
    public let maxSendAttempts: Int
    public let deadLetterCapacity: Int
    /// Size of the exact-ID replay-suppression window.
    public let dedupCapacity: Int
    /// How old a resume cursor may be before the server is assumed to have dropped that history.
    public let maxResumeAge: TimeInterval
    public let backoff: BackoffPolicy
    /// How many received messages the session retains for UI display.
    public let inboundHistoryLimit: Int

    public init(
        outboxCapacity: Int = 200,
        overflowPolicy: Outbox.OverflowPolicy = .rejectNewest,
        inFlightWindow: Int = 4,
        ackTimeout: TimeInterval = 5,
        handshakeTimeout: TimeInterval = 10,
        maxSendAttempts: Int = 5,
        deadLetterCapacity: Int = 32,
        dedupCapacity: Int = 512,
        maxResumeAge: TimeInterval = 300,
        backoff: BackoffPolicy = BackoffPolicy(),
        inboundHistoryLimit: Int = 200
    ) {
        self.outboxCapacity = max(1, outboxCapacity)
        self.overflowPolicy = overflowPolicy
        // The window can never exceed the queue it draws from.
        self.inFlightWindow = min(max(1, inFlightWindow), max(1, outboxCapacity))
        self.ackTimeout = max(0.05, ackTimeout)
        self.handshakeTimeout = max(0.05, handshakeTimeout)
        self.maxSendAttempts = max(1, maxSendAttempts)
        self.deadLetterCapacity = max(1, deadLetterCapacity)
        self.dedupCapacity = max(1, dedupCapacity)
        self.maxResumeAge = max(0, maxResumeAge)
        self.backoff = backoff
        self.inboundHistoryLimit = max(1, inboundHistoryLimit)
    }

    public static let `default` = SessionConfiguration()

    /// Tighter timings so a human watching the demo can see redelivery and backoff happen.
    public static let demo = SessionConfiguration(
        outboxCapacity: 40,
        overflowPolicy: .rejectNewest,
        inFlightWindow: 3,
        ackTimeout: 1.5,
        handshakeTimeout: 5,
        maxSendAttempts: 4,
        deadLetterCapacity: 16,
        dedupCapacity: 128,
        maxResumeAge: 120,
        backoff: BackoffPolicy(base: 0.4, multiplier: 2, cap: 6, maxAttempts: 6),
        inboundHistoryLimit: 80
    )
}
