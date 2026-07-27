import Foundation

// MARK: - Wire protocol

public enum OutboundFrame: Hashable, Sendable {
    case handshake(token: String)
    case resume(cursors: [ConversationID: UInt64])
    case message(id: ClientMessageID, conversation: ConversationID, body: String)
}

public enum InboundFrame: Hashable, Sendable {
    case handshakeAccepted(resumable: Bool)
    case resumeComplete
    case resumeRejected(reason: String)
    case ack(ClientMessageID)
    case nack(ClientMessageID, retryable: Bool, reason: String)
    case message(InboundMessage)
    case closed(SessionFailure)
}

// MARK: - The seam

/// The one place this package touches the network — and it touches it through a protocol.
///
/// The library deliberately does **not** depend on `URLSession`, `Network.framework`, or any
/// concrete socket type. That is not decoration; it buys three specific things:
///
/// 1. **The delivery semantics are testable without a server.** Every ordering, redelivery, and
///    reconnect guarantee in this package is asserted against a fault-injecting fake, in
///    microseconds, deterministically. Testing those paths against a real socket means either a
///    mock server nobody maintains or a flaky suite everyone ignores.
/// 2. **The transport is genuinely swappable.** `URLSessionWebSocketTask` today; a `Network.framework`
///    implementation for finer-grained connection control tomorrow; a long-poll fallback for a
///    hostile corporate proxy. None of that touches the session, the outbox, or the state machine.
/// 3. **The package builds and tests on Linux.** Which is how this repository's CI can run the
///    entire delivery-semantics suite without a Mac in the loop.
///
/// The contract: `open()` returns the inbound stream **for that connection only**. A new
/// connection yields a new stream, and the old one must finish. That one-stream-per-connection
/// rule is what lets the session attribute every inbound frame to a specific connection, which is
/// what its generation guard is built on.
///
/// Note what the contract deliberately does *not* say: `close()` is **not** connection-scoped. It
/// closes whichever connection the transport currently holds, so a caller must never call it to
/// dispose of a connection it has already superseded — by then `close()` would tear down the
/// *live* one. Superseding a connection is done by opening a new one, not by closing the old.
public protocol MessageTransport: Sendable {
    func open() async throws -> AsyncStream<InboundFrame>
    func send(_ frame: OutboundFrame) async throws
    func close() async
}

// MARK: - Fault injection

/// A scripted set of failures. This is how the demo app makes a lossy network happen on demand,
/// and how the test suite reproduces, exactly, the races that are otherwise "sometimes, on the
/// tube, maybe".
public struct FaultPlan: Hashable, Sendable {
    /// The next N `open()` calls throw.
    public var failNextOpens: Int
    /// Every Nth ack is silently dropped (0 disables). The message *was* received — this
    /// simulates the genuinely nasty case where the client must redeliver something the server
    /// already has, and correctness then depends entirely on server-side ID deduplication.
    public var dropAckEveryNth: Int
    /// Kill the socket after this many messages on the current connection.
    public var dropConnectionAfterMessages: Int?
    /// Accept the handshake but refuse the subsequent resume request, forcing a cold start after
    /// the client has already asked to resume.
    public var rejectResume: Bool
    /// Decline resumability at handshake time, so the client never even sends a resume request.
    /// A different code path from `rejectResume`, and a different thing for the client to handle.
    public var declineResumeAtHandshake: Bool
    /// Messages the server will permanently reject (moderation, unknown conversation, …).
    public var permanentlyRejectedIDs: Set<ClientMessageID>
    /// Skip a sequence number every Nth broadcast (0 disables) to simulate a lost broadcast the
    /// client must detect as a gap.
    public var skipSequenceEveryNth: Int

    public init(
        failNextOpens: Int = 0,
        dropAckEveryNth: Int = 0,
        dropConnectionAfterMessages: Int? = nil,
        rejectResume: Bool = false,
        declineResumeAtHandshake: Bool = false,
        permanentlyRejectedIDs: Set<ClientMessageID> = [],
        skipSequenceEveryNth: Int = 0
    ) {
        self.failNextOpens = max(0, failNextOpens)
        self.dropAckEveryNth = max(0, dropAckEveryNth)
        self.dropConnectionAfterMessages = dropConnectionAfterMessages.map { max(0, $0) }
        self.rejectResume = rejectResume
        self.declineResumeAtHandshake = declineResumeAtHandshake
        self.permanentlyRejectedIDs = permanentlyRejectedIDs
        self.skipSequenceEveryNth = max(0, skipSequenceEveryNth)
    }

    public static let perfect = FaultPlan()
}

// MARK: - In-memory transport + simulated server

/// A fault-injectable transport with a small but honest server on the other side of it.
///
/// The simulated server is not a stub that echoes bytes. It models the two server behaviours the
/// client's correctness actually depends on:
///
/// - **Idempotent receipt by client-generated ID.** A redelivered message is acknowledged but
///   *not* re-broadcast. This is the payoff for minting IDs on the client: at-least-once on the
///   wire becomes exactly-once in the user's thread.
/// - **A per-conversation sequence counter with a replayable history.** Which is what makes
///   resume, gap detection, and the cold-start fork demonstrable rather than theoretical.
public actor InMemoryTransport: MessageTransport {

    public struct ServerStats: Hashable, Sendable {
        public var accepted = 0
        public var duplicatesSuppressed = 0
        public var acksDropped = 0
        public var connectionsOpened = 0
        public var connectionsRefused = 0
    }

    private var continuation: AsyncStream<InboundFrame>.Continuation?
    private var faults: FaultPlan
    private var sequences: [ConversationID: UInt64] = [:]
    private var history: [InboundMessage] = []
    private var seenClientIDs: Set<ClientMessageID> = []
    private var hasPriorSession = false
    private var messagesThisConnection = 0
    private var ackCounter = 0
    private var broadcastCounter = 0
    private let historyLimit: Int
    private(set) public var stats = ServerStats()

    public init(faults: FaultPlan = .perfect, historyLimit: Int = 500) {
        self.faults = faults
        self.historyLimit = max(1, historyLimit)
    }

    public func configure(_ faults: FaultPlan) { self.faults = faults }
    public func currentFaults() -> FaultPlan { faults }

    // MARK: MessageTransport

    public func open() async throws -> AsyncStream<InboundFrame> {
        if faults.failNextOpens > 0 {
            faults.failNextOpens -= 1
            stats.connectionsRefused += 1
            throw SessionFailure.transportUnavailable("simulated dial failure")
        }
        continuation?.finish()
        messagesThisConnection = 0
        stats.connectionsOpened += 1
        let (stream, continuation) = AsyncStream<InboundFrame>.makeStream(
            bufferingPolicy: .bufferingNewest(256)
        )
        self.continuation = continuation
        return stream
    }

    public func send(_ frame: OutboundFrame) async throws {
        guard let continuation else {
            throw SessionFailure.transportUnavailable("send on a closed socket")
        }
        switch frame {
        case .handshake:
            let resumable = hasPriorSession && !faults.declineResumeAtHandshake
            hasPriorSession = true
            continuation.yield(.handshakeAccepted(resumable: resumable))

        case let .resume(cursors):
            if faults.rejectResume {
                continuation.yield(.resumeRejected(reason: "retention window exceeded"))
                return
            }
            for message in history where message.sequence > (cursors[message.conversation] ?? 0) {
                continuation.yield(.message(message))
            }
            continuation.yield(.resumeComplete)

        case let .message(id, conversation, body):
            messagesThisConnection += 1
            if let limit = faults.dropConnectionAfterMessages, messagesThisConnection > limit {
                continuation.yield(.closed(.transportUnavailable("simulated mid-send drop")))
                continuation.finish()
                self.continuation = nil
                return
            }
            if faults.permanentlyRejectedIDs.contains(id) {
                continuation.yield(.nack(id, retryable: false, reason: "rejected by server policy"))
                return
            }
            if seenClientIDs.contains(id) {
                // Idempotent receipt: already stored, so acknowledge but do not re-broadcast.
                stats.duplicatesSuppressed += 1
            } else {
                seenClientIDs.insert(id)
                stats.accepted += 1
                broadcastCounter += 1
                var next = (sequences[conversation] ?? 0) + 1
                if faults.skipSequenceEveryNth > 0,
                   broadcastCounter % faults.skipSequenceEveryNth == 0 {
                    next += 1  // simulate a broadcast the client never receives
                }
                sequences[conversation] = next
                let echo = InboundMessage(
                    id: id, conversation: conversation, sequence: next, body: body, isEcho: true
                )
                appendHistory(echo)
                continuation.yield(.message(echo))
            }
            ackCounter += 1
            if faults.dropAckEveryNth > 0, ackCounter % faults.dropAckEveryNth == 0 {
                stats.acksDropped += 1
                return
            }
            continuation.yield(.ack(id))
        }
    }

    public func close() async {
        continuation?.finish()
        continuation = nil
    }

    // MARK: Test/demo affordances

    /// Kills the current connection from the server side.
    public func injectDisconnect(_ failure: SessionFailure = .transportUnavailable("server closed")) {
        continuation?.yield(.closed(failure))
        continuation?.finish()
        continuation = nil
    }

    /// Re-yields the buffered history on the live connection.
    ///
    /// Models the server behaviour that makes the second dedup layer necessary: after a resume a
    /// server commonly replays from a slightly stale position and re-sends messages the client
    /// already has — including the client's own, whose ids may have long since aged out of a
    /// bounded id window.
    public func replayHistory() {
        guard let continuation else { return }
        for message in history { continuation.yield(.message(message)) }
    }

    /// Delivers a message that did not originate from this client.
    public func deliverFromPeer(conversation: ConversationID, body: String, author: String) {
        guard let continuation else { return }
        let next = (sequences[conversation] ?? 0) + 1
        sequences[conversation] = next
        let message = InboundMessage(
            id: .generate(), conversation: conversation, sequence: next,
            body: "\(author): \(body)", isEcho: false
        )
        appendHistory(message)
        continuation.yield(.message(message))
    }

    private func appendHistory(_ message: InboundMessage) {
        history.append(message)
        if history.count > historyLimit {
            history.removeFirst(history.count - historyLimit)
        }
    }
}
