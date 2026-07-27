import Foundation

// MARK: - Identity

/// A conversation (channel / room / thread) the session multiplexes over one socket.
///
/// Ordering and resume state are tracked **per conversation**, not per socket: a single
/// slow conversation must not head-of-line-block every other conversation on the wire.
public struct ConversationID: Hashable, Sendable, Comparable, CustomStringConvertible {
    public let rawValue: String
    public init(_ rawValue: String) { self.rawValue = rawValue }
    public var description: String { rawValue }
    public static func < (lhs: ConversationID, rhs: ConversationID) -> Bool {
        lhs.rawValue < rhs.rawValue
    }
}

/// A **client-generated** message identifier.
///
/// This is the single most important design decision in the whole delivery path. The client,
/// not the server, mints the ID at compose time, which is what makes the send path idempotent:
/// a redelivery after a lost ack carries the same ID, so the server can recognise it as a
/// duplicate instead of double-posting. Server-assigned IDs cannot do this — by the time the
/// server has assigned one, the write has already happened.
public struct ClientMessageID: Hashable, Sendable, CustomStringConvertible {
    public let rawValue: String
    public init(_ rawValue: String) { self.rawValue = rawValue }
    public static func generate() -> ClientMessageID { ClientMessageID(UUID().uuidString) }
    public var description: String { rawValue }
    /// Short form for logs and demo UI.
    public var shortDescription: String { String(rawValue.prefix(8)) }
}

/// A message the client is trying to deliver.
public struct OutboundMessage: Hashable, Sendable {
    public let id: ClientMessageID
    public let conversation: ConversationID
    public let body: String

    public init(id: ClientMessageID = .generate(), conversation: ConversationID, body: String) {
        self.id = id
        self.conversation = conversation
        self.body = body
    }
}

/// A message the client received.
///
/// `sequence` is the server's per-conversation monotonic counter. It is the only thing that
/// makes gap detection and resume possible — arrival order over a reconnecting socket is not
/// a usable ordering signal.
public struct InboundMessage: Hashable, Sendable, Identifiable {
    public let id: ClientMessageID
    public let conversation: ConversationID
    public let sequence: UInt64
    public let body: String
    public let isEcho: Bool

    public init(
        id: ClientMessageID,
        conversation: ConversationID,
        sequence: UInt64,
        body: String,
        isEcho: Bool = false
    ) {
        self.id = id
        self.conversation = conversation
        self.sequence = sequence
        self.body = body
        self.isEcho = isEcho
    }
}
