import Foundation

public enum ColdStartReason: Hashable, Sendable, CustomStringConvertible {
    case noCursors
    case allCursorsExpired(oldestAge: TimeInterval)
    /// The server offered resumability, the client asked, and the server then refused.
    case serverRejectedResume(String)
    /// The server never offered resumability at all, so no resume request was ever sent.
    case serverDeclinedAtHandshake

    public var description: String {
        switch self {
        case .noCursors: return "no cursors (first launch or cleared state)"
        case let .allCursorsExpired(age):
            return String(format: "all cursors older than the resume window (oldest %.0fs)", age)
        case let .serverRejectedResume(reason): return "server rejected resume: \(reason)"
        case .serverDeclinedAtHandshake: return "server declined resumability at handshake"
        }
    }
}

public enum ResumeDecision: Hashable, Sendable {
    case resume(cursors: [ConversationID: UInt64])
    case coldStart(reason: ColdStartReason)
}

/// Per-conversation replay cursors, and the decision of whether reconnecting can resume at all.
///
/// ## The design fork this encodes
///
/// Reconnecting is not one path, it is two, and conflating them is how clients end up showing
/// users a permanently truncated history:
///
/// - **Resume** — the server can still replay from our cursor. Cheap, and the user sees an
///   unbroken thread.
/// - **Cold start** — the server's retention window has moved past our cursor, or we have no
///   cursor at all. The gap is unbounded and cannot be streamed; the app must refetch history
///   through its normal paginated API and the socket only carries what happens from now on.
///
/// A client that always attempts resume will silently drop everything in the gap. A client that
/// always cold-starts burns bandwidth and flickers the UI on every subway reconnect. The choice
/// has to be explicit, and it has to be made from data the client actually has: cursor age.
///
/// ## Per-conversation expiry, not per-session
///
/// A single dormant conversation with an ancient cursor must not force a full cold start on
/// the twenty active ones. Fresh cursors are resumed; expired ones are reported separately so
/// the app can refetch just those threads.
public struct ResumeLedger: Hashable, Sendable {

    public struct Cursor: Hashable, Sendable {
        public let sequence: UInt64
        public let updatedAt: TimeInterval
    }

    private var cursors: [ConversationID: Cursor] = [:]

    public init() {}

    public var isEmpty: Bool { cursors.isEmpty }
    public var count: Int { cursors.count }

    public func cursor(for conversation: ConversationID) -> Cursor? { cursors[conversation] }

    /// Records progress. Sequences never move backwards — a late-arriving lower sequence must
    /// not rewind the cursor and cause the server to replay messages the user already read.
    public mutating func record(
        conversation: ConversationID,
        sequence: UInt64,
        at now: TimeInterval
    ) {
        if let existing = cursors[conversation], existing.sequence >= sequence { return }
        cursors[conversation] = Cursor(sequence: sequence, updatedAt: now)
    }

    public func highWaterMarks() -> [ConversationID: UInt64] {
        cursors.mapValues(\.sequence)
    }

    /// Conversations whose cursors are too old for the server to replay from.
    public func expiredConversations(
        now: TimeInterval,
        maxResumeAge: TimeInterval
    ) -> [ConversationID] {
        // A negative window means "resume is disabled" — every cursor is expired. Handling this
        // in one shared predicate is deliberate: an earlier revision clamped the window here but
        // not in `decide`, so a negative value made this method report everything expired while
        // `decide` still returned `.resume`. Two entry points disagreeing about the same
        // question is exactly the kind of split-brain that produces "sometimes history vanishes"
        // bug reports nobody can reproduce.
        guard maxResumeAge >= 0 else { return cursors.keys.sorted() }
        return cursors
            .filter { now - $0.value.updatedAt > maxResumeAge }
            .keys
            .sorted()
    }

    /// Shared freshness predicate — the single source of truth for "can the server still
    /// replay from this cursor".
    private func isFresh(_ cursor: Cursor, now: TimeInterval, maxResumeAge: TimeInterval) -> Bool {
        guard maxResumeAge >= 0 else { return false }
        return now - cursor.updatedAt <= maxResumeAge
    }

    public func decide(now: TimeInterval, maxResumeAge: TimeInterval) -> ResumeDecision {
        guard !cursors.isEmpty else { return .coldStart(reason: .noCursors) }

        let fresh = cursors.filter { isFresh($0.value, now: now, maxResumeAge: maxResumeAge) }
        guard !fresh.isEmpty else {
            // `cursors` is non-empty here, so `map`/`max()` is guaranteed to produce a value;
            // the `?? 0` is a total-function fallback, not a load-bearing default.
            let oldestAge = cursors.values.map { now - $0.updatedAt }.max() ?? 0
            return .coldStart(reason: .allCursorsExpired(oldestAge: oldestAge))
        }
        return .resume(cursors: fresh.mapValues(\.sequence))
    }

    /// Drops cursors for conversations the app has decided to refetch from scratch.
    public mutating func forget(_ conversations: [ConversationID]) {
        for conversation in conversations { cursors.removeValue(forKey: conversation) }
    }
}
