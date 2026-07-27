import Foundation

/// The failure taxonomy the whole retry policy is derived from.
///
/// The classification lives here, once, as data — not scattered across `catch` blocks as
/// ad-hoc `if error is X` checks. Every retry decision in the session reduces to
/// `failure.isRetryable`, which means the retry policy is reviewable in one place and
/// testable without a network.
///
/// Note on which cases this package constructs itself: the session raises `.transportUnavailable`
/// and `.timedOut` (the handshake watchdog). The rest — `.serverBusy`, `.handshakeRejected`,
/// `.protocolViolation`, `.resumeWindowExpired` — are the vocabulary a *real* transport throws;
/// they are declared here so that the retry policy for them is decided once, in this file, rather
/// than improvised inside whichever `catch` block first encounters them.
///
/// Getting this wrong is the classic production incident: retrying a deterministic failure
/// (a rejected auth token, a malformed frame) forever, at full connection cost, across every
/// device at once.
public enum SessionFailure: Error, Hashable, Sendable, CustomStringConvertible {
    /// The socket could not be established or was dropped by the network. Environmental.
    case transportUnavailable(String)
    /// A response the client was waiting for never arrived. Environmental.
    case timedOut
    /// The server explicitly asked us to back off. Environmental, with a server-supplied hint.
    case serverBusy(retryAfter: TimeInterval)
    /// Credentials were rejected. Deterministic — retrying with the same token cannot succeed.
    case handshakeRejected(String)
    /// The peer sent something we cannot interpret. Deterministic, and a bug signal.
    case protocolViolation(String)
    /// The server can no longer replay from our cursor. Recoverable, but only via cold start.
    case resumeWindowExpired

    /// Whether reconnecting *with the same inputs* could plausibly succeed.
    public var isRetryable: Bool {
        switch self {
        case .transportUnavailable, .timedOut, .serverBusy, .resumeWindowExpired:
            return true
        case .handshakeRejected, .protocolViolation:
            return false
        }
    }

    /// A server-supplied minimum delay, if the failure carried one. Honoured as a floor on top
    /// of the client's own backoff — the server knows things the client does not.
    public var serverRequestedDelay: TimeInterval? {
        if case let .serverBusy(retryAfter) = self { return max(0, retryAfter) }
        return nil
    }

    public var description: String {
        switch self {
        case let .transportUnavailable(reason): return "transportUnavailable(\(reason))"
        case .timedOut: return "timedOut"
        case let .serverBusy(retryAfter): return "serverBusy(retryAfter: \(retryAfter)s)"
        case let .handshakeRejected(reason): return "handshakeRejected(\(reason))"
        case let .protocolViolation(reason): return "protocolViolation(\(reason))"
        case .resumeWindowExpired: return "resumeWindowExpired"
        }
    }
}
