import Foundation

// MARK: - States

/// The connection lifecycle, as an explicit closed set.
///
/// Most real chat clients grow this implicitly out of a handful of booleans
/// (`isConnected`, `isAuthenticating`, `shouldReconnect`) and then spend years fixing the
/// states those booleans can express but nobody intended — `isConnected && isAuthenticating`,
/// or `!isConnected && !shouldReconnect` after a backgrounding race. Making the state an enum
/// and the transitions a total function deletes that entire bug class by construction.
public enum ConnectionState: String, Hashable, Sendable, CaseIterable {
    /// Never started, or explicitly stopped. No socket, no retries.
    case idle
    /// Dialing the transport.
    case connecting
    /// Socket open, credentials in flight.
    case authenticating
    /// Authenticated, replaying the gap from our resume cursors. Sends are held.
    case resuming
    /// Steady state. The only state in which the outbox may drain.
    case active
    /// Waiting out a retry delay.
    case backingOff
    /// Retry budget exhausted or a deterministic failure was hit. Requires an explicit
    /// `revive()` — the session will never quietly retry its way out of this.
    case parked

    /// Whether the outbox is permitted to put messages on the wire in this state.
    public var permitsSending: Bool { self == .active }

    /// Whether a socket may exist in this state (used to decide teardown).
    public var holdsTransport: Bool {
        switch self {
        case .connecting, .authenticating, .resuming, .active: return true
        case .idle, .backingOff, .parked: return false
        }
    }
}

// MARK: - Events

/// Everything that can move the connection. Note that these are *facts that happened*, not
/// commands — the machine's job is to decide what to do about them.
public enum ConnectionEvent: Hashable, Sendable {
    case start
    case stop
    case revive
    case transportOpened
    case handshakeAccepted(resumable: Bool)
    case resumeFinished
    case failed(SessionFailure)
    /// The retry budget ran out. Distinct from `.failed` because the *failure* was retryable —
    /// what ran out was patience, and that distinction matters when reading a bug report.
    case retryBudgetExhausted(SessionFailure)
    case backoffElapsed
}

// MARK: - Effects

/// What the caller must *do* as a result of a transition.
///
/// The machine performs no I/O. It returns effects as values, which is why the entire
/// connection policy — including the ordering of teardown vs. requeue vs. backoff — is
/// testable with plain synchronous assertions and no transport at all.
public enum SessionEffect: Hashable, Sendable {
    case openTransport
    case sendHandshake
    case sendResume
    /// Entered `active`: drain the outbox.
    case drainOutbox
    /// Move every in-flight message back to pending. Must happen before a reconnect, or
    /// at-least-once delivery silently degrades into at-most-once.
    case requeueInFlight
    case closeTransport
    case scheduleBackoff
    case park
}

// MARK: - Outcome

public struct TransitionOutcome: Hashable, Sendable {
    public let from: ConnectionState
    public let to: ConnectionState
    public let effects: [SessionEffect]
    /// True when the event was not legal in the current state.
    public let wasIgnored: Bool
    public let ignoredReason: String?

    public var didChangeState: Bool { from != to }
}

// MARK: - Machine

/// A total, side-effect-free transition function over `(state, event)`.
///
/// **Illegal transitions are data, not crashes.** A `preconditionFailure` here would be the
/// wrong call: the events come off a network socket, and a peer — or a race between a
/// backgrounding app and an in-flight close — can and will deliver a frame that makes no sense
/// for the current state. The machine records those, the session counts them, and the count is
/// exported as a metric. An `illegalTransitions` counter that starts climbing in production is
/// one of the highest-signal alerts a realtime client can have.
public struct ConnectionStateMachine: Hashable, Sendable {
    public private(set) var state: ConnectionState

    public init(state: ConnectionState = .idle) {
        self.state = state
    }

    @discardableResult
    public mutating func handle(_ event: ConnectionEvent) -> TransitionOutcome {
        let from = state

        // `stop` is legal from everywhere: the user backgrounding the app or logging out
        // outranks whatever the connection was doing.
        if case .stop = event {
            state = .idle
            var effects: [SessionEffect] = []
            if from.holdsTransport { effects.append(.closeTransport) }
            effects.append(.requeueInFlight)
            return TransitionOutcome(from: from, to: .idle, effects: effects,
                                     wasIgnored: false, ignoredReason: nil)
        }

        switch (from, event) {

        case (.idle, .start),
             (.parked, .start):
            return move(to: .connecting, effects: [.openTransport], from: from)

        case (.parked, .revive):
            return move(to: .connecting, effects: [.openTransport], from: from)

        case (.backingOff, .backoffElapsed):
            return move(to: .connecting, effects: [.openTransport], from: from)

        case (.connecting, .transportOpened):
            return move(to: .authenticating, effects: [.sendHandshake], from: from)

        case let (.authenticating, .handshakeAccepted(resumable)):
            // The server tells us whether it can still replay from our cursors. If it cannot,
            // we skip `resuming` entirely and go straight to `active` as a cold start — the
            // caller is responsible for refetching history out-of-band.
            return resumable
                ? move(to: .resuming, effects: [.sendResume], from: from)
                : move(to: .active, effects: [.drainOutbox], from: from)

        case (.resuming, .resumeFinished):
            return move(to: .active, effects: [.drainOutbox], from: from)

        case let (.connecting, .failed(failure)),
             let (.authenticating, .failed(failure)),
             let (.resuming, .failed(failure)),
             let (.active, .failed(failure)),
             let (.backingOff, .failed(failure)):
            // Ordering matters and is asserted in the tests: tear the socket down first, then
            // recover the in-flight messages, and only then arm the retry. Arming the retry
            // before requeueing would let a fast reconnect drain an outbox that is still
            // missing the messages the dead socket was holding.
            if failure.isRetryable {
                return move(to: .backingOff,
                            effects: [.closeTransport, .requeueInFlight, .scheduleBackoff],
                            from: from)
            } else {
                return move(to: .parked,
                            effects: [.closeTransport, .requeueInFlight, .park],
                            from: from)
            }

        case (.connecting, .retryBudgetExhausted),
             (.authenticating, .retryBudgetExhausted),
             (.resuming, .retryBudgetExhausted),
             (.active, .retryBudgetExhausted),
             (.backingOff, .retryBudgetExhausted):
            return move(to: .parked,
                        effects: [.closeTransport, .requeueInFlight, .park],
                        from: from)

        default:
            return TransitionOutcome(
                from: from, to: from, effects: [],
                wasIgnored: true,
                ignoredReason: "\(event) is not legal in state .\(from.rawValue)"
            )
        }
    }

    private mutating func move(
        to next: ConnectionState,
        effects: [SessionEffect],
        from: ConnectionState
    ) -> TransitionOutcome {
        state = next
        return TransitionOutcome(from: from, to: next, effects: effects,
                                 wasIgnored: false, ignoredReason: nil)
    }
}
