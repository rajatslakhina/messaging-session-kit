import XCTest
@testable import MessagingSession

// MARK: - Fixtures

private let alpha = ConversationID("alpha")
private let beta = ConversationID("beta")

private func msg(_ id: String, _ conversation: ConversationID = alpha, _ body: String = "hi") -> OutboundMessage {
    OutboundMessage(id: ClientMessageID(id), conversation: conversation, body: body)
}

private func inbound(
    _ id: String,
    _ conversation: ConversationID = alpha,
    _ sequence: UInt64
) -> InboundMessage {
    InboundMessage(id: ClientMessageID(id), conversation: conversation, sequence: sequence, body: "b")
}

// MARK: - Connection state machine

final class ConnectionStateMachineTests: XCTestCase {

    func testHappyPathReachesActiveViaResume() {
        var machine = ConnectionStateMachine()
        XCTAssertEqual(machine.handle(.start).to, .connecting)
        XCTAssertEqual(machine.handle(.transportOpened).to, .authenticating)
        XCTAssertEqual(machine.handle(.handshakeAccepted(resumable: true)).to, .resuming)
        XCTAssertEqual(machine.handle(.resumeFinished).to, .active)
        XCTAssertTrue(machine.state.permitsSending)
    }

    func testNonResumableHandshakeSkipsResumingAndColdStarts() {
        var machine = ConnectionStateMachine()
        machine.handle(.start)
        machine.handle(.transportOpened)
        let outcome = machine.handle(.handshakeAccepted(resumable: false))
        XCTAssertEqual(outcome.to, .active)
        XCTAssertEqual(outcome.effects, [.drainOutbox])
    }

    /// The ordering assertion that matters: the socket must be gone and the in-flight messages
    /// recovered *before* a retry is armed. Arming first lets a fast reconnect drain an outbox
    /// that is still missing everything the dead socket was carrying.
    func testRetryableFailureTearsDownAndRequeuesBeforeSchedulingBackoff() {
        var machine = ConnectionStateMachine(state: .active)
        let outcome = machine.handle(.failed(.transportUnavailable("radio")))
        XCTAssertEqual(outcome.to, .backingOff)
        XCTAssertEqual(outcome.effects, [.closeTransport, .requeueInFlight, .scheduleBackoff])
    }

    func testNonRetryableFailureParksInsteadOfLooping() {
        var machine = ConnectionStateMachine(state: .authenticating)
        let outcome = machine.handle(.failed(.handshakeRejected("bad token")))
        XCTAssertEqual(outcome.to, .parked)
        XCTAssertEqual(outcome.effects, [.closeTransport, .requeueInFlight, .park])
    }

    func testRetryBudgetExhaustedParksFromEveryLiveState() {
        for state in [ConnectionState.connecting, .authenticating, .resuming, .active, .backingOff] {
            var machine = ConnectionStateMachine(state: state)
            let outcome = machine.handle(.retryBudgetExhausted(.timedOut))
            XCTAssertEqual(outcome.to, .parked, "from .\(state.rawValue)")
            XCTAssertFalse(outcome.wasIgnored)
        }
    }

    func testParkedIgnoresBackoffButAcceptsRevive() {
        var machine = ConnectionStateMachine(state: .parked)
        let ignored = machine.handle(.backoffElapsed)
        XCTAssertTrue(ignored.wasIgnored)
        XCTAssertEqual(machine.state, .parked, "an ignored event must not move the machine")
        XCTAssertEqual(machine.handle(.revive).to, .connecting)
    }

    /// Sweeps the ENTIRE (state, event) matrix and pins down exactly which pairs are legal.
    ///
    /// The expected set is written out longhand on purpose. A test that merely counts how many
    /// pairs were ignored still passes when a regression quietly makes an illegal pair legal —
    /// which, in a machine whose whole value proposition is that its transitions are total and
    /// reviewable, is the one regression that matters.
    func testTheFullTransitionMatrixIsExactlyAsSpecified() {
        let events: [ConnectionEvent] = [
            .start, .revive, .transportOpened, .handshakeAccepted(resumable: true),
            .handshakeAccepted(resumable: false), .resumeFinished,
            .failed(.timedOut), .retryBudgetExhausted(.timedOut), .backoffElapsed
        ]

        var expectedLegal: Set<String> = [
            "idle+start", "parked+start", "parked+revive",
            "backingOff+backoffElapsed",
            "connecting+transportOpened",
            "authenticating+handshakeAccepted(resumable: true)",
            "authenticating+handshakeAccepted(resumable: false)",
            "resuming+resumeFinished"
        ]
        for state in ["connecting", "authenticating", "resuming", "active", "backingOff"] {
            expectedLegal.insert("\(state)+failed(timedOut)")
            expectedLegal.insert("\(state)+retryBudgetExhausted(timedOut)")
        }

        var observedLegal: Set<String> = []
        for state in ConnectionState.allCases {
            for event in events {
                var machine = ConnectionStateMachine(state: state)
                let outcome = machine.handle(event)
                let key = "\(state.rawValue)+\(event)"
                if outcome.wasIgnored {
                    // An ignored event must leave the machine completely untouched.
                    XCTAssertEqual(machine.state, state, "\(key) moved the machine")
                    XCTAssertTrue(outcome.effects.isEmpty, "\(key) produced effects")
                    XCTAssertNotNil(outcome.ignoredReason, "\(key) gave no reason")
                } else {
                    observedLegal.insert(key)
                }
            }
        }

        // The real assertion: the legal set is exactly this and nothing else. 63 pairs total,
        // 18 legal, so 45 are illegal and were each checked above to be ignored, never fatal.
        XCTAssertEqual(observedLegal, expectedLegal)
        XCTAssertEqual(observedLegal.count, 18)
    }

    func testStopIsLegalFromEveryStateAndAlwaysRecoversInFlight() {
        for state in ConnectionState.allCases {
            var machine = ConnectionStateMachine(state: state)
            let outcome = machine.handle(.stop)
            XCTAssertEqual(outcome.to, .idle, "from .\(state.rawValue)")
            XCTAssertFalse(outcome.wasIgnored)
            XCTAssertTrue(outcome.effects.contains(.requeueInFlight))
            XCTAssertEqual(outcome.effects.contains(.closeTransport), state.holdsTransport)
        }
    }

    func testOnlyActivePermitsSending() {
        for state in ConnectionState.allCases {
            XCTAssertEqual(state.permitsSending, state == .active)
        }
    }
}

// MARK: - Backoff

final class BackoffPolicyTests: XCTestCase {

    func testDegenerateParametersAreClampedNotTrapped() {
        let policy = BackoffPolicy(base: -5, multiplier: 0.1, cap: -100, maxAttempts: 0)
        XCTAssertGreaterThan(policy.base, 0)
        XCTAssertGreaterThanOrEqual(policy.multiplier, 1)
        XCTAssertGreaterThanOrEqual(policy.cap, policy.base)
        XCTAssertEqual(policy.maxAttempts, 1)
        XCTAssertNotNil(policy.delay(forAttempt: 0, jitter: FixedFractionJitter(1)))
    }

    /// `pow(2, 10_000)` is `+inf`, and an infinite delay becomes a NaN deadline downstream.
    func testAbsurdAttemptCountStaysFiniteAndCapped() {
        let policy = BackoffPolicy(base: 1, multiplier: 2, cap: 30, maxAttempts: 1_000_000)
        for attempt in [64, 1_000, 10_000, Int.max / 2] {
            let ceiling = policy.ceiling(forAttempt: attempt)
            XCTAssertTrue(ceiling.isFinite, "attempt \(attempt) produced a non-finite ceiling")
            XCTAssertLessThanOrEqual(ceiling, 30)
        }
    }

    func testNegativeAttemptIsRejectedRatherThanIndexingBackwards() {
        let policy = BackoffPolicy()
        XCTAssertNil(policy.delay(forAttempt: -1, jitter: RandomJitter()))
        XCTAssertNil(policy.delay(forAttempt: Int.min, jitter: RandomJitter()))
    }

    func testBudgetExhaustionReturnsNil() {
        let policy = BackoffPolicy(base: 0.5, multiplier: 2, cap: 10, maxAttempts: 3)
        XCTAssertNotNil(policy.delay(forAttempt: 2, jitter: FixedFractionJitter(1)))
        XCTAssertNil(policy.delay(forAttempt: 3, jitter: FixedFractionJitter(1)))
    }

    func testFullJitterStaysWithinTheWindowAcrossManyDraws() {
        let policy = BackoffPolicy(base: 1, multiplier: 2, cap: 8, maxAttempts: 10)
        for attempt in 0..<10 {
            let ceiling = policy.ceiling(forAttempt: attempt)
            for _ in 0..<200 {
                let delay = policy.delay(forAttempt: attempt, jitter: RandomJitter())
                XCTAssertNotNil(delay)
                // `delay` is non-nil for attempt < maxAttempts (10) by construction above.
                XCTAssertGreaterThanOrEqual(delay ?? -1, 0)
                XCTAssertLessThanOrEqual(delay ?? .infinity, ceiling)
            }
        }
    }

    func testServerHintActsAsAFloorNotAReplacement() {
        let policy = BackoffPolicy(base: 1, multiplier: 2, cap: 60, maxAttempts: 5)
        let withHint = policy.delay(forAttempt: 0, jitter: FixedFractionJitter(0), serverHint: 12)
        XCTAssertEqual(withHint ?? 0, 12, accuracy: 0.0001)
        let jitterWins = policy.delay(forAttempt: 4, jitter: FixedFractionJitter(1), serverHint: 1)
        XCTAssertEqual(jitterWins ?? 0, 16, accuracy: 0.0001)
    }

    func testWorstCaseTotalDelayIsBoundedAndDocumentable() {
        let policy = BackoffPolicy(base: 0.5, multiplier: 2, cap: 30, maxAttempts: 8)
        XCTAssertTrue(policy.worstCaseTotalDelay.isFinite)
        XCTAssertLessThanOrEqual(policy.worstCaseTotalDelay, 30 * 8)
    }
}

// MARK: - Outbox

final class OutboxTests: XCTestCase {

    func testZeroCapacityIsClampedToOne() {
        var outbox = Outbox(capacity: 0, maxAttempts: 0, deadLetterCapacity: 0)
        XCTAssertEqual(outbox.capacity, 1)
        XCTAssertEqual(outbox.enqueue(msg("a"), at: 0), .enqueued)
        XCTAssertEqual(outbox.enqueue(msg("b"), at: 0), .rejectedFull)
    }

    func testReEnqueueingTheSameClientIDIsIdempotent() {
        var outbox = Outbox(capacity: 10)
        XCTAssertEqual(outbox.enqueue(msg("a"), at: 0), .enqueued)
        XCTAssertEqual(outbox.enqueue(msg("a"), at: 1), .deduplicated)
        XCTAssertEqual(outbox.count, 1)
    }

    func testDropOldestEvictsTheOldestPendingAndDeadLettersIt() {
        var outbox = Outbox(capacity: 2, overflowPolicy: .dropOldest)
        outbox.enqueue(msg("a"), at: 0)
        outbox.enqueue(msg("b"), at: 1)
        XCTAssertEqual(outbox.enqueue(msg("c"), at: 2), .enqueuedEvicting(ClientMessageID("a")))
        XCTAssertEqual(outbox.count, 2)
        XCTAssertEqual(outbox.deadLetters.map(\.id.rawValue), ["a"])
    }

    /// The edge case that silently corrupts ack bookkeeping if you get it wrong: `dropOldest`
    /// must never evict a message the server is already holding.
    func testDropOldestRefusesToEvictInFlightMessages() {
        var outbox = Outbox(capacity: 2, overflowPolicy: .dropOldest)
        outbox.enqueue(msg("a", alpha), at: 0)
        outbox.enqueue(msg("b", beta), at: 0)
        XCTAssertTrue(outbox.markInFlight(ClientMessageID("a"), at: 0))
        XCTAssertTrue(outbox.markInFlight(ClientMessageID("b"), at: 0))
        XCTAssertEqual(outbox.enqueue(msg("c"), at: 1), .rejectedFull)
        XCTAssertEqual(outbox.inFlightCount, 2)
    }

    func testNextSendableHandlesEmptyAndDegenerateWindows() {
        var outbox = Outbox(capacity: 4)
        XCTAssertTrue(outbox.nextSendable(inFlightWindow: 5).isEmpty)
        outbox.enqueue(msg("a"), at: 0)
        XCTAssertTrue(outbox.nextSendable(inFlightWindow: 0).isEmpty)
        XCTAssertTrue(outbox.nextSendable(inFlightWindow: -3).isEmpty)
        XCTAssertEqual(outbox.nextSendable(inFlightWindow: 1).count, 1)
    }

    func testAtMostOneInFlightPerConversationPreservesOrdering() {
        var outbox = Outbox(capacity: 10)
        outbox.enqueue(msg("a1", alpha), at: 0)
        outbox.enqueue(msg("a2", alpha), at: 0)
        outbox.enqueue(msg("b1", beta), at: 0)
        let batch = outbox.nextSendable(inFlightWindow: 10)
        XCTAssertEqual(batch.map(\.id.rawValue), ["a1", "b1"],
                       "a2 must wait behind a1; beta is independent and may go now")
    }

    func testGlobalWindowCapsConcurrencyEvenAcrossManyConversations() {
        var outbox = Outbox(capacity: 10)
        for i in 0..<6 { outbox.enqueue(msg("m\(i)", ConversationID("c\(i)")), at: 0) }
        XCTAssertEqual(outbox.nextSendable(inFlightWindow: 2).count, 2)
    }

    func testUnknownAndDuplicateAcksAreIgnored() {
        var outbox = Outbox(capacity: 4)
        outbox.enqueue(msg("a"), at: 0)
        XCTAssertNil(outbox.acknowledge(ClientMessageID("nope")))
        XCTAssertNotNil(outbox.acknowledge(ClientMessageID("a")))
        XCTAssertNil(outbox.acknowledge(ClientMessageID("a")), "a duplicate ack must be a no-op")
        XCTAssertTrue(outbox.isEmpty)
    }

    func testMarkInFlightRejectsUnknownAndAlreadyInFlightIDs() {
        var outbox = Outbox(capacity: 4)
        outbox.enqueue(msg("a"), at: 0)
        XCTAssertFalse(outbox.markInFlight(ClientMessageID("ghost"), at: 0))
        XCTAssertTrue(outbox.markInFlight(ClientMessageID("a"), at: 0))
        XCTAssertFalse(outbox.markInFlight(ClientMessageID("a"), at: 0),
                       "double-sending the same message would break per-conversation ordering")
    }

    func testExpireInFlightOnAnEmptyOrPendingOnlyOutboxIsANoOp() {
        var outbox = Outbox(capacity: 4)
        XCTAssertTrue(outbox.expireInFlight(timeout: 1, now: 100).isEmpty)
        outbox.enqueue(msg("a"), at: 0)
        XCTAssertTrue(outbox.expireInFlight(timeout: 1, now: 100).isEmpty)
        XCTAssertEqual(outbox.pendingCount, 1)
    }

    func testTimedOutMessageIsRequeuedThenDeadLetteredAtTheAttemptCeiling() {
        var outbox = Outbox(capacity: 4, maxAttempts: 2)
        outbox.enqueue(msg("a"), at: 0)

        outbox.markInFlight(ClientMessageID("a"), at: 0)
        var result = outbox.expireInFlight(timeout: 1, now: 5)
        XCTAssertEqual(result.requeued.map(\.rawValue), ["a"])

        outbox.markInFlight(ClientMessageID("a"), at: 10)
        result = outbox.expireInFlight(timeout: 1, now: 20)
        XCTAssertEqual(result.deadLettered.map(\.rawValue), ["a"])
        XCTAssertTrue(outbox.isEmpty)
        XCTAssertEqual(outbox.deadLetters.first?.attempts, 2)
    }

    func testNonRetryableNackDeadLettersImmediately() {
        var outbox = Outbox(capacity: 4, maxAttempts: 5)
        outbox.enqueue(msg("a"), at: 0)
        outbox.markInFlight(ClientMessageID("a"), at: 0)
        XCTAssertEqual(outbox.fail(ClientMessageID("a"), retryable: false),
                       .deadLettered(reason: .rejectedByServer))
        XCTAssertEqual(outbox.fail(ClientMessageID("a"), retryable: false), .unknown)
    }

    func testRequeueAllInFlightPreservesOriginalOrder() {
        var outbox = Outbox(capacity: 10)
        for i in 0..<4 { outbox.enqueue(msg("m\(i)", ConversationID("c\(i)")), at: 0) }
        for i in 0..<4 { outbox.markInFlight(ClientMessageID("m\(i)"), at: 0) }
        XCTAssertEqual(outbox.requeueAllInFlight().map(\.rawValue), ["m0", "m1", "m2", "m3"])
        XCTAssertEqual(outbox.nextSendable(inFlightWindow: 10).map(\.id.rawValue),
                       ["m0", "m1", "m2", "m3"])
        XCTAssertTrue(outbox.requeueAllInFlight().isEmpty)
    }

    func testDeadLetterListIsBounded() {
        var outbox = Outbox(capacity: 1, overflowPolicy: .dropOldest, deadLetterCapacity: 3)
        for i in 0..<20 { outbox.enqueue(msg("m\(i)"), at: TimeInterval(i)) }
        XCTAssertEqual(outbox.deadLetters.count, 3)
        XCTAssertEqual(outbox.deadLetters.map(\.id.rawValue), ["m16", "m17", "m18"])
    }
}

// MARK: - Inbound deduplication

final class InboundDeduplicatorTests: XCTestCase {

    func testZeroCapacityIsClampedToOne() {
        var dedup = InboundDeduplicator(capacity: 0)
        XCTAssertEqual(dedup.capacity, 1)
        XCTAssertEqual(dedup.inspect(inbound("a", alpha, 1)), .accepted)
    }

    func testExactIDReplayIsSuppressedEvenWithAHigherSequence() {
        var dedup = InboundDeduplicator(capacity: 8)
        XCTAssertEqual(dedup.inspect(inbound("a", alpha, 1)), .accepted)
        XCTAssertEqual(dedup.inspect(inbound("a", alpha, 9)), .duplicate,
                       "our own redelivery arrives with a fresh sequence; only the ID catches it")
    }

    func testSequenceReplayIsSuppressedEvenAfterTheIDWasEvicted() {
        var dedup = InboundDeduplicator(capacity: 2)
        dedup.inspect(inbound("a", alpha, 1))
        dedup.inspect(inbound("b", alpha, 2))
        dedup.inspect(inbound("c", alpha, 3))  // evicts "a"
        XCTAssertEqual(dedup.trackedIDCount, 2)
        XCTAssertEqual(dedup.inspect(inbound("a", alpha, 1)), .stale(highWater: 3))
    }

    func testGapDetectionReportsSkippedSequences() {
        var dedup = InboundDeduplicator(capacity: 8)
        dedup.inspect(inbound("a", alpha, 1))
        XCTAssertEqual(dedup.inspect(inbound("b", alpha, 5)), .acceptedWithGap(missing: 3))
        XCTAssertEqual(dedup.highWater(for: alpha), 5)
    }

    /// The overflow trap: `UInt64.max - 0 - 1` is a number no `Array(0..<n)` can survive.
    func testAbsurdSequenceJumpIsClampedInsteadOfOverflowing() {
        var dedup = InboundDeduplicator(capacity: 8)
        dedup.inspect(inbound("a", alpha, 1))
        let verdict = dedup.inspect(inbound("b", alpha, UInt64.max))
        XCTAssertEqual(verdict, .acceptedWithGap(missing: InboundDeduplicator.maxReportableGap))
        // Same ID replayed -> caught by the ID layer.
        XCTAssertEqual(dedup.inspect(inbound("b", alpha, UInt64.max)), .duplicate)
        // Different ID at the ceiling -> caught by the sequence layer, with no overflow.
        XCTAssertEqual(dedup.inspect(inbound("c", alpha, UInt64.max)), .stale(highWater: UInt64.max))
    }

    func testFirstMessageForAConversationIsNeverAGap() {
        var dedup = InboundDeduplicator(capacity: 8)
        XCTAssertEqual(dedup.inspect(inbound("a", alpha, 9_000)), .accepted)
    }

    func testConversationsTrackSequencesIndependently() {
        var dedup = InboundDeduplicator(capacity: 8)
        dedup.inspect(inbound("a", alpha, 10))
        XCTAssertEqual(dedup.inspect(inbound("b", beta, 1)), .accepted)
        XCTAssertEqual(dedup.trackedConversations, 2)
    }

    func testSeedingHighWaterMarksSuppressesAlreadyReadHistory() {
        var dedup = InboundDeduplicator(capacity: 8)
        dedup.seed(highWaterMarks: [alpha: 100])
        XCTAssertEqual(dedup.inspect(inbound("old", alpha, 50)), .stale(highWater: 100))
        XCTAssertEqual(dedup.inspect(inbound("new", alpha, 101)), .accepted)
    }

    func testSeedingNeverRewindsAnExistingMark() {
        var dedup = InboundDeduplicator(capacity: 8)
        dedup.inspect(inbound("a", alpha, 100))
        dedup.seed(highWaterMarks: [alpha: 5])
        XCTAssertEqual(dedup.highWater(for: alpha), 100)
    }
}

// MARK: - Resume ledger

final class ResumeLedgerTests: XCTestCase {

    func testEmptyLedgerColdStarts() {
        let ledger = ResumeLedger()
        XCTAssertEqual(ledger.decide(now: 0, maxResumeAge: 60), .coldStart(reason: .noCursors))
    }

    func testFreshCursorsResume() {
        var ledger = ResumeLedger()
        ledger.record(conversation: alpha, sequence: 7, at: 100)
        XCTAssertEqual(ledger.decide(now: 110, maxResumeAge: 60), .resume(cursors: [alpha: 7]))
    }

    func testAllCursorsExpiredForcesColdStart() {
        var ledger = ResumeLedger()
        ledger.record(conversation: alpha, sequence: 7, at: 0)
        guard case let .coldStart(reason) = ledger.decide(now: 1_000, maxResumeAge: 60) else {
            return XCTFail("expected a cold start")
        }
        guard case let .allCursorsExpired(age) = reason else {
            return XCTFail("expected an expiry reason, got \(reason)")
        }
        XCTAssertEqual(age, 1_000, accuracy: 0.001)
    }

    /// One dormant thread must not force a full cold start on twenty active ones.
    func testStaleCursorsAreExcludedWithoutSinkingTheWholeResume() {
        var ledger = ResumeLedger()
        ledger.record(conversation: alpha, sequence: 1, at: 0)
        ledger.record(conversation: beta, sequence: 4, at: 990)
        XCTAssertEqual(ledger.decide(now: 1_000, maxResumeAge: 60), .resume(cursors: [beta: 4]))
        XCTAssertEqual(ledger.expiredConversations(now: 1_000, maxResumeAge: 60), [alpha])
    }

    func testCursorsNeverRewind() {
        var ledger = ResumeLedger()
        ledger.record(conversation: alpha, sequence: 10, at: 0)
        ledger.record(conversation: alpha, sequence: 3, at: 5)
        XCTAssertEqual(ledger.cursor(for: alpha)?.sequence, 10)
    }

    func testNegativeResumeAgeExpiresEverythingRatherThanMisbehaving() {
        var ledger = ResumeLedger()
        ledger.record(conversation: alpha, sequence: 1, at: 0)
        XCTAssertEqual(ledger.expiredConversations(now: 0, maxResumeAge: -10), [alpha])
        guard case .coldStart = ledger.decide(now: 0, maxResumeAge: -10) else {
            return XCTFail("expected a cold start")
        }
    }

    func testForgetRemovesOnlyTheNamedConversations() {
        var ledger = ResumeLedger()
        ledger.record(conversation: alpha, sequence: 1, at: 0)
        ledger.record(conversation: beta, sequence: 2, at: 0)
        ledger.forget([alpha])
        XCTAssertNil(ledger.cursor(for: alpha))
        XCTAssertNotNil(ledger.cursor(for: beta))
    }
}

// MARK: - Configuration and clock

final class ConfigurationAndClockTests: XCTestCase {

    func testDegenerateConfigurationIsClampedNotTrapped() {
        let config = SessionConfiguration(
            outboxCapacity: 0, inFlightWindow: -4, ackTimeout: -1, maxSendAttempts: 0,
            deadLetterCapacity: 0, dedupCapacity: 0, maxResumeAge: -50, inboundHistoryLimit: 0
        )
        XCTAssertEqual(config.outboxCapacity, 1)
        XCTAssertEqual(config.inFlightWindow, 1)
        XCTAssertGreaterThan(config.ackTimeout, 0)
        XCTAssertEqual(config.maxSendAttempts, 1)
        XCTAssertEqual(config.dedupCapacity, 1)
        XCTAssertEqual(config.maxResumeAge, 0)
        XCTAssertEqual(config.inboundHistoryLimit, 1)
    }

    func testEveryConfigurationKnobIsClampedIncludingTheSecondaryOnes() {
        let config = SessionConfiguration(
            outboxCapacity: -3, inFlightWindow: 0, ackTimeout: -9, handshakeTimeout: -9,
            maxSendAttempts: -1, deadLetterCapacity: -1, dedupCapacity: -1,
            maxResumeAge: -1, backoff: BackoffPolicy(maxAttempts: 0), inboundHistoryLimit: -1
        )
        XCTAssertGreaterThanOrEqual(config.handshakeTimeout, 0.05)
        XCTAssertEqual(config.deadLetterCapacity, 1)
        XCTAssertEqual(config.backoff.maxAttempts, 1)

        // The outbox clamps independently of the configuration that usually feeds it.
        let outbox = Outbox(capacity: -5, maxAttempts: -5, deadLetterCapacity: -5)
        XCTAssertEqual(outbox.capacity, 1)
        XCTAssertEqual(outbox.maxAttempts, 1)
        XCTAssertEqual(outbox.deadLetterCapacity, 1)
    }

    /// `worstCaseTotalDelay` iterates `maxAttempts`, so an unbounded ceiling turns a public
    /// computed property into a hang.
    func testMaxAttemptsIsBoundedAboveSoWorstCaseDelayCannotHang() {
        let policy = BackoffPolicy(base: 1, multiplier: 2, cap: 30, maxAttempts: .max)
        XCTAssertLessThanOrEqual(policy.maxAttempts, 64)
        XCTAssertTrue(policy.worstCaseTotalDelay.isFinite)
    }

    func testInFlightWindowCanNeverExceedOutboxCapacity() {
        let config = SessionConfiguration(outboxCapacity: 3, inFlightWindow: 99)
        XCTAssertEqual(config.inFlightWindow, 3)
    }

    func testManualClockNeverRewinds() {
        let clock = ManualClock(startingAt: -100)
        XCTAssertEqual(clock.now(), 0)
        clock.advance(by: -50)
        XCTAssertEqual(clock.now(), 0)
        clock.advance(by: 10)
        XCTAssertEqual(clock.now(), 10)
    }

    func testFixedFractionJitterIsClamped() {
        XCTAssertEqual(FixedFractionJitter(5).fraction, 1)
        XCTAssertEqual(FixedFractionJitter(-5).fraction, 0)
        XCTAssertEqual(FixedFractionJitter(1).jitter(upTo: -3), 0)
    }

    func testFailureTaxonomyDrivesRetryability() {
        XCTAssertTrue(SessionFailure.transportUnavailable("x").isRetryable)
        XCTAssertTrue(SessionFailure.timedOut.isRetryable)
        XCTAssertTrue(SessionFailure.serverBusy(retryAfter: 3).isRetryable)
        XCTAssertTrue(SessionFailure.resumeWindowExpired.isRetryable)
        XCTAssertFalse(SessionFailure.handshakeRejected("x").isRetryable)
        XCTAssertFalse(SessionFailure.protocolViolation("x").isRetryable)
        XCTAssertEqual(SessionFailure.serverBusy(retryAfter: -5).serverRequestedDelay, 0)
        XCTAssertNil(SessionFailure.timedOut.serverRequestedDelay)
    }
}
