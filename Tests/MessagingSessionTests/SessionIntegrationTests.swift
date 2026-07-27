import XCTest
@testable import MessagingSession

/// End-to-end tests of the actor against the fault-injecting in-memory server.
///
/// These are the tests that would otherwise require a staging server, a flaky network, and a
/// engineer with a lot of patience standing in a lift. Here they are ordinary unit tests.
final class SessionIntegrationTests: XCTestCase {

    private let room = ConversationID("room")
    private let other = ConversationID("other")

    // MARK: Harness

    private func makeSession(
        faults: FaultPlan = .perfect,
        configuration: SessionConfiguration = SessionConfiguration(
            outboxCapacity: 20,
            inFlightWindow: 4,
            ackTimeout: 2,
            maxSendAttempts: 3,
            dedupCapacity: 64,
            maxResumeAge: 60,
            backoff: BackoffPolicy(base: 1, multiplier: 2, cap: 8, maxAttempts: 3)
        )
    ) -> (MessageSession, InMemoryTransport, ManualClock) {
        let transport = InMemoryTransport(faults: faults)
        let clock = ManualClock(startingAt: 1_000)
        let session = MessageSession(
            configuration: configuration,
            transport: transport,
            clock: clock,
            // Deterministic backoff: the delay is always exactly the window ceiling.
            jitter: FixedFractionJitter(1)
        )
        return (session, transport, clock)
    }

    @discardableResult
    private func wait(
        _ session: MessageSession,
        for description: String,
        timeout: TimeInterval = 5,
        file: StaticString = #filePath,
        line: UInt = #line,
        until predicate: @escaping @Sendable (SessionSnapshot) -> Bool
    ) async throws -> SessionSnapshot {
        let deadline = Date().addingTimeInterval(timeout)
        while Date() < deadline {
            let snapshot = await session.snapshot()
            if predicate(snapshot) { return snapshot }
            // Drive `tick()` on every poll, exactly as a real app's timer loop does.
            //
            // A single manual tick is not enough, and the reason is worth stating: the state
            // machine's new state is visible the instant `handle` returns, but the *effects* of
            // that transition run afterwards, across suspension points. A tick that lands in that
            // window sees `.backingOff` before `.scheduleBackoff` has armed the deadline, and
            // correctly does nothing — so a test that ticks exactly once there would wait forever.
            // The session's documented contract is a periodic tick; the harness honours it.
            await session.tick()
            try await Task.sleep(nanoseconds: 2_000_000)
        }
        let snapshot = await session.snapshot()
        XCTFail(
            "timed out waiting for \(description) — state=.\(snapshot.state.rawValue) metrics=\(snapshot.metrics)",
            file: file, line: line
        )
        return snapshot
    }

    // MARK: Happy path

    func testConnectsAuthenticatesAndDeliversAMessage() async throws {
        let (session, transport, _) = makeSession()
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }

        await session.send("hello", to: room)
        let snapshot = try await wait(session, for: "delivery") { $0.metrics.acked == 1 }

        XCTAssertTrue(snapshot.pending.isEmpty)
        XCTAssertTrue(snapshot.inFlight.isEmpty)
        XCTAssertEqual(snapshot.metrics.inboundAccepted, 1)
        XCTAssertEqual(snapshot.metrics.redelivered, 0)
        let stats = await transport.stats
        XCTAssertEqual(stats.accepted, 1)
        XCTAssertEqual(stats.duplicatesSuppressed, 0)
    }

    // MARK: The headline guarantee

    /// A lost ack must produce a redelivery, and the redelivery must not double-post.
    ///
    /// This is the single most valuable test in the package: it proves at-least-once on the wire
    /// composes with server-side idempotency into exactly-once in the user's thread — which is
    /// the actual product requirement, and the thing client-generated message IDs exist for.
    func testLostAckIsRedeliveredAndTheServerSuppressesTheDuplicate() async throws {
        let (session, transport, clock) = makeSession(faults: FaultPlan(dropAckEveryNth: 1))
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }

        await session.send("important", to: room)
        try await wait(session, for: "first attempt in flight") { $0.metrics.sent == 1 }

        // Stop dropping acks, then push time past the ack timeout so the sweep fires.
        await transport.configure(.perfect)
        clock.advance(by: 10)
        await session.tick()

        let snapshot = try await wait(session, for: "redelivery to be acked") { $0.metrics.acked == 1 }
        XCTAssertEqual(snapshot.metrics.sent, 2, "the message should have gone out twice")
        XCTAssertEqual(snapshot.metrics.redelivered, 1)
        XCTAssertTrue(snapshot.pending.isEmpty)
        XCTAssertTrue(snapshot.inFlight.isEmpty)

        // The payoff: the user's thread contains exactly one copy.
        XCTAssertEqual(snapshot.metrics.inboundAccepted, 1)
        let stats = await transport.stats
        XCTAssertEqual(stats.accepted, 1)
        XCTAssertEqual(stats.duplicatesSuppressed, 1)
        XCTAssertEqual(stats.acksDropped, 1)
    }

    // MARK: Reconnect

    func testMidSendDisconnectRequeuesAndCompletesAfterReconnect() async throws {
        let (session, transport, clock) = makeSession(
            faults: FaultPlan(dropConnectionAfterMessages: 1)
        )
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }

        await session.send("first", to: room)
        await session.send("second", to: other)
        try await wait(session, for: "the socket to drop") { $0.state == .backingOff }

        // Nothing may be lost: the killed socket's payload is back in the queue.
        let dropped = await session.snapshot()
        XCTAssertTrue(dropped.inFlight.isEmpty, "in-flight must be empty after a disconnect")
        XCTAssertGreaterThanOrEqual(dropped.pending.count, 1)

        await transport.configure(.perfect)
        clock.advance(by: 30)
        await session.tick()

        let recovered = try await wait(session, for: "both messages delivered") {
            $0.metrics.acked == 2
        }
        XCTAssertEqual(recovered.state, .active)
        XCTAssertTrue(recovered.pending.isEmpty)
        XCTAssertGreaterThanOrEqual(recovered.metrics.connectAttempts, 2)
        // Second connection resumed rather than cold-starting.
        XCTAssertGreaterThanOrEqual(recovered.metrics.resumes, 1)
    }

    func testRetryBudgetExhaustionParksAndReviveRecovers() async throws {
        let (session, transport, clock) = makeSession(faults: FaultPlan(failNextOpens: 99))
        await session.start()

        // Drive the whole retry budget: each tick past the deadline triggers one more attempt.
        for _ in 0..<6 {
            clock.advance(by: 60)
            await session.tick()
            try await Task.sleep(nanoseconds: 5_000_000)
            let state = await session.snapshot().state
            if state == .parked { break }
        }

        let parked = try await wait(session, for: "parked") { $0.state == .parked }
        XCTAssertNil(parked.retryIn, "a parked session must not have a retry armed")
        XCTAssertGreaterThanOrEqual(parked.metrics.connectAttempts, 3)

        // Parked is terminal until something outside the session overrules it.
        clock.advance(by: 600)
        await session.tick()
        let stillParked = await session.snapshot().state
        XCTAssertEqual(stillParked, .parked)

        await transport.configure(.perfect)
        await session.revive()
        try await wait(session, for: "recovery after revive") { $0.state == .active }
    }

    // MARK: Rejection

    func testPermanentlyRejectedMessageIsDeadLetteredNotRetriedForever() async throws {
        let doomed = ClientMessageID("doomed")
        let (session, _, _) = makeSession(
            faults: FaultPlan(permanentlyRejectedIDs: [doomed])
        )
        let collector = EventCollector()
        let stream = session.makeEventStream()
        let consumer = Task { for await event in stream { await collector.append(event) } }
        defer { consumer.cancel() }

        await session.start()
        try await wait(session, for: "active") { $0.state == .active }

        await session.send("moderated", to: room, id: doomed)
        let snapshot = try await wait(session, for: "dead letter") { $0.metrics.deadLettered == 1 }

        XCTAssertEqual(snapshot.deadLetters.map(\.id), [doomed])
        XCTAssertTrue(snapshot.pending.isEmpty)
        XCTAssertEqual(snapshot.metrics.sent, 1, "a permanent rejection must not be retried")

        try await Task.sleep(nanoseconds: 20_000_000)
        let events = await collector.all()
        XCTAssertTrue(
            events.contains(.messageDeadLettered(id: doomed, reason: .rejectedByServer)),
            "the reason must be reported, not just the fact"
        )
    }

    // MARK: Inbound integrity

    func testSequenceGapIsDetectedAndReported() async throws {
        let (session, _, _) = makeSession(faults: FaultPlan(skipSequenceEveryNth: 2))
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }

        await session.send("one", to: room)
        try await wait(session, for: "first echo") { $0.metrics.inboundAccepted == 1 }
        await session.send("two", to: room)

        let snapshot = try await wait(session, for: "gap detection") { $0.metrics.gapsDetected == 1 }
        XCTAssertEqual(snapshot.metrics.inboundAccepted, 2)
        XCTAssertEqual(snapshot.inbound.map(\.sequence), [1, 3])
    }

    /// The server re-sends buffered history the client already has. Nothing may re-enter the
    /// thread, and the suppression must be *observable* rather than merely assumed.
    func testServerReplayIsSuppressedAndCounted() async throws {
        let (session, transport, _) = makeSession()
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }
        await session.send("kept", to: room)
        try await wait(session, for: "delivery") { $0.metrics.acked == 1 }

        await transport.replayHistory()

        let snapshot = try await wait(session, for: "the replay to be suppressed") {
            $0.metrics.inboundDuplicates == 1
        }
        XCTAssertEqual(snapshot.metrics.inboundAccepted, 1, "replayed history must not re-enter the thread")
        XCTAssertEqual(snapshot.inbound.count, 1)
    }

    // MARK: Resume rejection

    /// The server declines resumability during the handshake, so the client never even asks.
    func testResumeDeclinedAtHandshakeReportsAColdStart() async throws {
        let (session, transport, clock) = makeSession()
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }
        await session.send("history", to: room)
        try await wait(session, for: "a cursor to exist") { $0.metrics.inboundAccepted == 1 }

        await transport.injectDisconnect()
        try await wait(session, for: "backoff") { $0.state == .backingOff }
        await transport.configure(FaultPlan(declineResumeAtHandshake: true))
        clock.advance(by: 30)
        await session.tick()

        let snapshot = try await wait(session, for: "cold start") { $0.lastColdStart != nil }
        guard case .serverDeclinedAtHandshake = snapshot.lastColdStart else {
            return XCTFail("expected a handshake-declined cold start, got \(String(describing: snapshot.lastColdStart))")
        }
        XCTAssertEqual(snapshot.state, .active, "a declined resume still ends in a usable session")
        XCTAssertGreaterThanOrEqual(snapshot.metrics.coldStarts, 1)
    }

    /// The server accepts the handshake, the client asks to resume, and only then is refused —
    /// a different code path, and one a client that only handles the handshake case will hang on.
    func testResumeRejectedAfterTheRequestStillReachesActive() async throws {
        let (session, transport, clock) = makeSession()
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }
        await session.send("history", to: room)
        try await wait(session, for: "a cursor to exist") { $0.metrics.inboundAccepted == 1 }

        await transport.injectDisconnect()
        try await wait(session, for: "backoff") { $0.state == .backingOff }
        await transport.configure(FaultPlan(rejectResume: true))
        clock.advance(by: 30)
        await session.tick()

        let snapshot = try await wait(session, for: "cold start after a rejected resume") {
            $0.lastColdStart != nil
        }
        guard case let .serverRejectedResume(reason) = snapshot.lastColdStart else {
            return XCTFail("expected a rejected-resume cold start, got \(String(describing: snapshot.lastColdStart))")
        }
        XCTAssertEqual(reason, "retention window exceeded")
        XCTAssertEqual(snapshot.state, .active)
    }

    // MARK: Persisted cursors

    /// A cursor restored from disk must keep its age. Restoring a stale one as if it were fresh
    /// makes every relaunch attempt a resume the server cannot honour — the exact failure the
    /// resume-vs-cold-start fork exists to prevent.
    func testRestoredCursorAgeDecidesResumeVersusColdStart() async throws {
        for (age, expectColdStart) in [(3_600.0, true), (1.0, false)] {
            let (session, transport, clock) = makeSession(
                configuration: SessionConfiguration(
                    ackTimeout: 2, maxResumeAge: 60,
                    backoff: BackoffPolicy(base: 1, multiplier: 2, cap: 4, maxAttempts: 3)
                )
            )
            await session.restore([room: PersistedCursor(sequence: 42, age: age)])

            // First connection has no prior session server-side, so it cannot resume; reconnect
            // once so the server offers resumability and the ledger's age actually gets consulted.
            await session.start()
            try await wait(session, for: "active") { $0.state == .active }
            await transport.injectDisconnect()
            try await wait(session, for: "backoff") { $0.state == .backingOff }
            clock.advance(by: 30)
            await session.tick()
            try await wait(session, for: "reconnect") { $0.state == .active }
            try await Task.sleep(nanoseconds: 20_000_000)

            let snapshot = await session.snapshot()
            if expectColdStart {
                guard case .allCursorsExpired = snapshot.lastColdStart else {
                    return XCTFail("a \(age)s-old cursor should have forced a cold start, got \(String(describing: snapshot.lastColdStart))")
                }
            } else {
                XCTAssertGreaterThanOrEqual(snapshot.metrics.resumes, 1,
                                            "a \(age)s-old cursor should still be resumable")
            }
            await session.stop()
        }
    }

    // MARK: Half-open connections

    /// A socket that opens and then never answers. Backoff cannot save the session here, because
    /// backoff only runs after something fails — and a hung peer never fails.
    func testHungHandshakeIsCaughtByTheWatchdog() async throws {
        let transport = SilentTransport()
        let clock = ManualClock(startingAt: 1_000)
        let session = MessageSession(
            configuration: SessionConfiguration(
                ackTimeout: 2, handshakeTimeout: 3,
                backoff: BackoffPolicy(base: 1, multiplier: 2, cap: 4, maxAttempts: 3)
            ),
            transport: transport,
            clock: clock,
            jitter: FixedFractionJitter(1)
        )
        await session.start()
        try await wait(session, for: "the handshake to be in flight") { $0.state == .authenticating }

        // Not yet past the watchdog.
        clock.advance(by: 1)
        await session.tick()
        let stillWaiting = await session.snapshot().state
        XCTAssertEqual(stillWaiting, .authenticating)

        clock.advance(by: 10)
        await session.tick()
        let recovered = try await wait(session, for: "the watchdog to fire") {
            $0.state == .backingOff || $0.state == .parked
        }
        XCTAssertGreaterThanOrEqual(recovered.consecutiveFailures, 1)
    }

    // MARK: Ignored events must not touch session state

    /// `revive()` during a backoff is ignored by the machine — and must therefore leave the armed
    /// retry alone. Clearing the deadline anyway disarms the reconnect permanently: nothing
    /// re-arms it, so the session sits in `.backingOff` forever and every subsequent send is
    /// silently undeliverable. This is the documented call site ("foregrounding, a fresh token, a
    /// user tapping try again"), so the window is wide open in real apps.
    func testReviveDuringBackoffDoesNotDisarmThePendingRetry() async throws {
        let (session, transport, clock) = makeSession()
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }
        await session.send("in flight", to: room)
        try await wait(session, for: "delivery") { $0.metrics.acked == 1 }

        await transport.injectDisconnect()
        let backingOff = try await wait(session, for: "backoff") { $0.state == .backingOff }
        XCTAssertNotNil(backingOff.retryIn, "a backoff must arm a deadline")
        let failuresBefore = backingOff.consecutiveFailures

        await session.revive()

        let afterRevive = await session.snapshot()
        XCTAssertEqual(afterRevive.state, .backingOff)
        XCTAssertNotNil(afterRevive.retryIn, "an ignored revive must leave the retry armed")
        XCTAssertEqual(afterRevive.consecutiveFailures, failuresBefore,
                       "an ignored event must not reset session bookkeeping either")
        XCTAssertGreaterThanOrEqual(afterRevive.metrics.illegalTransitions, 1)

        // The proof that matters: it still reconnects.
        clock.advance(by: 30)
        try await wait(session, for: "the reconnect to still happen") { $0.state == .active }
    }

    // MARK: Generation guarding

    /// A dial we already abandoned finishes late. It must be discarded — and, critically, must not
    /// tear down the connection that replaced it.
    ///
    /// This is the package's headline concurrency claim, and it is exactly the bug an earlier
    /// revision had: the stale branch called `transport.close()`, which is not connection-scoped,
    /// so "cleaning up" the dead socket actually killed the live one.
    func testStaleDialIsDiscardedWithoutDisturbingTheLiveConnection() async throws {
        let transport = GatedTransport()
        let clock = ManualClock(startingAt: 1_000)
        let session = MessageSession(
            configuration: SessionConfiguration(ackTimeout: 2, handshakeTimeout: 600),
            transport: transport,
            clock: clock,
            jitter: FixedFractionJitter(1)
        )

        // Connection #1 parks mid-dial.
        await session.start()
        try await Task.sleep(nanoseconds: 30_000_000)
        XCTAssertEqual(transport.openCount, 1)
        let stateWhileDialing = await session.snapshot().state
        XCTAssertEqual(stateWhileDialing, .connecting)

        // Abandon it and open connection #2, which completes normally.
        await session.stop()
        await session.start()
        try await wait(session, for: "the second connection to go active") { $0.state == .active }
        let closesBeforeRelease = transport.closeCount

        // Connection #1's dial now returns, long after the session moved on.
        transport.releaseParkedDials()
        try await Task.sleep(nanoseconds: 50_000_000)

        let after = await session.snapshot()
        XCTAssertEqual(after.state, .active, "the stale dial must not disturb the live connection")
        XCTAssertEqual(transport.closeCount, closesBeforeRelease,
                       "the stale dial must not call close() — close() is not connection-scoped")
        XCTAssertEqual(after.metrics.connectAttempts, 2)
    }

    /// The watchdog must cover every send-blocked state, not just the handshake.
    func testWatchdogCoversAStalledDialAndAStalledResume() async throws {
        // A dial that never returns.
        let gated = GatedTransport()
        let dialClock = ManualClock(startingAt: 1_000)
        let dialSession = MessageSession(
            configuration: SessionConfiguration(ackTimeout: 2, handshakeTimeout: 3,
                                                backoff: BackoffPolicy(base: 1, cap: 2, maxAttempts: 2)),
            transport: gated, clock: dialClock, jitter: FixedFractionJitter(1)
        )
        await dialSession.start()
        try await Task.sleep(nanoseconds: 20_000_000)
        let dialing = await dialSession.snapshot().state
        XCTAssertEqual(dialing, .connecting)
        dialClock.advance(by: 60)
        let recoveredDial = try await wait(dialSession, for: "the dial watchdog") {
            $0.state == .backingOff || $0.state == .parked
        }
        XCTAssertGreaterThanOrEqual(recoveredDial.consecutiveFailures, 1)
        gated.releaseParkedDials()

        // A resume that is never answered.
        let stalling = StallingResumeTransport()
        let resumeClock = ManualClock(startingAt: 1_000)
        let resumeSession = MessageSession(
            configuration: SessionConfiguration(ackTimeout: 2, handshakeTimeout: 3,
                                                backoff: BackoffPolicy(base: 1, cap: 2, maxAttempts: 2)),
            transport: stalling, clock: resumeClock, jitter: FixedFractionJitter(1)
        )
        await resumeSession.restore([room: PersistedCursor(sequence: 5, age: 0)])
        await resumeSession.start()
        try await wait(resumeSession, for: "the resume to stall") { $0.state == .resuming }
        resumeClock.advance(by: 60)
        let recoveredResume = try await wait(resumeSession, for: "the resume watchdog") {
            $0.state == .backingOff || $0.state == .parked
        }
        XCTAssertGreaterThanOrEqual(recoveredResume.consecutiveFailures, 1)
    }

    /// Cancelling one subscriber must not silence the session for everyone else.
    func testEachEventSubscriberGetsItsOwnStream() async throws {
        let (session, _, _) = makeSession()
        let first = EventCollector()
        let second = EventCollector()
        let firstStream = session.makeEventStream()
        let secondStream = session.makeEventStream()
        let firstTask = Task { for await event in firstStream { await first.append(event) } }
        let secondTask = Task { for await event in secondStream { await second.append(event) } }
        defer { secondTask.cancel() }

        await session.start()
        try await wait(session, for: "active") { $0.state == .active }
        try await Task.sleep(nanoseconds: 20_000_000)

        firstTask.cancel()
        try await Task.sleep(nanoseconds: 20_000_000)
        let beforeCount = await second.all().count

        await session.send("after the first subscriber left", to: room)
        try await wait(session, for: "delivery") { $0.metrics.acked == 1 }
        try await Task.sleep(nanoseconds: 30_000_000)

        let afterCount = await second.all().count
        XCTAssertGreaterThan(afterCount, beforeCount,
                             "the surviving subscriber must keep receiving events")
        let firstEvents = await first.all()
        XCTAssertFalse(firstEvents.isEmpty, "the cancelled subscriber still saw early events")
    }

    // MARK: Cold start

    func testExpiredCursorsForceAColdStartInsteadOfASilentGap() async throws {
        let configuration = SessionConfiguration(
            ackTimeout: 2,
            maxResumeAge: 5,
            backoff: BackoffPolicy(base: 1, multiplier: 2, cap: 4, maxAttempts: 3)
        )
        let (session, transport, clock) = makeSession(configuration: configuration)
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }
        await session.send("old", to: room)
        try await wait(session, for: "a cursor to exist") { $0.metrics.inboundAccepted == 1 }

        await transport.injectDisconnect()
        try await wait(session, for: "backoff") { $0.state == .backingOff }

        // Time passes well beyond the server's retention window.
        clock.advance(by: 10_000)
        await session.tick()

        let snapshot = try await wait(session, for: "cold start") { $0.lastColdStart != nil }
        guard case .allCursorsExpired = snapshot.lastColdStart else {
            return XCTFail("expected an expiry-driven cold start, got \(String(describing: snapshot.lastColdStart))")
        }
        XCTAssertEqual(snapshot.state, .active, "a cold start still ends in a usable session")
        XCTAssertGreaterThanOrEqual(snapshot.metrics.coldStarts, 1)
    }

    // MARK: Lifecycle safety

    func testStopPreservesUnsentWorkAndIgnoresRedundantStarts() async throws {
        let (session, transport, _) = makeSession(faults: FaultPlan(dropAckEveryNth: 1))
        await session.start()
        try await wait(session, for: "active") { $0.state == .active }
        await session.send("unsent", to: room)
        try await wait(session, for: "send attempt") { $0.metrics.sent == 1 }

        await session.stop()
        let stopped = await session.snapshot()
        XCTAssertEqual(stopped.state, .idle)
        XCTAssertEqual(stopped.pending.count, 1, "stopping must not discard undelivered messages")
        XCTAssertTrue(stopped.inFlight.isEmpty)

        // A redundant start from `.connecting` is ignored, counted, and harmless.
        await transport.configure(.perfect)
        await session.start()
        await session.start()
        let resumed = try await wait(session, for: "recovery after restart") { $0.metrics.acked == 1 }
        XCTAssertGreaterThanOrEqual(resumed.metrics.illegalTransitions, 1)
    }

    func testEventStreamReportsTheLifecycleInOrder() async throws {
        let (session, _, _) = makeSession()
        let collector = EventCollector()
        let stream = session.makeEventStream()
        let consumer = Task {
            for await event in stream { await collector.append(event) }
        }
        defer { consumer.cancel() }

        await session.start()
        try await wait(session, for: "active") { $0.state == .active }
        await session.send("hi", to: room)
        try await wait(session, for: "delivery") { $0.metrics.acked == 1 }
        try await Task.sleep(nanoseconds: 20_000_000)

        let states = await collector.stateTransitions()
        XCTAssertEqual(
            states,
            [.connecting, .authenticating, .active],
            "first connection has nothing to resume, so it goes straight to active"
        )
        let events = await collector.all()
        XCTAssertTrue(events.contains { if case .messageEnqueued = $0 { return true }; return false })
        XCTAssertTrue(events.contains { if case .messageDelivered = $0 { return true }; return false })
    }
}

// MARK: - Helpers

/// A transport whose first dial parks until explicitly released, so a stale connection completing
/// late can be reproduced deterministically instead of hoped for.
private final class GatedTransport: MessageTransport, @unchecked Sendable {
    private let lock = NSLock()
    private var parked: [CheckedContinuation<Void, Never>] = []
    private var live: AsyncStream<InboundFrame>.Continuation?
    private var newestSerial = 0
    private var opens = 0
    private var closes = 0

    var openCount: Int { lock.lock(); defer { lock.unlock() }; return opens }
    var closeCount: Int { lock.lock(); defer { lock.unlock() }; return closes }

    // NSLock's lock()/unlock() are unavailable from async contexts under Swift 6, so every
    // critical section lives in a synchronous helper.
    private func beginOpen() -> (serial: Int, mustPark: Bool) {
        lock.lock(); defer { lock.unlock() }
        opens += 1
        return (opens, opens == 1)
    }

    private func park(_ continuation: CheckedContinuation<Void, Never>) {
        lock.lock(); defer { lock.unlock() }
        parked.append(continuation)
    }

    private func adopt(_ continuation: AsyncStream<InboundFrame>.Continuation, serial: Int) {
        lock.lock(); defer { lock.unlock() }
        // Only the newest dial owns the live continuation, so a late one cannot hijack it.
        guard serial >= newestSerial else { return }
        newestSerial = serial
        live = continuation
    }

    private func currentLive() -> AsyncStream<InboundFrame>.Continuation? {
        lock.lock(); defer { lock.unlock() }
        return live
    }

    private func takeLiveForClose() -> AsyncStream<InboundFrame>.Continuation? {
        lock.lock(); defer { lock.unlock() }
        closes += 1
        let continuation = live
        live = nil
        return continuation
    }

    func open() async throws -> AsyncStream<InboundFrame> {
        let (serial, mustPark) = beginOpen()
        if mustPark {
            await withCheckedContinuation { continuation in park(continuation) }
        }
        let (stream, continuation) = AsyncStream<InboundFrame>.makeStream()
        adopt(continuation, serial: serial)
        return stream
    }

    func send(_ frame: OutboundFrame) async throws {
        if case .handshake = frame {
            currentLive()?.yield(.handshakeAccepted(resumable: false))
        }
    }

    func close() async {
        takeLiveForClose()?.finish()
    }

    func releaseParkedDials() {
        lock.lock()
        let waiting = parked
        parked.removeAll()
        lock.unlock()
        for continuation in waiting { continuation.resume() }
    }
}

/// Accepts the handshake, offers resumability, then never answers the resume request.
private final class StallingResumeTransport: MessageTransport, @unchecked Sendable {
    private let lock = NSLock()
    private var live: AsyncStream<InboundFrame>.Continuation?

    private func adopt(_ continuation: AsyncStream<InboundFrame>.Continuation) {
        lock.lock(); defer { lock.unlock() }
        live = continuation
    }

    private func currentLive() -> AsyncStream<InboundFrame>.Continuation? {
        lock.lock(); defer { lock.unlock() }
        return live
    }

    private func takeLive() -> AsyncStream<InboundFrame>.Continuation? {
        lock.lock(); defer { lock.unlock() }
        let continuation = live
        live = nil
        return continuation
    }

    func open() async throws -> AsyncStream<InboundFrame> {
        let (stream, continuation) = AsyncStream<InboundFrame>.makeStream()
        adopt(continuation)
        return stream
    }

    func send(_ frame: OutboundFrame) async throws {
        if case .handshake = frame {
            currentLive()?.yield(.handshakeAccepted(resumable: true))
        }
        // A `.resume` frame is deliberately swallowed.
    }

    func close() async {
        takeLive()?.finish()
    }
}

/// A transport that connects and then says nothing at all — the half-open socket.
private final class SilentTransport: MessageTransport {
    func open() async throws -> AsyncStream<InboundFrame> {
        AsyncStream { _ in }   // never yields, never finishes
    }
    func send(_ frame: OutboundFrame) async throws {}
    func close() async {}
}

private actor EventCollector {
    private var events: [SessionEvent] = []
    func append(_ event: SessionEvent) { events.append(event) }
    func all() -> [SessionEvent] { events }
    func stateTransitions() -> [ConnectionState] {
        events.compactMap { if case let .stateChanged(_, to) = $0 { return to }; return nil }
    }
}
