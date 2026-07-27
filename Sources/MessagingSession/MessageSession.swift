import Foundation

/// The orchestrator: one socket, many conversations, at-least-once delivery, and a reconnect
/// story that survives a lift.
///
/// ## The layering, and why it is shaped this way
///
/// ```
///  ┌──────────────────────────────────────────────────────────┐
///  │ Feature layer (SwiftUI, view models)                     │  consumes SessionEvent
///  ├──────────────────────────────────────────────────────────┤
///  │ MessageSession  (actor — the ONLY mutable state)        │  orchestration + generations
///  ├───────────────┬───────────────┬───────────────┬──────────┤
///  │ StateMachine  │ Outbox        │ Deduplicator  │ Ledger   │  pure, synchronous policy
///  ├───────────────┴───────────────┴───────────────┴──────────┤
///  │ MessageTransport (protocol)                             │  the only I/O
///  └──────────────────────────────────────────────────────────┘
/// ```
///
/// Everything in the policy row is a `struct` with no clock, no I/O and no concurrency: given the
/// same inputs it produces the same outputs, forever. All *session* state — the queue, the cursors,
/// the connection lifecycle — lives in exactly one actor. That split is the whole architecture, and it is what makes
/// a system this stateful testable at all — the interesting logic is exercised synchronously, and
/// the actor is left with orchestration thin enough to read in one sitting.
///
/// ## Generation guarding
///
/// Every connection attempt increments `generation`. Every asynchronous continuation — a socket
/// that finished dialing, a frame arriving on a stream, a send completing — carries the generation
/// it was issued under and is dropped if it no longer matches.
///
/// This is not defensive padding; it is the fix for a specific, extremely common bug. A user
/// backgrounds the app mid-handshake. The session tears down and reconnects. The *first* socket's
/// dial then completes and hands back a stream, and without a guard the session happily attaches
/// to a connection it already abandoned — and now has two live streams, duplicate acks, and an
/// outbox being drained twice. The guard makes stale completions a no-op by construction rather
/// than by hoping the ordering never happens.
public actor MessageSession {

    // MARK: Dependencies

    private let configuration: SessionConfiguration
    private let transport: any MessageTransport
    private let clock: any SessionClock
    private let jitter: any JitterSource
    private let authToken: String

    // MARK: State

    private var machine = ConnectionStateMachine()
    private var outbox: Outbox
    private var deduplicator: InboundDeduplicator
    private var ledger = ResumeLedger()
    private var metrics = SessionMetrics()

    private var generation = 0
    private var pumpTask: Task<Void, Never>?
    private var backoffDeadline: TimeInterval?
    private var pendingBackoffDelay: TimeInterval?
    private var consecutiveFailures = 0
    private var inboundHistory: [InboundMessage] = []
    private var lastColdStart: ColdStartReason?
    /// When the current connection state was entered — the input to the handshake watchdog.
    private var stateEnteredAt: TimeInterval?
    /// Unstructured tasks spawned for dialing and frame writes. Tracked so they can be cancelled
    /// on teardown instead of outliving the session that started them.
    private var sideTasks: [Task<Void, Never>] = []

    /// Fan-out for `makeEventStream()`. `nonisolated` and lock-guarded so a view model can
    /// subscribe without an `await` hop.
    private nonisolated let broadcaster = EventBroadcaster()

    // MARK: Init

    public init(
        configuration: SessionConfiguration = .default,
        transport: any MessageTransport,
        clock: any SessionClock = MonotonicClock(),
        jitter: any JitterSource = RandomJitter(),
        authToken: String = "demo-token"
    ) {
        self.configuration = configuration
        self.transport = transport
        self.clock = clock
        self.jitter = jitter
        self.authToken = authToken
        self.outbox = Outbox(
            capacity: configuration.outboxCapacity,
            overflowPolicy: configuration.overflowPolicy,
            maxAttempts: configuration.maxSendAttempts,
            deadLetterCapacity: configuration.deadLetterCapacity
        )
        self.deduplicator = InboundDeduplicator(capacity: configuration.dedupCapacity)
    }

    deinit {
        pumpTask?.cancel()
        for task in sideTasks { task.cancel() }
        broadcaster.finishAll()
    }

    /// Returns a **new, independent** stream of session events.
    ///
    /// A factory rather than a single shared `AsyncStream` property, for a reason that bites in
    /// practice: cancelling the task that iterates an `AsyncStream` finishes that stream
    /// permanently. With one shared stream, a view that stops observing on `onDisappear` would
    /// silence the session's entire event feed for the rest of the process — and a second
    /// subscriber would steal events from the first rather than mirroring them. Each caller gets
    /// its own continuation, and deregisters itself on termination.
    public nonisolated func makeEventStream() -> AsyncStream<SessionEvent> {
        let (stream, continuation) = AsyncStream<SessionEvent>.makeStream(
            bufferingPolicy: .bufferingNewest(512)
        )
        let token = broadcaster.register(continuation)
        continuation.onTermination = { [broadcaster] _ in broadcaster.deregister(token) }
        return stream
    }

    // MARK: Public API

    public func start() async {
        await apply(machine.handle(.start))
    }

    public func stop() async {
        // Ask the machine first, mutate only on a legal transition. `.stop` happens to be legal
        // everywhere, so this is currently equivalent to clearing unconditionally — but the shape
        // is deliberate: see `revive()` for what happens when that assumption is wrong, and this
        // way the property is structural rather than a coincidence of the current table.
        await applyGuardingSessionState(machine.handle(.stop))
    }

    /// Leaves the `parked` state. Deliberately explicit: parking means the session has decided
    /// that retrying on its own is the wrong thing to do, and only the app — which knows about
    /// foregrounding, a fresh auth token, or a user tapping "try again" — can overrule that.
    public func revive() async {
        await applyGuardingSessionState(machine.handle(.revive))
    }

    /// Applies a transition, resetting the retry bookkeeping **only if the machine accepted it**.
    ///
    /// The bug this exists to prevent is subtle and total. `.revive` is legal only from `.parked`;
    /// from `.backingOff` the machine correctly ignores it. An earlier revision cleared
    /// `backoffDeadline` *before* consulting the machine, so calling `revive()` during a backoff —
    /// on foregrounding, on a fresh token, or on a user tapping "try again", i.e. exactly when a
    /// flaky network puts you there — disarmed the pending retry while leaving the state at
    /// `.backingOff`. Nothing re-arms it: `tick()` needs a deadline, and `.scheduleBackoff` only
    /// comes from a failure that can no longer happen once the socket is gone. The session stops
    /// reconnecting forever, silently.
    ///
    /// It also broke the invariant the state machine's own tests assert one layer down — that an
    /// ignored event leaves everything untouched.
    private func applyGuardingSessionState(_ outcome: TransitionOutcome) async {
        guard !outcome.wasIgnored else {
            await apply(outcome)
            return
        }
        consecutiveFailures = 0
        backoffDeadline = nil
        await apply(outcome)
    }

    @discardableResult
    public func send(
        _ body: String,
        to conversation: ConversationID,
        id: ClientMessageID = .generate()
    ) async -> Outbox.EnqueueOutcome {
        let message = OutboundMessage(id: id, conversation: conversation, body: body)
        let outcome = outbox.enqueue(message, at: clock.now())
        switch outcome {
        case .enqueued:
            metrics.enqueued += 1
            emit(.messageEnqueued(id: id))
        case let .enqueuedEvicting(evicted):
            metrics.enqueued += 1
            metrics.deadLettered += 1
            emit(.messageEnqueued(id: id))
            emit(.messageDeadLettered(id: evicted, reason: .evictedByOverflow))
        case .deduplicated:
            break
        case .rejectedFull:
            metrics.rejected += 1
            emit(.messageRejected(id: id, reason: "outbox full (capacity \(outbox.capacity))"))
        }
        await drainOutbox()
        return outcome
    }

    /// Drives every time-based behaviour: backoff expiry and ack timeouts.
    ///
    /// Time is pushed in rather than pulled from an internal timer, for one reason: an internal
    /// `Task.sleep` would make the ack-timeout tests take real seconds and make the backoff tests
    /// flaky on a loaded CI box. Here, the app drives it from a display-linked or timer-backed
    /// loop, and the tests drive it from a `ManualClock` — same code path, no timing dependence.
    public func tick() async {
        let now = clock.now()

        if machine.state == .backingOff, let deadline = backoffDeadline, now >= deadline {
            backoffDeadline = nil
            await apply(machine.handle(.backoffElapsed))
        }

        // Handshake watchdog. A half-open socket never fails, so backoff never gets a chance to
        // run; without this the session would sit in a send-blocked state indefinitely.
        if machine.state.holdsTransport, !machine.state.permitsSending,
           let enteredAt = stateEnteredAt, now - enteredAt >= configuration.handshakeTimeout {
            await fail(with: .timedOut, generation: generation)
        }

        // Only sweep while a connection is actually up. Sweeping mid-teardown would charge an
        // attempt against messages the disconnect path is about to requeue anyway, and an entry
        // sitting at the attempt ceiling would dead-letter a cycle early — losing a message to
        // bookkeeping rather than to the network.
        guard machine.state.holdsTransport else { return }
        let expired = outbox.expireInFlight(timeout: configuration.ackTimeout, now: now)
        for id in expired.deadLettered {
            metrics.deadLettered += 1
            emit(.messageDeadLettered(id: id, reason: .attemptsExhausted))
        }
        if !expired.requeued.isEmpty || !expired.deadLettered.isEmpty {
            await drainOutbox()
        }
    }

    public func snapshot() -> SessionSnapshot {
        let retryIn: TimeInterval? = backoffDeadline.map { max(0, $0 - clock.now()) }
        return SessionSnapshot(
            state: machine.state,
            pending: outbox.pending,
            inFlight: outbox.inFlight,
            deadLetters: outbox.deadLetters,
            inbound: inboundHistory,
            metrics: metrics,
            retryIn: retryIn,
            consecutiveFailures: consecutiveFailures,
            lastColdStart: lastColdStart
        )
    }

    /// Seeds persisted cursors on launch so a cold start does not re-admit already-read history.
    ///
    /// Each cursor carries **how old it is**, not when it was written. That is not a stylistic
    /// choice: this session runs on a monotonic clock, which resets on every launch, so an absolute
    /// timestamp persisted by a previous process is meaningless here. Age is the only thing that
    /// survives, and age is precisely what the resume-vs-cold-start fork needs — restoring a
    /// three-day-old cursor as if it were written a moment ago would make every relaunch attempt a
    /// resume the server cannot honour, which is exactly the failure mode that fork exists to
    /// prevent.
    public func restore(_ cursors: [ConversationID: PersistedCursor]) {
        let now = clock.now()
        for (conversation, cursor) in cursors {
            ledger.record(
                conversation: conversation,
                sequence: cursor.sequence,
                at: now - max(0, cursor.age)
            )
        }
        deduplicator.seed(highWaterMarks: cursors.mapValues(\.sequence))
    }

    // MARK: Transition plumbing

    private func apply(_ outcome: TransitionOutcome) async {
        guard !outcome.wasIgnored else {
            metrics.illegalTransitions += 1
            emit(.illegalTransition(description: outcome.ignoredReason ?? "unknown"))
            return
        }
        if outcome.didChangeState {
            stateEnteredAt = clock.now()
            emit(.stateChanged(from: outcome.from, to: outcome.to))
        }
        for effect in outcome.effects {
            await perform(effect)
        }
    }

    private func perform(_ effect: SessionEffect) async {
        switch effect {
        case .openTransport:
            generation += 1
            metrics.connectAttempts += 1
            let issued = generation
            sideTasks.removeAll { $0.isCancelled }
            sideTasks.append(Task { [weak self] in
                guard let self else { return }
                await self.dial(generation: issued)
            })

        case .sendHandshake:
            let issued = generation
            sideTasks.append(Task { [weak self] in
                guard let self else { return }
                await self.transmit(.handshake(token: self.token()), generation: issued)
            })

        case .sendResume:
            await performResume()

        case .drainOutbox:
            consecutiveFailures = 0
            await drainOutbox()

        case .requeueInFlight:
            let moved = outbox.requeueAllInFlight()
            if !moved.isEmpty {
                emit(.redeliveryScheduled(count: moved.count))
            }

        case .closeTransport:
            // Bumping the generation here is what actually severs the old connection: any frame
            // or completion still in flight from it now fails its guard and is discarded.
            generation += 1
            pumpTask?.cancel()
            pumpTask = nil
            for task in sideTasks { task.cancel() }
            sideTasks.removeAll()
            await transport.close()

        case .scheduleBackoff:
            let delay = pendingBackoffDelay ?? configuration.backoff.ceiling(forAttempt: 0)
            pendingBackoffDelay = nil
            backoffDeadline = clock.now() + delay
            emit(.backoffScheduled(delay: delay, attempt: consecutiveFailures))

        case .park:
            backoffDeadline = nil
            emit(.parked(reason: "retry budget exhausted or non-retryable failure after \(consecutiveFailures) attempt(s)"))
        }
    }

    private nonisolated func token() -> String { authToken }

    // MARK: I/O

    private func dial(generation issued: Int) async {
        do {
            let stream = try await transport.open()
            guard issued == generation else {
                // A socket we already gave up on finished dialing. Drop it on the floor — and
                // deliberately do NOT call `transport.close()` here. `close()` is not
                // connection-scoped: by the time this branch runs, the transport is holding a
                // *newer* connection, so closing would tear down the live one and cause a
                // spurious reconnect. Opening a new connection is what supersedes the old one.
                return
            }
            attach(stream, generation: issued)
            await apply(machine.handle(.transportOpened))
        } catch {
            await fail(with: Self.failure(from: error), generation: issued)
        }
    }

    private func attach(_ stream: AsyncStream<InboundFrame>, generation issued: Int) {
        pumpTask?.cancel()
        pumpTask = Task { [weak self] in
            for await frame in stream {
                guard let self else { return }
                await self.ingest(frame, generation: issued)
            }
            guard let self else { return }
            await self.streamEnded(generation: issued)
        }
    }

    private func transmit(_ frame: OutboundFrame, generation issued: Int) async {
        guard issued == generation else { return }
        do {
            try await transport.send(frame)
        } catch {
            await fail(with: Self.failure(from: error), generation: issued)
        }
    }

    private func performResume() async {
        let now = clock.now()
        let decision = ledger.decide(now: now, maxResumeAge: configuration.maxResumeAge)
        switch decision {
        case let .resume(cursors):
            let issued = generation
            await transmit(.resume(cursors: cursors), generation: issued)
        case let .coldStart(reason):
            // Nothing to replay from. Skip the resume round-trip entirely and let the app
            // refetch history through its normal paginated API.
            metrics.coldStarts += 1
            lastColdStart = reason
            ledger.forget(ledger.expiredConversations(now: now, maxResumeAge: configuration.maxResumeAge))
            emit(.coldStartRequired(reason: reason))
            await apply(machine.handle(.resumeFinished))
        }
    }

    private func drainOutbox() async {
        guard machine.state.permitsSending else { return }
        let batch = outbox.nextSendable(inFlightWindow: configuration.inFlightWindow)
        guard !batch.isEmpty else { return }
        let issued = generation
        for entry in batch {
            // Re-checked on EVERY iteration, not hoisted. `transmit` below is a real suspension
            // point, and a `.closed` frame arriving during it runs the disconnect path —
            // bumping the generation and sweeping the outbox with `requeueAllInFlight()`.
            // Marking a later entry in-flight after that sweep would strand it: nothing would
            // ever send it, it would block its conversation and consume window budget, and its
            // inflated attempt count could dead-letter it early. That is silent message loss in
            // the one component whose entire purpose is not losing messages.
            guard issued == generation, machine.state.permitsSending else { return }
            // Re-read per iteration too: a hoisted timestamp gives later entries an artificially
            // early `sentAt` and therefore a shortened effective ack timeout.
            let now = clock.now()
            guard outbox.markInFlight(entry.id, at: now) else { continue }
            // `entry` is a snapshot taken before `markInFlight` bumped the counter, so the
            // attempt number now on the wire is one higher. >1 means this is a redelivery.
            let attempt = entry.attempts + 1
            metrics.sent += 1
            if attempt > 1 { metrics.redelivered += 1 }
            emit(.messageSent(id: entry.id, attempt: attempt))
            await transmit(
                .message(id: entry.id, conversation: entry.conversation, body: entry.body),
                generation: issued
            )
        }
    }

    // MARK: Inbound

    private func ingest(_ frame: InboundFrame, generation issued: Int) async {
        guard issued == generation else { return }
        switch frame {
        case let .handshakeAccepted(resumable):
            metrics.handshakes += 1
            if !resumable && !ledger.isEmpty {
                metrics.coldStarts += 1
                // Distinct from `.serverRejectedResume`: here the server never offered
                // resumability, so the client never asked. Different server behaviour, different
                // thing to investigate — collapsing them into one reason would make the metric
                // useless for telling which one is happening.
                lastColdStart = .serverDeclinedAtHandshake
                emit(.coldStartRequired(reason: .serverDeclinedAtHandshake))
            }
            await apply(machine.handle(.handshakeAccepted(resumable: resumable)))

        case .resumeComplete:
            metrics.resumes += 1
            emit(.resumeCompleted(conversations: ledger.count))
            await apply(machine.handle(.resumeFinished))

        case let .resumeRejected(reason):
            metrics.coldStarts += 1
            lastColdStart = .serverRejectedResume(reason)
            ledger.forget(Array(ledger.highWaterMarks().keys))
            emit(.coldStartRequired(reason: .serverRejectedResume(reason)))
            await apply(machine.handle(.resumeFinished))

        case let .ack(id):
            if let entry = outbox.acknowledge(id) {
                metrics.acked += 1
                emit(.messageDelivered(id: id, attempts: entry.attempts))
            }
            await drainOutbox()

        case let .nack(id, retryable, reason):
            switch outbox.fail(id, retryable: retryable) {
            case let .deadLettered(deadLetterReason):
                metrics.deadLettered += 1
                emit(.messageDeadLettered(id: id, reason: deadLetterReason))
            case .requeued:
                emit(.messageRejected(id: id, reason: reason))
            case .unknown:
                break
            }
            await drainOutbox()

        case let .message(message):
            receive(message)

        case let .closed(failure):
            await fail(with: failure, generation: issued)
        }
    }

    private func receive(_ message: InboundMessage) {
        switch deduplicator.inspect(message) {
        case .accepted:
            admit(message)
        case let .acceptedWithGap(missing):
            metrics.gapsDetected += 1
            emit(.gapDetected(conversation: message.conversation, missing: missing))
            admit(message)
        case .duplicate:
            metrics.inboundDuplicates += 1
            emit(.duplicateSuppressed(id: message.id))
        case let .stale(highWater):
            metrics.inboundStale += 1
            emit(.staleSuppressed(
                conversation: message.conversation,
                sequence: message.sequence,
                highWater: highWater
            ))
        }
    }

    private func admit(_ message: InboundMessage) {
        metrics.inboundAccepted += 1
        ledger.record(
            conversation: message.conversation,
            sequence: message.sequence,
            at: clock.now()
        )
        inboundHistory.append(message)
        if inboundHistory.count > configuration.inboundHistoryLimit {
            inboundHistory.removeFirst(inboundHistory.count - configuration.inboundHistoryLimit)
        }
        emit(.messageReceived(message))
    }

    private func streamEnded(generation issued: Int) async {
        guard issued == generation else { return }
        guard machine.state.holdsTransport else { return }
        await fail(with: .transportUnavailable("inbound stream ended"), generation: issued)
    }

    // MARK: Failure

    private func fail(with failure: SessionFailure, generation issued: Int) async {
        guard issued == generation else { return }
        consecutiveFailures += 1

        guard failure.isRetryable,
              let delay = configuration.backoff.delay(
                  forAttempt: consecutiveFailures - 1,
                  jitter: jitter,
                  serverHint: failure.serverRequestedDelay
              )
        else {
            await apply(machine.handle(.retryBudgetExhausted(failure)))
            return
        }
        pendingBackoffDelay = delay
        await apply(machine.handle(.failed(failure)))
    }

    private static func failure(from error: any Error) -> SessionFailure {
        (error as? SessionFailure) ?? .transportUnavailable(String(describing: error))
    }

    private func emit(_ event: SessionEvent) {
        broadcaster.yield(event)
    }
}
