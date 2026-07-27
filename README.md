# MessagingSessionKit

**`webSocket.send(message)` returned without throwing. Your message is still gone.**

That one sentence is the whole reason this package exists. A successful send means the bytes left
the process — nothing more. It does not mean the server stored the message, and it certainly does
not mean the message survived the user walking into a lift two hundred milliseconds later. A chat
client that treats the send call as its delivery guarantee loses messages on every flaky
connection, and loses them *invisibly*, because the UI already drew the bubble.

MessagingSessionKit is the client-side session layer that closes that gap: a connection lifecycle
you can reason about, an acknowledgement-driven outbox, ordering that survives reconnects, and
inbound replay suppression — as ~2,050 lines of dependency-free Swift 6 with **71 tests and no
network required to run them**.

---

## Why this matters

Realtime messaging is a staple of senior and staff iOS system design interviews, and it is one of
the few features where the naive implementation is *convincingly* wrong: it works perfectly on
office WiFi and fails only for the users you cannot observe. The interesting engineering is not
the socket. It is everything around the socket:

| The question | The naive answer | What this package does |
|---|---|---|
| When is a message delivered? | when `send()` returns | when the server **acks it by client-generated ID** |
| What happens on reconnect? | reconnect and hope | requeue in-flight, resume from per-conversation cursors, or explicitly cold-start |
| What if an ack is lost? | the message is stuck forever | ack-timeout sweep → redelivery → server-side idempotent receipt |
| What keeps messages in order? | the socket does | at most **one in-flight message per conversation**, preserved across reconnects |
| What if the server is down? | retry forever | full-jitter exponential backoff with a **hard budget**, then park |
| What if the server is *hung*? | nothing — backoff never runs | a **handshake watchdog**: a half-open socket never fails, so nothing else would ever notice |
| What bounds memory? | nothing | bounded outbox with a named overflow policy, bounded dedup window, bounded dead-letter list |
| What if a frame arrives in the wrong state? | `if` statements, eventually a crash | a total state machine; illegal transitions are **counted as a metric**, never fatal |

Every row is enforced by a test in this repository.

---

## Architecture

```
┌────────────────────────────────────────────────────────────────┐
│ Feature layer — SwiftUI views, view models                     │  consumes SessionEvent
├────────────────────────────────────────────────────────────────┤
│ MessageSession (actor — all session state, and nowhere else)   │  orchestration + generation guard
├──────────────┬──────────────┬─────────────────┬────────────────┤
│ StateMachine │ Outbox       │ Deduplicator    │ ResumeLedger   │  pure, synchronous policy
│ (transitions │ (at-least-   │ (ID replay +    │ (cursors +     │  no clock, no I/O,
│  → effects)  │  once, FIFO) │  sequence gaps) │  cold-start)   │  no concurrency
├──────────────┴──────────────┴─────────────────┴────────────────┤
│ MessageTransport (protocol)                                    │  the only I/O in the package
└────────────────────────────────────────────────────────────────┘
```

**The split is the architecture.** Everything in the policy row is a `struct`: given the same
inputs it produces the same outputs, forever. All *session* state — the queue, the cursors, the
connection lifecycle — lives in exactly one actor. That is what makes a system this stateful testable at all — the interesting
logic is exercised with plain synchronous assertions, and the actor is left with orchestration thin
enough to read in one sitting.

The state machine returns **effects as values** rather than performing I/O:

```swift
var machine = ConnectionStateMachine(state: .active)
let outcome = machine.handle(.failed(.transportUnavailable("radio")))

outcome.to      // .backingOff
outcome.effects // [.closeTransport, .requeueInFlight, .scheduleBackoff]
```

That ordering is asserted in a test, and it is load-bearing: arming the retry *before* recovering
the in-flight messages lets a fast reconnect drain an outbox that is still missing everything the
dead socket was carrying.

---

## Design decisions, and what was rejected

### 1. Client-generated message IDs — not server-assigned

**Decision.** The client mints a UUID at compose time; it is the identity used for acks,
redelivery, and deduplication end to end.

**Why.** It is the only thing that makes the send path idempotent. A redelivery after a lost ack
carries the *same* ID, so the server recognises it as a duplicate instead of double-posting.

**Rejected: server-assigned IDs.** By the time the server has assigned one, the write has already
happened — there is nothing left to deduplicate. Every "message posted twice" bug in a chat product
traces back to this decision being made the other way.

### 2. At most one in-flight message per conversation

**Decision.** The outbox permits a global in-flight window (flow control) but only one unacked
message per conversation (ordering).

**Why.** With two in flight, a redelivery of the first after a lost ack lands *after* the second,
and the user watches their own messages reorder themselves.

**Rejected: a global window only.** Higher throughput, but ordering becomes probabilistic — which
is unacceptable for user-authored text. **Rejected: fully serial sending.** Correct, but one slow
conversation head-of-line-blocks every other one on the socket.

**Trade-off accepted:** per-conversation throughput is capped at one round-trip. For chat, where a
human types a few messages per minute, that ceiling is never the binding constraint.

### 3. Full-jitter backoff with a hard retry budget

**Decision.** `delay = random(0, min(cap, base · 2^attempt))`, capped attempts, then `parked`.

**Why.** When a server drops, every connected device begins its backoff at the same instant.
Undithered exponential backoff keeps a fleet synchronised forever — the recovering server is hit by
the same thundering herd on every wave. Full jitter spreads retries across the whole window on the
*first* wave.

**Rejected: infinite retries.** A client that never gives up is a client still hammering a dead
endpoint at 3am on a flat battery. `parked` is terminal until the app — which knows about
foregrounding, a fresh token, or a user tapping *try again* — explicitly overrules it.

### 4. Two layers of inbound deduplication, not one

**Decision.** A bounded exact-ID window **and** per-conversation sequence high-water marks.

**Why.** They catch different failures and each is blind to the other's. Exact-ID catches *our own*
redeliveries (which legitimately carry a higher sequence, so the sequence check cannot see them).
Sequence comparison catches *server* replay after a resume — messages whose IDs were evicted from a
bounded window long ago.

**Rejected: an unbounded seen-ID set.** It is a memory leak with a long fuse: fine in a 30-second QA
pass, hundreds of megabytes in a power user's week-long session. Bounding the ID window is safe
precisely *because* the sequence layer covers the long-tail case that eviction exposes.

### 5. Resume vs. cold start as an explicit fork

**Decision.** On reconnect the session consults cursor age and chooses: replay from cursors, or
declare a cold start and let the app refetch through its normal paginated API. Expiry is evaluated
**per conversation**, so one dormant thread cannot sink the resume for twenty active ones.

**Rejected: always resume.** Silently drops everything past the server's retention window — the
user's history acquires a hole nobody notices. **Rejected: always cold-start.** Burns bandwidth and
flickers the UI on every subway reconnect.

### 6. A watchdog on the handshake, not just on acks

**Decision.** `.connecting`, `.authenticating` and `.resuming` each have a deadline. Blowing it
raises `.timedOut` and drops into the normal backoff path.

**Why.** The half-open socket is *the* characteristic realtime failure: TCP is alive, the peer will
never answer, and nothing throws. Backoff cannot help, because backoff only runs after something
has failed — and a hung server never fails. Without a watchdog the session sits in a send-blocked
state forever, emitting no event and no metric. This is the failure mode that produces "the app
just stopped receiving messages and I had to force-quit it".

**Rejected: relying on the transport's own timeouts.** `URLSession`'s timeouts cover a request, not
a protocol handshake that the server accepted and then abandoned.

### 7. Time is injected; the session is `tick()`-driven

**Decision.** Ack timeouts and backoff deadlines are evaluated when the app calls `tick()`, reading
an injected `SessionClock`.

**Why.** An internal `Task.sleep` would make ack-timeout tests take real seconds and make backoff
tests flaky on a loaded CI box. Here the app drives it from a timer and the tests drive it from a
`ManualClock` — the same code path, with zero timing dependence.

**Trade-off accepted:** the caller must schedule `tick()`. In exchange, every timing-sensitive
guarantee in this package is verified deterministically in under a third of a second.

### 8. Linear scan over a bounded array, not a parallel index

**Decision.** Outbox lookups scan an array rather than maintaining an id→index dictionary.

**Why.** With capacity in the low hundreds, the scan is a handful of pointer comparisons. The
dictionary is O(1) but adds an invariant that must hold across eleven mutating methods — and in
queue code, that class of desync bug costs far more than the scan it saves. Documented, measured,
and revisitable if capacity ever grows by an order of magnitude.

---

## Generation guarding

Every connection attempt increments a generation counter. Every asynchronous continuation — a socket
that finished dialing, a frame arriving on a stream, a send completing — carries the generation it
was issued under and is discarded if it no longer matches.

This fixes a specific, extremely common bug. A user backgrounds the app mid-handshake. The session
tears down and reconnects. The *first* socket's dial then completes and hands back a stream — and
without a guard the session cheerfully attaches to a connection it already abandoned, ending up with
two live streams, duplicate acks, and an outbox draining twice. The guard makes stale completions a
no-op by construction rather than by hoping the ordering never happens.

---

## Using it

```swift
let transport = InMemoryTransport(faults: .perfect)   // swap for your URLSessionWebSocketTask
let session = MessageSession(configuration: .default, transport: transport)

Task {
    // A fresh, independent stream per subscriber. Cancelling one does not silence the others —
    // a shared AsyncStream would be finished for good the first time any consumer went away.
    for await event in session.makeEventStream() {
        switch event {
        case let .messageReceived(message):        render(message)
        case let .messageDelivered(id, attempts):  markSent(id, attempts: attempts)
        case let .gapDetected(conversation, n):    backfill(conversation, missing: n)
        case let .coldStartRequired(reason):       refetchHistory(because: reason)
        default: break
        }
    }
}

await session.start()
await session.send("hello", to: ConversationID("general"))
```

Then call `await session.tick()` from a timer (the demo app uses ~10 Hz) to drive ack timeouts and
backoff expiry.

### Bringing your own transport

Conform to one protocol; the package depends on no networking type at all.

```swift
public protocol MessageTransport: Sendable {
    func open() async throws -> AsyncStream<InboundFrame>   // one stream per connection
    func send(_ frame: OutboundFrame) async throws
    func close() async
}
```

The one-stream-per-connection rule is what makes the generation guard sound.

---

## Fault injection

`InMemoryTransport` ships with a small but honest simulated server — it models idempotent receipt by
client ID and a per-conversation sequence counter with replayable history, which is what makes
resume, gap detection, and the cold-start fork demonstrable rather than theoretical.

```swift
FaultPlan(
    failNextOpens: 3,                  // dial failures
    dropAckEveryNth: 4,                // the message lands; the ack does not
    dropConnectionAfterMessages: 2,    // kill the socket mid-send
    rejectResume: true,                // force a cold start
    permanentlyRejectedIDs: [id],      // non-retryable nack
    skipSequenceEveryNth: 5            // a broadcast the client never receives
)
```

---

## Running the tests

```bash
git clone https://github.com/rajatslakhina/messaging-session-kit.git
cd messaging-session-kit
swift test
```

No simulator, no server, no network. **71 tests in well under a second.**

```
Executed 71 tests, with 0 failures (0 unexpected) in 0.445 seconds
```

The suite is deliberately weighted toward the cases that crash or corrupt rather than the happy
path:

- `pow(2, 10_000)` overflowing backoff to `+inf` and producing a NaN deadline
- `UInt64.max` sequence jumps overflowing gap arithmetic
- `dropOldest` refusing to evict an in-flight message (which would leave the server holding a
  message the client has forgotten, and the ack bookkeeping permanently wrong)
- unknown, duplicate, and late acks
- `markInFlight` on an already-in-flight message, which would break ordering
- the full 63-pair `(state, event)` matrix, with the legal set pinned down longhand: 18 legal, and
  the other **45 asserted to be ignored with no state change and no effects**, never fatal. Counting
  ignored pairs is not enough — that still passes when a regression makes an illegal pair legal
- zero and negative values for **every** configuration knob, clamped rather than trapped
- redelivery composing with server-side idempotency into exactly one message in the thread
- a socket that opens and then never answers, caught by the handshake watchdog
- a resume declined at handshake vs. one rejected *after* the client asked — different code paths
- a restored cursor's age deciding resume vs. cold start, in both directions
- one event subscriber cancelling without silencing the others
- a dial that completes *after* the session abandoned it — asserted not to disturb the live
  connection, which is the generation guard's whole reason to exist
- an *ignored* event (`revive()` during a backoff) asserted to leave session bookkeeping untouched,
  because clearing an armed retry deadline on a transition the machine refused disables reconnection
  permanently and silently

---

## Honest statement of what was verified

- `swift build` — **clean, zero warnings**, Swift 6.0.3, Swift 6 language mode (strict concurrency).
- `swift test` — **71/71 passing**, re-run from a clean `.build` and then three times consecutively
  to check for flakiness.
- The newest regression test was **mutation-checked**: the bug it guards was deliberately
  reintroduced and the test failed on all three assertions, including the permanent stall it exists
  to catch. A regression test that has never seen its own bug is a guess.
- Static audit of `Sources/`: **zero force-unwraps**, zero implicitly-unwrapped optionals, zero
  `try!` / `as!`, zero `fatalError` / `precondition`, zero literal-index subscripting.
- Built and tested on Linux (aarch64) — which is exactly the point of the transport being a
  protocol: the entire delivery-semantics suite runs with no Apple platform in the loop.

**Not verified.** Two separate things, kept separate on purpose:

- The companion demo app's target has **never been compiled**. `swiftc -parse` confirms its single
  source file is syntactically valid, but that is a syntax check, not a build — Xcode has never
  resolved the remote package reference, so the app-to-library integration is unproven at the
  compiler level.
- It has **not been launched on a Simulator** either. The build pipeline screenshots the machine
  before attempting it and aborts if anything unrelated is open; on this run Xcode was holding an
  active, unrelated project mid-edit, so it aborted. No screenshots have been mocked up to paper
  over that.

---

## Runnable demo

**[messaging-session-kit-demo-app](https://github.com/rajatslakhina/messaging-session-kit-demo-app)**
— an iOS app that consumes this package as a **remote** Swift Package dependency (branch `main`),
exactly as any external consumer would. Drop the socket mid-send, start losing acks, and watch the
outbox refuse to lose anything while duplicate suppression keeps the thread clean.

The two repositories are deliberately split: a library that carries its own demo target has never
once been consumed the way a real client consumes it, so the integration is unproven. Resolving it
by published git URL from a separate project *will* prove it on every build — including the first
one, which, per the verification note above, has not happened yet.

---

## License

MIT — see [LICENSE](LICENSE).
