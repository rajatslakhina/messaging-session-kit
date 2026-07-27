import Foundation

/// Two-layer inbound admission control: exact-ID replay suppression plus per-conversation
/// sequence ordering.
///
/// ## Why two layers and not one
///
/// They catch genuinely different failures, and each is blind to the other's:
///
/// - **Exact ID** catches *our own* redeliveries. When an ack is lost, the client resends the
///   same client-generated ID; a server that broadcasts on receipt will echo it twice. Sequence
///   numbers cannot catch this — the second copy legitimately carries a higher sequence.
/// - **Per-conversation sequence** catches *server-side* replay and reordering. After a resume,
///   servers commonly replay from a slightly stale cursor and re-send messages the client
///   already has, with IDs the client has long since evicted from a bounded ID set. Sequence
///   comparison catches those in O(1) and with no memory growth at all.
///
/// Shipping only the ID set gives duplicate bubbles after every resume. Shipping only the
/// sequence check gives duplicate bubbles after every lost ack.
///
/// ## Bounded by construction
///
/// The ID set is a fixed-capacity FIFO. An unbounded "seen messages" set is a memory leak with
/// a long fuse: it looks fine in a 30-second QA session and is hundreds of megabytes in a
/// power user's week-long session. Bounding it is safe precisely *because* the sequence layer
/// covers the long-tail replay case that eviction would otherwise expose.
public struct InboundDeduplicator: Sendable {

    public enum Verdict: Hashable, Sendable {
        /// Novel and exactly in order.
        case accepted
        /// Novel, but sequences were skipped — the client is missing history and should
        /// backfill. `missing` is capped; see `maxReportableGap`.
        case acceptedWithGap(missing: Int)
        /// This exact message ID was seen recently. Our own redelivery, almost always.
        case duplicate
        /// Sequence at or below the high-water mark: server replay or out-of-order arrival.
        case stale(highWater: UInt64)
    }

    /// Gap reports are clamped so a corrupt or hostile sequence number (say `UInt64.max`) turns
    /// into a large-but-finite integer instead of an allocation the device cannot survive.
    public static let maxReportableGap = 10_000

    private var seenOrder: [ClientMessageID] = []
    private var seen: Set<ClientMessageID> = []
    private var highWater: [ConversationID: UInt64] = [:]

    public let capacity: Int

    public init(capacity: Int) {
        self.capacity = max(1, capacity)
    }

    public var trackedIDCount: Int { seen.count }
    public var trackedConversations: Int { highWater.count }

    public func highWater(for conversation: ConversationID) -> UInt64? {
        highWater[conversation]
    }

    public mutating func inspect(_ message: InboundMessage) -> Verdict {
        // ID check first: a redelivery is a duplicate even if it arrives with a fresh sequence,
        // and reporting it as `.stale` would be actively misleading in diagnostics.
        if seen.contains(message.id) { return .duplicate }

        guard let water = highWater[message.conversation] else {
            // First message ever seen for this conversation. Any sequence is acceptable —
            // the client has no basis to call it a gap, because it never had the earlier
            // history in the first place. Cold-start backfill is a separate concern.
            admit(message)
            highWater[message.conversation] = message.sequence
            return .accepted
        }

        guard message.sequence > water else {
            return .stale(highWater: water)
        }

        // Safe: `message.sequence > water`, so this subtraction cannot underflow.
        let skipped = message.sequence - water - 1
        admit(message)
        highWater[message.conversation] = message.sequence

        guard skipped > 0 else { return .accepted }
        let clamped = Int(min(skipped, UInt64(Self.maxReportableGap)))
        return .acceptedWithGap(missing: clamped)
    }

    /// Seeds the high-water marks from persisted cursors so a cold launch does not re-admit
    /// history the user already read.
    public mutating func seed(highWaterMarks: [ConversationID: UInt64]) {
        for (conversation, sequence) in highWaterMarks {
            let existing = highWater[conversation] ?? 0
            highWater[conversation] = max(existing, sequence)
        }
    }

    private mutating func admit(_ message: InboundMessage) {
        seen.insert(message.id)
        seenOrder.append(message.id)
        guard seenOrder.count > capacity else { return }
        let overflow = seenOrder.count - capacity
        // `overflow` is derived from a count that is strictly greater than `capacity >= 1`,
        // so the prefix is always a valid, non-empty range of the array.
        let evicted = seenOrder.prefix(overflow)
        for id in evicted { seen.remove(id) }
        seenOrder.removeFirst(overflow)
    }
}
