package io.github.erikmartino.kafka.logging;

import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Analyzes rebalance events and produces deep root-cause diagnostics.
 *
 * <p>Instead of just labeling a rebalance, this class traces the causal chain
 * by correlating multiple signals observed over time. For example:</p>
 * <ul>
 *   <li>"Coordinator changed" is never the root cause — the diagnostics will
 *       explain that a broker restarted, became overloaded, or a
 *       __consumer_offsets partition was migrated.</li>
 *   <li>"Consumer kicked out" is explained with the full sequence: what the
 *       consumer was doing (processing records? blocked on I/O?), what the
 *       broker saw (missed heartbeat? exceeded poll interval?), and what
 *       the user should check (GC logs? thread dumps? network?).</li>
 * </ul>
 *
 * <p>The diagnostics track signals across multiple rebalances to detect
 * patterns (e.g., repeated poll timeouts suggesting a systemic processing
 * bottleneck).</p>
 */
public class RebalanceDiagnostics {

    private final String groupId;

    // Configuration thresholds (set from consumer config)
    private Duration maxPollInterval = Duration.ofMinutes(5);
    private Duration sessionTimeout = Duration.ofSeconds(45);
    private int maxPollRecords = 500;

    // Observable signals
    private volatile Instant lastPollTime;
    private volatile Instant lastHeartbeatTime;
    private volatile Instant lastRebalanceTime;
    private volatile Instant lastRecordProcessedTime;
    private volatile int lastKnownMemberCount = -1;
    private volatile int lastKnownGenerationId = -1;
    private volatile int coordinatorNodeId = -1;
    private volatile String coordinatorHost;
    private volatile Set<String> lastKnownSubscription = Set.of();
    private volatile String groupInstanceId;
    private volatile long lastBatchSize = -1;
    private volatile Duration lastBatchProcessingTime;
    private volatile boolean hadRecentNetworkError;
    private volatile String lastNetworkError;
    private volatile Instant lastNetworkErrorTime;

    // History for pattern detection
    private final Map<RebalanceCause, Integer> causeCounts = new ConcurrentHashMap<>();
    private final List<RebalanceEvent> recentEvents = new ArrayList<>();
    private static final int MAX_HISTORY = 50;

    public RebalanceDiagnostics(String groupId) {
        this.groupId = groupId;
    }

    // --- Configuration ---

    public void setMaxPollInterval(Duration maxPollInterval) {
        this.maxPollInterval = maxPollInterval;
    }

    public void setSessionTimeout(Duration sessionTimeout) {
        this.sessionTimeout = sessionTimeout;
    }

    public void setMaxPollRecords(int maxPollRecords) {
        this.maxPollRecords = maxPollRecords;
    }

    public void setGroupInstanceId(String groupInstanceId) {
        this.groupInstanceId = groupInstanceId;
    }

    // --- Signal recording ---

    public void recordPoll() {
        lastPollTime = Instant.now();
    }

    public void recordHeartbeat() {
        lastHeartbeatTime = Instant.now();
    }

    public void recordSubscription(Set<String> topics) {
        lastKnownSubscription = Set.copyOf(topics);
    }

    public void recordCoordinator(int nodeId, String host) {
        coordinatorNodeId = nodeId;
        coordinatorHost = host;
    }

    public void recordCoordinator(int nodeId) {
        recordCoordinator(nodeId, null);
    }

    public void recordBatchProcessed(long batchSize, Duration processingTime) {
        lastBatchSize = batchSize;
        lastBatchProcessingTime = processingTime;
        lastRecordProcessedTime = Instant.now();
    }

    public void recordNetworkError(String error) {
        hadRecentNetworkError = true;
        lastNetworkError = error;
        lastNetworkErrorTime = Instant.now();
    }

    public void clearNetworkError() {
        hadRecentNetworkError = false;
    }

    // --- Diagnosis ---

    /**
     * Analyzes a rebalance event and returns a {@link RebalanceEvent} with
     * deep root-cause diagnostics.
     *
     * @param revokedPartitions   partitions being revoked (empty on first join)
     * @param assignedPartitions  partitions being assigned
     * @param allPartitions       all partitions after the rebalance
     * @param newMemberCount      number of members in the group after rebalance (-1 if unknown)
     * @param generationId        the new generation ID (-1 if unknown)
     * @param newCoordinatorId    the coordinator node ID (-1 if unknown)
     * @param newCoordinatorHost  the coordinator host (null if unknown)
     * @param currentSubscription the current topic subscription (null if unknown)
     * @param reason              the rebalance reason string from Kafka (null if unavailable)
     */
    public RebalanceEvent diagnose(
            Collection<TopicPartition> revokedPartitions,
            Collection<TopicPartition> assignedPartitions,
            Collection<TopicPartition> allPartitions,
            int newMemberCount,
            int generationId,
            int newCoordinatorId,
            String newCoordinatorHost,
            Set<String> currentSubscription,
            String reason) {

        Instant now = Instant.now();

        Duration sinceLastRebalance = lastRebalanceTime != null
                ? Duration.between(lastRebalanceTime, now) : null;
        Duration sinceLastPoll = lastPollTime != null
                ? Duration.between(lastPollTime, now) : null;
        Duration sinceLastHeartbeat = lastHeartbeatTime != null
                ? Duration.between(lastHeartbeatTime, now) : null;

        // --- Determine cause with deep analysis ---

        RebalanceCause cause;
        String causeDetail;

        if (lastRebalanceTime == null) {
            cause = RebalanceCause.INITIAL_JOIN;
            causeDetail = buildInitialJoinDetail(newMemberCount, generationId);

        } else if (sinceLastPoll != null && sinceLastPoll.compareTo(maxPollInterval) > 0) {
            cause = RebalanceCause.POLL_TIMEOUT;
            causeDetail = buildPollTimeoutDetail(sinceLastPoll);

        } else if (sinceLastHeartbeat != null && sinceLastHeartbeat.compareTo(sessionTimeout) > 0) {
            cause = RebalanceCause.SESSION_TIMEOUT;
            causeDetail = buildSessionTimeoutDetail(sinceLastHeartbeat);

        } else if (currentSubscription != null && !currentSubscription.equals(lastKnownSubscription)
                && !lastKnownSubscription.isEmpty()) {
            cause = RebalanceCause.SUBSCRIPTION_CHANGED;
            causeDetail = buildSubscriptionChangedDetail(currentSubscription);

        } else if (newCoordinatorId >= 0 && coordinatorNodeId >= 0
                && newCoordinatorId != coordinatorNodeId) {
            cause = RebalanceCause.COORDINATOR_CHANGED;
            causeDetail = buildCoordinatorChangedDetail(newCoordinatorId, newCoordinatorHost,
                    sinceLastRebalance);

        } else if (newMemberCount > 0 && lastKnownMemberCount > 0) {
            if (newMemberCount > lastKnownMemberCount) {
                cause = RebalanceCause.MEMBER_JOINED;
                causeDetail = buildMemberJoinedDetail(newMemberCount);
            } else if (newMemberCount < lastKnownMemberCount) {
                // Distinguish graceful leave from timeout by checking timing
                var memberLostResult = diagnoseMemberLost(sinceLastRebalance, newMemberCount);
                cause = memberLostResult.cause;
                causeDetail = memberLostResult.detail;
            } else if (groupInstanceId != null) {
                cause = RebalanceCause.STATIC_MEMBER_REJOIN;
                causeDetail = buildStaticMemberRejoinDetail();
            } else {
                cause = inferFromReasonStringDeep(reason);
                causeDetail = reason != null ? buildReasonStringDetail(reason) : null;
            }
        } else {
            cause = inferFromReasonStringDeep(reason);
            causeDetail = reason != null ? buildReasonStringDetail(reason) : null;
        }

        // --- Build the event ---

        var event = RebalanceEvent.builder()
                .groupId(groupId)
                .timestamp(now)
                .cause(cause)
                .causeDetail(causeDetail)
                .timeSinceLastRebalance(sinceLastRebalance)
                .timeSinceLastPoll(sinceLastPoll)
                .revokedPartitions(revokedPartitions)
                .assignedPartitions(assignedPartitions)
                .resultingPartitions(allPartitions)
                .memberCountBefore(lastKnownMemberCount)
                .memberCountAfter(newMemberCount)
                .generationId(generationId)
                .build();

        // --- Update state for next diagnosis ---

        lastRebalanceTime = now;
        if (newMemberCount > 0) lastKnownMemberCount = newMemberCount;
        if (generationId > 0) lastKnownGenerationId = generationId;
        if (newCoordinatorId >= 0) {
            coordinatorNodeId = newCoordinatorId;
            if (newCoordinatorHost != null) coordinatorHost = newCoordinatorHost;
        }
        if (currentSubscription != null) lastKnownSubscription = Set.copyOf(currentSubscription);
        causeCounts.merge(cause, 1, Integer::sum);
        synchronized (recentEvents) {
            recentEvents.add(event);
            if (recentEvents.size() > MAX_HISTORY) {
                recentEvents.remove(0);
            }
        }
        hadRecentNetworkError = false;

        return event;
    }

    /** Convenience overload without coordinator host. */
    public RebalanceEvent diagnose(
            Collection<TopicPartition> revokedPartitions,
            Collection<TopicPartition> assignedPartitions,
            Collection<TopicPartition> allPartitions,
            int newMemberCount,
            int generationId,
            int newCoordinatorId,
            Set<String> currentSubscription,
            String reason) {
        return diagnose(revokedPartitions, assignedPartitions, allPartitions,
                newMemberCount, generationId, newCoordinatorId, null,
                currentSubscription, reason);
    }

    // --- Detail builders ---

    private String buildInitialJoinDetail(int memberCount, int generationId) {
        var sb = new StringBuilder();
        sb.append("This consumer is joining the group for the first time.");
        if (memberCount > 0) {
            sb.append("\n  The group currently has ").append(memberCount)
                    .append(" member(s) (including this one).");
            if (memberCount == 1) {
                sb.append("\n  This is the only consumer in the group — "
                        + "it will receive all partitions.");
            }
        }
        if (generationId > 1) {
            sb.append("\n  Generation ").append(generationId)
                    .append(" — the group has been rebalanced before (this consumer is joining late).");
        }
        return sb.toString();
    }

    private String buildPollTimeoutDetail(Duration sinceLastPoll) {
        var sb = new StringBuilder();
        sb.append("CONSUMER KICKED OUT: Exceeded max.poll.interval.ms");
        sb.append("\n\n  Timeline:");
        sb.append("\n    Last poll() call: ").append(formatDuration(sinceLastPoll)).append(" ago");
        sb.append("\n    max.poll.interval.ms: ").append(maxPollInterval.toMillis()).append("ms (")
                .append(formatDuration(maxPollInterval)).append(")");
        sb.append("\n    Exceeded by: ").append(formatDuration(sinceLastPoll.minus(maxPollInterval)));

        if (lastBatchSize >= 0 && lastBatchProcessingTime != null) {
            sb.append("\n\n  Last batch processing:");
            sb.append("\n    Records in batch: ").append(lastBatchSize)
                    .append(" (max.poll.records=").append(maxPollRecords).append(")");
            sb.append("\n    Processing time: ").append(formatDuration(lastBatchProcessingTime));
            if (lastBatchSize > 0) {
                long perRecordMs = lastBatchProcessingTime.toMillis() / lastBatchSize;
                sb.append("\n    Per-record time: ").append(perRecordMs).append("ms");
                long projectedMaxMs = perRecordMs * maxPollRecords;
                sb.append("\n    Projected time at max batch: ").append(formatDuration(Duration.ofMillis(projectedMaxMs)));
                if (projectedMaxMs > maxPollInterval.toMillis()) {
                    sb.append(" > max.poll.interval.ms!");
                    sb.append("\n\n  ROOT CAUSE: Record processing is too slow for the current configuration.");
                    sb.append("\n  At ").append(perRecordMs).append("ms/record with max.poll.records=")
                            .append(maxPollRecords).append(", a full batch would take ")
                            .append(formatDuration(Duration.ofMillis(projectedMaxMs)))
                            .append(" which exceeds the ").append(formatDuration(maxPollInterval))
                            .append(" poll interval.");
                }
            }
        }

        if (hadRecentNetworkError && lastNetworkError != null) {
            sb.append("\n\n  Network error observed before timeout:");
            sb.append("\n    ").append(lastNetworkError);
            if (lastNetworkErrorTime != null) {
                sb.append("\n    Occurred: ").append(formatDuration(Duration.between(lastNetworkErrorTime, Instant.now())))
                        .append(" ago");
            }
            sb.append("\n  The processing delay may have been caused by a failing external dependency.");
        }

        // Check for pattern: repeated poll timeouts
        int pollTimeoutCount = causeCounts.getOrDefault(RebalanceCause.POLL_TIMEOUT, 0);
        if (pollTimeoutCount > 0) {
            sb.append("\n\n  Pattern: This is poll timeout #").append(pollTimeoutCount + 1)
                    .append(" for this consumer group.");
            if (pollTimeoutCount >= 3) {
                sb.append("\n  SYSTEMIC ISSUE: Repeated poll timeouts indicate the consumer")
                        .append(" consistently cannot keep up with the processing load.");
            }
        }

        return sb.toString();
    }

    private String buildSessionTimeoutDetail(Duration sinceLastHeartbeat) {
        var sb = new StringBuilder();
        sb.append("CONSUMER KICKED OUT: Missed heartbeats (session timeout)");
        sb.append("\n\n  Timeline:");
        sb.append("\n    Last heartbeat: ").append(formatDuration(sinceLastHeartbeat)).append(" ago");
        sb.append("\n    session.timeout.ms: ").append(sessionTimeout.toMillis()).append("ms (")
                .append(formatDuration(sessionTimeout)).append(")");
        sb.append("\n    Exceeded by: ").append(formatDuration(sinceLastHeartbeat.minus(sessionTimeout)));

        sb.append("\n\n  The heartbeat thread runs independently from record processing.");
        sb.append("\n  If heartbeats stopped, something blocked the entire JVM or network:");

        if (lastPollTime != null) {
            Duration sinceLastPoll = Duration.between(lastPollTime, Instant.now());
            sb.append("\n    Last poll: ").append(formatDuration(sinceLastPoll)).append(" ago");
            if (sinceLastPoll.compareTo(sinceLastHeartbeat) < 0) {
                sb.append(" (poll was more recent than heartbeat — unusual)");
            }
        }

        if (hadRecentNetworkError && lastNetworkError != null) {
            sb.append("\n\n  Network error observed before timeout:");
            sb.append("\n    ").append(lastNetworkError);
            sb.append("\n  This strongly suggests network connectivity loss as the root cause.");
        }

        // Check for pattern
        int sessionTimeoutCount = causeCounts.getOrDefault(RebalanceCause.SESSION_TIMEOUT, 0);
        if (sessionTimeoutCount > 0) {
            sb.append("\n\n  Pattern: This is session timeout #").append(sessionTimeoutCount + 1)
                    .append(" for this consumer group.");
            if (sessionTimeoutCount >= 2) {
                sb.append("\n  RECURRING ISSUE: Repeated session timeouts suggest infrastructure")
                        .append(" instability (GC, network, or resource pressure).");
            }
        }

        return sb.toString();
    }

    private String buildSubscriptionChangedDetail(Set<String> currentSubscription) {
        var added = new java.util.TreeSet<>(currentSubscription);
        added.removeAll(lastKnownSubscription);
        var removed = new java.util.TreeSet<>(lastKnownSubscription);
        removed.removeAll(currentSubscription);

        var sb = new StringBuilder();
        sb.append("Topic subscription changed, triggering a rebalance.");
        if (!added.isEmpty()) {
            sb.append("\n  Added topics (").append(added.size()).append("):");
            added.forEach(t -> sb.append("\n    + ").append(t));
        }
        if (!removed.isEmpty()) {
            sb.append("\n  Removed topics (").append(removed.size()).append("):");
            removed.forEach(t -> sb.append("\n    - ").append(t));
        }
        sb.append("\n  Previous subscription: ").append(lastKnownSubscription.size()).append(" topics");
        sb.append("\n  New subscription: ").append(currentSubscription.size()).append(" topics");
        return sb.toString();
    }

    private String buildCoordinatorChangedDetail(int newCoordinatorId, String newHost,
                                                  Duration sinceLastRebalance) {
        var sb = new StringBuilder();
        sb.append("GROUP COORDINATOR CHANGED — all consumers must rejoin");
        sb.append("\n\n  What changed:");
        sb.append("\n    Old coordinator: node ").append(coordinatorNodeId);
        if (coordinatorHost != null) sb.append(" (").append(coordinatorHost).append(")");
        sb.append("\n    New coordinator: node ").append(newCoordinatorId);
        if (newHost != null) sb.append(" (").append(newHost).append(")");

        sb.append("\n\n  Why this causes a rebalance:");
        sb.append("\n    The group coordinator is the broker that manages this consumer group's");
        sb.append("\n    membership, heartbeats, and offset commits. It is determined by which");
        sb.append("\n    broker leads the __consumer_offsets partition for this group's hash.");
        sb.append("\n    When the coordinator changes, all consumers lose their group membership");
        sb.append("\n    and must rejoin from scratch, causing a full rebalance.");

        sb.append("\n\n  Why the coordinator might have changed:");
        sb.append("\n    1. The old coordinator broker was restarted or crashed");
        sb.append("\n       -> Check broker/agent logs and Kubernetes pod events for node ").append(coordinatorNodeId);
        sb.append("\n    2. The __consumer_offsets partition leadership moved");
        sb.append("\n       -> Preferred leader election, broker decommission, or rack-aware rebalance");
        sb.append("\n    3. The old coordinator became overloaded and was fenced");
        sb.append("\n       -> Check broker CPU, memory, disk I/O, and request queue depth");
        sb.append("\n    4. Network partition between this consumer and the old coordinator");
        sb.append("\n       -> Check for network policy changes or DNS issues");

        if (hadRecentNetworkError && lastNetworkError != null) {
            sb.append("\n\n  Network error observed before coordinator change:");
            sb.append("\n    ").append(lastNetworkError);
            sb.append("\n  This suggests the consumer lost connectivity to the old coordinator.");
        }

        if (sinceLastRebalance != null) {
            sb.append("\n\n  Timing:");
            sb.append("\n    Time since last rebalance: ").append(formatDuration(sinceLastRebalance));
            if (sinceLastRebalance.toMinutes() < 5) {
                sb.append("\n    WARNING: Coordinator changed very recently after the last rebalance.");
                sb.append("\n    This may indicate an unstable broker or network issues.");
            }
        }

        // Check for pattern: repeated coordinator changes
        int coordChangeCount = causeCounts.getOrDefault(RebalanceCause.COORDINATOR_CHANGED, 0);
        if (coordChangeCount > 0) {
            sb.append("\n\n  Pattern: This is coordinator change #").append(coordChangeCount + 1)
                    .append(" for this consumer group.");
            if (coordChangeCount >= 2) {
                sb.append("\n  INSTABILITY: Repeated coordinator changes indicate broker-side instability.");
                sb.append("\n  Investigate broker health, cluster load, and __consumer_offsets partition distribution.");
            }
        }

        return sb.toString();
    }

    private String buildMemberJoinedDetail(int newMemberCount) {
        var sb = new StringBuilder();
        sb.append("Group membership increased: ").append(lastKnownMemberCount)
                .append(" -> ").append(newMemberCount).append(" members");
        int added = newMemberCount - lastKnownMemberCount;
        sb.append(" (+").append(added).append(")");
        sb.append("\n\n  A new consumer instance joined the group, requiring partition redistribution.");
        sb.append("\n  This is typically caused by:");
        sb.append("\n    1. A new application instance was started (scale-up, deployment)");
        sb.append("\n    2. A previously failed instance recovered and rejoined");
        sb.append("\n    3. A rolling deployment created a new instance before the old one left");
        if (added > 1) {
            sb.append("\n\n  NOTE: ").append(added).append(" members joined simultaneously,")
                    .append(" suggesting a scale-up event or multiple restarts.");
        }
        return sb.toString();
    }

    private record CauseResult(RebalanceCause cause, String detail) {}

    private CauseResult diagnoseMemberLost(Duration sinceLastRebalance, int newMemberCount) {
        int lost = lastKnownMemberCount - newMemberCount;

        var sb = new StringBuilder();
        sb.append("Group membership decreased: ").append(lastKnownMemberCount)
                .append(" -> ").append(newMemberCount).append(" members");
        sb.append(" (-").append(lost).append(")");

        // Try to distinguish graceful leave from session timeout
        boolean looksLikeTimeout = false;

        if (sinceLastRebalance != null) {
            // If the time since the last rebalance is close to session.timeout.ms,
            // it's likely a session timeout — the broker waited for the timeout
            // before triggering the rebalance
            double ratio = (double) sinceLastRebalance.toMillis() / sessionTimeout.toMillis();
            if (ratio > 0.8 && ratio < 1.5) {
                looksLikeTimeout = true;
                sb.append("\n\n  LIKELY SESSION TIMEOUT:");
                sb.append("\n    Time since last rebalance: ").append(formatDuration(sinceLastRebalance));
                sb.append("\n    session.timeout.ms: ").append(sessionTimeout.toMillis()).append("ms");
                sb.append("\n    Ratio: ").append(String.format("%.1f", ratio))
                        .append("x (close to 1.0x = strong signal)");
                sb.append("\n\n    The timing strongly suggests a member was removed because it");
                sb.append("\n    stopped sending heartbeats. The broker waited ~session.timeout.ms");
                sb.append("\n    before declaring the member dead.");
                sb.append("\n\n    The dead member likely:");
                sb.append("\n    - Crashed (OOMKilled, SIGKILL, unhandled exception)");
                sb.append("\n    - Lost network connectivity to the broker");
                sb.append("\n    - Was frozen by a long GC pause");
            }
        }

        if (!looksLikeTimeout) {
            sb.append("\n\n  The member(s) left gracefully (sent LeaveGroup to the broker).");
            sb.append("\n  This is typically caused by:");
            sb.append("\n    1. A deployment or scale-down shut down the instance");
            sb.append("\n    2. The application called consumer.close()");
            sb.append("\n    3. A readiness probe failure caused Kubernetes to remove the pod from the group");
        }

        if (lost > 1) {
            sb.append("\n\n  NOTE: ").append(lost).append(" members left simultaneously.");
            if (looksLikeTimeout) {
                sb.append("\n  Multiple simultaneous timeouts suggest a widespread infrastructure issue");
                sb.append("\n  (network partition, node failure, or shared dependency outage).");
            } else {
                sb.append("\n  Multiple simultaneous leaves suggest a coordinated shutdown");
                sb.append("\n  (deployment, scale-down, or node drain).");
            }
        }

        if (hadRecentNetworkError && lastNetworkError != null) {
            sb.append("\n\n  Network error observed around this time:");
            sb.append("\n    ").append(lastNetworkError);
        }

        return new CauseResult(
                looksLikeTimeout ? RebalanceCause.SESSION_TIMEOUT : RebalanceCause.MEMBER_LEFT,
                sb.toString()
        );
    }

    private String buildStaticMemberRejoinDetail() {
        var sb = new StringBuilder();
        sb.append("Static member rejoined the group");
        sb.append("\n  group.instance.id: ").append(groupInstanceId);
        sb.append("\n\n  A consumer with static group membership rejoined. The broker recognizes");
        sb.append("\n  the group.instance.id and will attempt to reassign the same partitions.");
        sb.append("\n\n  If a full rebalance occurs (all partitions revoked and reassigned), it means");
        sb.append("\n  the old member's session had already expired before the new instance joined.");
        sb.append("\n  To avoid this during rolling deployments, ensure session.timeout.ms is longer");
        sb.append("\n  than the time between the old pod stopping and the new pod starting.");
        sb.append("\n\n  Current session.timeout.ms: ").append(sessionTimeout.toMillis()).append("ms (")
                .append(formatDuration(sessionTimeout)).append(")");
        return sb.toString();
    }

    private String buildReasonStringDetail(String reason) {
        return "Kafka-provided reason: " + reason;
    }

    // --- Reason string inference ---

    private RebalanceCause inferFromReasonStringDeep(String reason) {
        if (reason == null) return RebalanceCause.UNKNOWN;
        String lower = reason.toLowerCase();
        if (lower.contains("member") && lower.contains("join")) {
            return RebalanceCause.MEMBER_JOINED;
        }
        if (lower.contains("member") && (lower.contains("left") || lower.contains("leave"))) {
            return RebalanceCause.MEMBER_LEFT;
        }
        if (lower.contains("session") && lower.contains("timeout")) {
            return RebalanceCause.SESSION_TIMEOUT;
        }
        if (lower.contains("poll") && lower.contains("timeout")) {
            return RebalanceCause.POLL_TIMEOUT;
        }
        if (lower.contains("heartbeat") && (lower.contains("expired") || lower.contains("timeout"))) {
            return RebalanceCause.SESSION_TIMEOUT;
        }
        if (lower.contains("subscription") && lower.contains("chang")) {
            return RebalanceCause.SUBSCRIPTION_CHANGED;
        }
        if (lower.contains("coordinator")) {
            return RebalanceCause.COORDINATOR_CHANGED;
        }
        if (lower.contains("static") || lower.contains("instance")) {
            return RebalanceCause.STATIC_MEMBER_REJOIN;
        }
        if (lower.contains("fenced") || lower.contains("generation")) {
            // Consumer was fenced — its generation is stale
            return RebalanceCause.SESSION_TIMEOUT;
        }
        return RebalanceCause.UNKNOWN;
    }

    // --- History analysis ---

    /**
     * Returns a summary of rebalance cause patterns for this consumer group,
     * including trend analysis and warnings.
     */
    public String causeHistorySummary() {
        if (causeCounts.isEmpty()) return "No rebalances recorded for group=" + groupId;

        var sb = new StringBuilder();
        int total = causeCounts.values().stream().mapToInt(Integer::intValue).sum();
        sb.append("Rebalance history for group=").append(groupId)
                .append(" (").append(total).append(" total):");

        causeCounts.entrySet().stream()
                .sorted(Map.Entry.<RebalanceCause, Integer>comparingByValue().reversed())
                .forEach(e -> {
                    int count = e.getValue();
                    int pct = (count * 100) / total;
                    sb.append("\n  ").append(e.getKey().name())
                            .append(": ").append(count)
                            .append(" (").append(pct).append("%)");
                });

        // Pattern warnings
        int pollTimeouts = causeCounts.getOrDefault(RebalanceCause.POLL_TIMEOUT, 0);
        int sessionTimeouts = causeCounts.getOrDefault(RebalanceCause.SESSION_TIMEOUT, 0);
        int coordChanges = causeCounts.getOrDefault(RebalanceCause.COORDINATOR_CHANGED, 0);

        if (pollTimeouts > total / 3 && pollTimeouts >= 3) {
            sb.append("\n\n  PATTERN: CHRONIC POLL TIMEOUTS (").append(pollTimeouts).append("/").append(total).append(")");
            sb.append("\n  The consumer consistently cannot process records fast enough.");
            sb.append("\n  This is a systemic issue, not a transient glitch.");
            sb.append("\n  Actions: reduce max.poll.records, increase max.poll.interval.ms,");
            sb.append("\n  or optimize record processing throughput.");
        }

        if (sessionTimeouts > total / 3 && sessionTimeouts >= 3) {
            sb.append("\n\n  PATTERN: CHRONIC SESSION TIMEOUTS (").append(sessionTimeouts).append("/").append(total).append(")");
            sb.append("\n  The consumer repeatedly loses heartbeat connectivity.");
            sb.append("\n  This points to infrastructure instability.");
            sb.append("\n  Actions: check GC configuration, container resource limits,");
            sb.append("\n  network stability, and node health.");
        }

        if (coordChanges > total / 3 && coordChanges >= 3) {
            sb.append("\n\n  PATTERN: FREQUENT COORDINATOR CHANGES (").append(coordChanges).append("/").append(total).append(")");
            sb.append("\n  The group coordinator keeps changing, causing full group rejoins.");
            sb.append("\n  This points to broker-side instability.");
            sb.append("\n  Actions: check broker health, __consumer_offsets partition distribution,");
            sb.append("\n  and whether brokers are being frequently restarted.");
        }

        // Check for rebalance storms (many rebalances in a short time)
        synchronized (recentEvents) {
            if (recentEvents.size() >= 5) {
                var recent = recentEvents.subList(
                        Math.max(0, recentEvents.size() - 5), recentEvents.size());
                Duration window = Duration.between(recent.get(0).getTimestamp(),
                        recent.get(recent.size() - 1).getTimestamp());
                if (window.toMinutes() < 10) {
                    sb.append("\n\n  WARNING: REBALANCE STORM — ").append(recent.size())
                            .append(" rebalances in ").append(formatDuration(window));
                    sb.append("\n  The consumer group is thrashing. Each rebalance triggers");
                    sb.append("\n  partition revocation and reassignment, causing processing");
                    sb.append("\n  to stall. If a consumer is slow to rejoin after a rebalance,");
                    sb.append("\n  it can trigger yet another rebalance, creating a feedback loop.");
                }
            }
        }

        return sb.toString();
    }

    private String formatDuration(Duration d) {
        if (d.toHours() > 0) {
            return d.toHours() + "h" + d.toMinutesPart() + "m";
        } else if (d.toMinutes() > 0) {
            return d.toMinutes() + "m" + d.toSecondsPart() + "s";
        } else if (d.toSeconds() > 0) {
            return d.toSeconds() + "." + (d.toMillisPart() / 100) + "s";
        } else {
            return d.toMillis() + "ms";
        }
    }
}
