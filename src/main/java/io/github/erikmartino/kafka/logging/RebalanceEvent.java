package io.github.erikmartino.kafka.logging;

import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.Set;

/**
 * Captures all information about a single rebalance event, including the
 * inferred cause, timing, and partition changes.
 */
public class RebalanceEvent {

    private final String groupId;
    private final Instant timestamp;
    private final RebalanceCause cause;
    private final String causeDetail;
    private final Duration timeSinceLastRebalance;
    private final Duration timeSinceLastPoll;
    private final Set<TopicPartition> revokedPartitions;
    private final Set<TopicPartition> assignedPartitions;
    private final Set<TopicPartition> resultingPartitions;
    private final int memberCountBefore;
    private final int memberCountAfter;
    private final int generationId;

    private RebalanceEvent(Builder builder) {
        this.groupId = builder.groupId;
        this.timestamp = builder.timestamp;
        this.cause = builder.cause;
        this.causeDetail = builder.causeDetail;
        this.timeSinceLastRebalance = builder.timeSinceLastRebalance;
        this.timeSinceLastPoll = builder.timeSinceLastPoll;
        this.revokedPartitions = builder.revokedPartitions != null
                ? Set.copyOf(builder.revokedPartitions) : Set.of();
        this.assignedPartitions = builder.assignedPartitions != null
                ? Set.copyOf(builder.assignedPartitions) : Set.of();
        this.resultingPartitions = builder.resultingPartitions != null
                ? Set.copyOf(builder.resultingPartitions) : Set.of();
        this.memberCountBefore = builder.memberCountBefore;
        this.memberCountAfter = builder.memberCountAfter;
        this.generationId = builder.generationId;
    }

    public String getGroupId() { return groupId; }
    public Instant getTimestamp() { return timestamp; }
    public RebalanceCause getCause() { return cause; }
    public String getCauseDetail() { return causeDetail; }
    public Duration getTimeSinceLastRebalance() { return timeSinceLastRebalance; }
    public Duration getTimeSinceLastPoll() { return timeSinceLastPoll; }
    public Set<TopicPartition> getRevokedPartitions() { return revokedPartitions; }
    public Set<TopicPartition> getAssignedPartitions() { return assignedPartitions; }
    public Set<TopicPartition> getResultingPartitions() { return resultingPartitions; }
    public int getMemberCountBefore() { return memberCountBefore; }
    public int getMemberCountAfter() { return memberCountAfter; }
    public int getGenerationId() { return generationId; }

    /**
     * Returns a concise, single-line summary suitable for structured logging.
     */
    public String shortSummary() {
        var sb = new StringBuilder();
        sb.append("REBALANCE group=").append(groupId);
        sb.append(" cause=").append(cause.name());
        sb.append(" gen=").append(generationId);
        if (memberCountBefore >= 0 && memberCountAfter >= 0) {
            sb.append(" members=").append(memberCountBefore).append("->").append(memberCountAfter);
        }
        sb.append(" revoked=").append(revokedPartitions.size());
        sb.append(" assigned=").append(assignedPartitions.size());
        sb.append(" resulting=").append(resultingPartitions.size());
        return sb.toString();
    }

    /**
     * Returns a detailed, human-readable diagnostic report of this rebalance.
     * Includes the causal chain, partition changes, timing, and the
     * cause-specific deep analysis from {@link RebalanceDiagnostics}.
     */
    public String summary() {
        var sb = new StringBuilder();

        // Header
        sb.append("=== REBALANCE EVENT ===");
        sb.append("\n  Group: ").append(groupId);
        sb.append("\n  Cause: ").append(cause.name()).append(" — ").append(cause.description());
        sb.append("\n  Generation: ").append(generationId);
        if (memberCountBefore >= 0 && memberCountAfter >= 0) {
            sb.append("\n  Members: ").append(memberCountBefore)
                    .append(" -> ").append(memberCountAfter);
        }
        if (timeSinceLastRebalance != null) {
            sb.append("\n  Time since last rebalance: ").append(formatDuration(timeSinceLastRebalance));
        }
        if (timeSinceLastPoll != null) {
            sb.append("\n  Time since last poll: ").append(formatDuration(timeSinceLastPoll));
        }

        // Partition changes
        sb.append("\n\n  Partition changes:");
        if (!revokedPartitions.isEmpty()) {
            sb.append("\n    Revoked (").append(revokedPartitions.size()).append("): ")
                    .append(formatPartitions(revokedPartitions));
        }
        if (!assignedPartitions.isEmpty()) {
            sb.append("\n    Assigned (").append(assignedPartitions.size()).append("): ")
                    .append(formatPartitions(assignedPartitions));
        }
        if (assignedPartitions.isEmpty() && revokedPartitions.isEmpty()) {
            sb.append("\n    No partition changes");
        }
        sb.append("\n    Resulting (").append(resultingPartitions.size()).append("): ")
                .append(formatPartitions(resultingPartitions));

        // Deep analysis from diagnostics (causeDetail)
        if (causeDetail != null && !causeDetail.isEmpty()) {
            sb.append("\n\n  --- Diagnosis ---\n  ").append(causeDetail.replace("\n", "\n  "));
        }

        // Reference info from the cause enum
        if (cause != RebalanceCause.INITIAL_JOIN && cause != RebalanceCause.UNKNOWN) {
            sb.append("\n\n  --- Reference ---");
            sb.append("\n  Broker perspective: ").append(cause.brokerPerspective());
            sb.append("\n  Consumer perspective: ").append(cause.consumerPerspective());
            if (!cause.suggestedActions().isEmpty()) {
                sb.append("\n  Suggested actions:");
                for (int i = 0; i < cause.suggestedActions().size(); i++) {
                    sb.append("\n    ").append(i + 1).append(". ").append(cause.suggestedActions().get(i));
                }
            }
        }

        sb.append("\n=== END REBALANCE ===");
        return sb.toString();
    }

    private String formatPartitions(Collection<TopicPartition> partitions) {
        if (partitions.isEmpty()) return "none";
        // Group by topic for readability
        var byTopic = new java.util.TreeMap<String, java.util.TreeSet<Integer>>();
        for (var tp : partitions) {
            byTopic.computeIfAbsent(tp.topic(), k -> new java.util.TreeSet<>())
                    .add(tp.partition());
        }
        var sb = new StringBuilder();
        byTopic.forEach((topic, parts) -> {
            if (sb.length() > 0) sb.append("; ");
            sb.append(topic).append("[").append(
                    parts.stream().map(String::valueOf)
                            .collect(java.util.stream.Collectors.joining(","))
            ).append("]");
        });
        return sb.toString();
    }

    private String formatDuration(Duration d) {
        if (d.toHours() > 0) {
            return d.toHours() + "h" + (d.toMinutesPart()) + "m";
        } else if (d.toMinutes() > 0) {
            return d.toMinutes() + "m" + (d.toSecondsPart()) + "s";
        } else if (d.toSeconds() > 0) {
            return d.toSeconds() + "." + (d.toMillisPart() / 100) + "s";
        } else {
            return d.toMillis() + "ms";
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String groupId;
        private Instant timestamp = Instant.now();
        private RebalanceCause cause = RebalanceCause.UNKNOWN;
        private String causeDetail;
        private Duration timeSinceLastRebalance;
        private Duration timeSinceLastPoll;
        private Collection<TopicPartition> revokedPartitions;
        private Collection<TopicPartition> assignedPartitions;
        private Collection<TopicPartition> resultingPartitions;
        private int memberCountBefore = -1;
        private int memberCountAfter = -1;
        private int generationId = -1;

        public Builder groupId(String groupId) { this.groupId = groupId; return this; }
        public Builder timestamp(Instant timestamp) { this.timestamp = timestamp; return this; }
        public Builder cause(RebalanceCause cause) { this.cause = cause; return this; }
        public Builder causeDetail(String detail) { this.causeDetail = detail; return this; }
        public Builder timeSinceLastRebalance(Duration d) { this.timeSinceLastRebalance = d; return this; }
        public Builder timeSinceLastPoll(Duration d) { this.timeSinceLastPoll = d; return this; }
        public Builder revokedPartitions(Collection<TopicPartition> p) { this.revokedPartitions = p; return this; }
        public Builder assignedPartitions(Collection<TopicPartition> p) { this.assignedPartitions = p; return this; }
        public Builder resultingPartitions(Collection<TopicPartition> p) { this.resultingPartitions = p; return this; }
        public Builder memberCountBefore(int c) { this.memberCountBefore = c; return this; }
        public Builder memberCountAfter(int c) { this.memberCountAfter = c; return this; }
        public Builder generationId(int g) { this.generationId = g; return this; }

        public RebalanceEvent build() {
            return new RebalanceEvent(this);
        }
    }
}
