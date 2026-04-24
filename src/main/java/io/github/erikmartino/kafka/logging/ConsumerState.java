package io.github.erikmartino.kafka.logging;

import org.apache.kafka.common.TopicPartition;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Tracks the runtime state of a single Kafka consumer: assigned partitions,
 * per-partition lag, record counts, and timing information.
 *
 * <p>This class is thread-safe and designed to be updated from interceptor
 * and rebalance listener callbacks concurrently.</p>
 */
public class ConsumerState {

    private final String groupId;
    private final String clientId;
    private final Instant createdAt;

    private final Set<TopicPartition> assignedPartitions = ConcurrentHashMap.newKeySet();
    private final Map<TopicPartition, Long> partitionLag = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> partitionOffsets = new ConcurrentHashMap<>();
    private final AtomicLong totalRecordsConsumed = new AtomicLong(0);
    private final AtomicLong totalCommits = new AtomicLong(0);
    private final AtomicLong totalRebalances = new AtomicLong(0);
    private volatile Instant lastConsumeAt;
    private volatile Instant lastCommitAt;
    private volatile Instant lastRebalanceAt;

    public ConsumerState(String groupId, String clientId) {
        this.groupId = groupId;
        this.clientId = clientId;
        this.createdAt = Instant.now();
    }

    public String getGroupId() {
        return groupId;
    }

    public String getClientId() {
        return clientId;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    // --- Partition assignment ---

    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        assignedPartitions.addAll(partitions);
        totalRebalances.incrementAndGet();
        lastRebalanceAt = Instant.now();
    }

    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        assignedPartitions.removeAll(partitions);
        partitions.forEach(tp -> {
            partitionLag.remove(tp);
            partitionOffsets.remove(tp);
        });
    }

    public Set<TopicPartition> getAssignedPartitions() {
        return Collections.unmodifiableSet(assignedPartitions);
    }

    /**
     * Returns assigned partitions grouped by topic name.
     */
    public Map<String, Set<TopicPartition>> getAssignedPartitionsByTopic() {
        return assignedPartitions.stream()
                .collect(Collectors.groupingBy(TopicPartition::topic, Collectors.toSet()));
    }

    // --- Consumption tracking ---

    public void onRecordsConsumed(int count, Map<TopicPartition, Long> endOffsets) {
        totalRecordsConsumed.addAndGet(count);
        lastConsumeAt = Instant.now();
        endOffsets.forEach(partitionOffsets::put);
    }

    public void updateLag(Map<TopicPartition, Long> lag) {
        partitionLag.putAll(lag);
    }

    public long getTotalRecordsConsumed() {
        return totalRecordsConsumed.get();
    }

    public Instant getLastConsumeAt() {
        return lastConsumeAt;
    }

    // --- Commit tracking ---

    public void onCommit(Map<TopicPartition, Long> committedOffsets) {
        totalCommits.incrementAndGet();
        lastCommitAt = Instant.now();
        committedOffsets.forEach(partitionOffsets::put);
    }

    public long getTotalCommits() {
        return totalCommits.get();
    }

    public Instant getLastCommitAt() {
        return lastCommitAt;
    }

    // --- Lag ---

    public Map<TopicPartition, Long> getPartitionLag() {
        return Collections.unmodifiableMap(partitionLag);
    }

    public long getTotalLag() {
        return partitionLag.values().stream().mapToLong(Long::longValue).sum();
    }

    // --- Rebalance ---

    public long getTotalRebalances() {
        return totalRebalances.get();
    }

    public Instant getLastRebalanceAt() {
        return lastRebalanceAt;
    }

    // --- Summary ---

    /**
     * Returns a concise, human-readable summary of this consumer's state.
     */
    public String summary() {
        var sb = new StringBuilder();
        sb.append("Consumer [group=").append(groupId)
                .append(", client=").append(clientId).append("]");

        var byTopic = getAssignedPartitionsByTopic();
        if (byTopic.isEmpty()) {
            sb.append(" NO PARTITIONS ASSIGNED");
        } else {
            sb.append(" topics=").append(byTopic.size())
                    .append(", partitions=").append(assignedPartitions.size());
            byTopic.forEach((topic, partitions) -> {
                var partitionNums = partitions.stream()
                        .map(TopicPartition::partition)
                        .sorted()
                        .map(String::valueOf)
                        .collect(Collectors.joining(","));
                sb.append("\n  ").append(topic)
                        .append(" [").append(partitionNums).append("]");
                long topicLag = partitions.stream()
                        .mapToLong(tp -> partitionLag.getOrDefault(tp, -1L))
                        .filter(l -> l >= 0)
                        .sum();
                if (topicLag > 0) {
                    sb.append(" lag=").append(topicLag);
                }
            });
        }

        sb.append("\n  records=").append(totalRecordsConsumed.get())
                .append(", commits=").append(totalCommits.get())
                .append(", rebalances=").append(totalRebalances.get());

        if (lastConsumeAt != null) {
            sb.append(", idle=").append(Duration.between(lastConsumeAt, Instant.now()).toSeconds()).append("s");
        }

        return sb.toString();
    }
}
