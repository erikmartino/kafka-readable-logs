package io.github.erikmartino.kafka.logging;

import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.Collection;
import java.util.Set;

/**
 * A {@link ConsumerRebalanceListener} that produces detailed, human-readable
 * rebalance diagnostics using {@link RebalanceDiagnostics}.
 *
 * <p>This listener wraps an optional delegate listener (e.g., one that commits
 * offsets on revocation) and adds structured logging with root-cause analysis.</p>
 *
 * <h2>Usage with plain Kafka consumer</h2>
 * <pre>
 * var diagnostics = new RebalanceDiagnostics(groupId);
 * // configure diagnostics from consumer config...
 *
 * consumer.subscribe(topics, new ReadableRebalanceListener(diagnostics));
 * </pre>
 *
 * <h2>Usage with a delegate listener</h2>
 * <pre>
 * var myListener = new MyRebalanceListener();
 * consumer.subscribe(topics,
 *     new ReadableRebalanceListener(diagnostics, myListener));
 * </pre>
 *
 * <h2>Usage with Spring Kafka</h2>
 * <p>In Spring Kafka, configure this as the rebalance listener on the
 * container factory or the {@code @KafkaListener} annotation's
 * {@code containerFactory}.</p>
 */
public class ReadableRebalanceListener implements ConsumerRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(ReadableRebalanceListener.class);

    private final RebalanceDiagnostics diagnostics;
    private final ConsumerRebalanceListener delegate;
    private final ConsumerState state;

    private Set<TopicPartition> partitionsBeforeRebalance = Set.of();

    /**
     * Creates a listener with diagnostics only (no delegate).
     */
    public ReadableRebalanceListener(RebalanceDiagnostics diagnostics) {
        this(diagnostics, null, null);
    }

    /**
     * Creates a listener with diagnostics and a consumer state tracker.
     */
    public ReadableRebalanceListener(RebalanceDiagnostics diagnostics, ConsumerState state) {
        this(diagnostics, null, state);
    }

    /**
     * Creates a listener with diagnostics, a delegate listener, and state tracker.
     */
    public ReadableRebalanceListener(RebalanceDiagnostics diagnostics,
                                     ConsumerRebalanceListener delegate,
                                     ConsumerState state) {
        this.diagnostics = diagnostics;
        this.delegate = delegate;
        this.state = state;
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        // Snapshot current state before revocation
        if (state != null) {
            partitionsBeforeRebalance = Set.copyOf(state.getAssignedPartitions());
            state.onPartitionsRevoked(partitions);
        } else {
            partitionsBeforeRebalance = Set.copyOf(partitions);
        }

        if (!partitions.isEmpty()) {
            log.info("Partitions being revoked ({}): {}", partitions.size(),
                    formatPartitions(partitions));
        }

        // Delegate
        if (delegate != null) {
            delegate.onPartitionsRevoked(partitions);
        }
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        // Update state
        if (state != null) {
            state.onPartitionsAssigned(partitions);
        }

        // Determine what was actually revoked vs assigned
        var revokedSet = new java.util.HashSet<>(partitionsBeforeRebalance);
        revokedSet.removeAll(partitions);

        var newlyAssigned = new java.util.HashSet<>(partitions);
        newlyAssigned.removeAll(partitionsBeforeRebalance);

        // Run diagnostics (pass -1 for unknown values; the diagnostics will use
        // whatever signals it has already recorded)
        var event = diagnostics.diagnose(
                revokedSet,
                newlyAssigned,
                partitions,
                -1,  // member count — not available from this callback
                -1,  // generation ID — not available from this callback
                -1,  // coordinator ID — not available from this callback
                null, // subscription — not available from this callback
                null  // reason — not available from this callback
        );

        // Log the diagnostic report
        try {
            MDC.put("kafka.rebalance.cause", event.getCause().name());
            MDC.put("kafka.rebalance.generation", String.valueOf(event.getGenerationId()));
            MDC.put("kafka.rebalance.revoked", String.valueOf(revokedSet.size()));
            MDC.put("kafka.rebalance.assigned", String.valueOf(newlyAssigned.size()));
            MDC.put("kafka.rebalance.resulting", String.valueOf(partitions.size()));

            if (event.getCause() == RebalanceCause.INITIAL_JOIN) {
                log.info("\n{}", event.summary());
            } else if (event.getCause() == RebalanceCause.MEMBER_JOINED
                    || event.getCause() == RebalanceCause.MEMBER_LEFT
                    || event.getCause() == RebalanceCause.SUBSCRIPTION_CHANGED
                    || event.getCause() == RebalanceCause.STATIC_MEMBER_REJOIN) {
                log.info("\n{}", event.summary());
            } else {
                // POLL_TIMEOUT, SESSION_TIMEOUT, COORDINATOR_CHANGED, UNKNOWN
                // These are potentially problematic — log at WARN
                log.warn("\n{}", event.summary());
            }
        } finally {
            MDC.remove("kafka.rebalance.cause");
            MDC.remove("kafka.rebalance.generation");
            MDC.remove("kafka.rebalance.revoked");
            MDC.remove("kafka.rebalance.assigned");
            MDC.remove("kafka.rebalance.resulting");
        }

        // Delegate
        if (delegate != null) {
            delegate.onPartitionsAssigned(partitions);
        }
    }

    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
        // Partitions lost is called instead of revoked when the consumer is
        // no longer part of the group (e.g., after a session timeout).
        // The partitions have already been assigned to another consumer.
        log.warn("Partitions LOST ({}): {} — These partitions were reassigned to another "
                        + "consumer before this consumer could release them. This typically means "
                        + "this consumer was removed from the group (session timeout or poll timeout) "
                        + "and the broker reassigned its partitions without waiting for a graceful handoff.",
                partitions.size(), formatPartitions(partitions));

        if (state != null) {
            state.onPartitionsRevoked(partitions);
        }

        if (delegate != null) {
            delegate.onPartitionsLost(partitions);
        }
    }

    private String formatPartitions(Collection<TopicPartition> partitions) {
        if (partitions.isEmpty()) return "none";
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
}
