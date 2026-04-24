package io.github.erikmartino.kafka.logging;

import java.util.List;

/**
 * Educated guess about what triggered a consumer group rebalance, modeled as
 * a causal chain from root cause to visible symptom.
 *
 * <p>Kafka rebalances are always symptoms of something else. A coordinator
 * change doesn't just "happen" — a broker restarted or became overloaded.
 * A consumer getting kicked out doesn't just "happen" — the consumer was too
 * slow, paused by GC, or lost network connectivity.</p>
 *
 * <p>Each cause carries:</p>
 * <ul>
 *   <li>A short label for structured logging and metrics.</li>
 *   <li>An explanation of what happened from the broker's perspective.</li>
 *   <li>An explanation of what happened from the consumer's perspective.</li>
 *   <li>A list of likely root causes to investigate.</li>
 *   <li>Concrete suggested actions to fix or mitigate.</li>
 * </ul>
 */
public enum RebalanceCause {

    INITIAL_JOIN(
            "Consumer joining group for the first time",
            "Broker received a JoinGroup request from a new member ID.",
            "Consumer is starting up and connecting to the group for the first time.",
            List.of("Application startup or restart"),
            List.of("No action needed — this is normal startup behavior")
    ),

    MEMBER_JOINED(
            "A new consumer joined the group",
            "Broker received a JoinGroup request from a previously unknown member, "
                    + "triggering a rebalance to redistribute partitions across all members.",
            "This consumer's partitions are being revoked and redistributed because "
                    + "another consumer instance joined the same group.",
            List.of(
                    "A new instance of the application was deployed (scale-up)",
                    "An instance restarted and rejoined with a new member ID",
                    "A previously crashed instance recovered"
            ),
            List.of(
                    "If unexpected, check for duplicate deployments or auto-scaling events",
                    "Consider using static group membership (group.instance.id) to reduce "
                            + "rebalances during rolling deployments"
            )
    ),

    MEMBER_LEFT(
            "A consumer left the group gracefully",
            "Broker received a LeaveGroup request, indicating the consumer shut down cleanly. "
                    + "The broker immediately triggers a rebalance to reassign the departed member's partitions.",
            "This consumer's partitions may be redistributed because another consumer "
                    + "left the group gracefully.",
            List.of(
                    "An instance was shut down (scale-down, deployment, restart)",
                    "The application called consumer.close()"
            ),
            List.of(
                    "If unexpected, check deployment pipelines and auto-scaling rules",
                    "If during a rolling deployment, consider using static group membership "
                            + "(group.instance.id) to avoid rebalances"
            )
    ),

    SESSION_TIMEOUT(
            "A consumer was removed — it stopped sending heartbeats",
            "Broker did not receive a heartbeat from a group member within session.timeout.ms. "
                    + "The broker considers the consumer dead and removes it from the group. "
                    + "This is different from a graceful leave — no LeaveGroup request was received, "
                    + "so something prevented the consumer from communicating.",
            "From this consumer's perspective, either it was the one that timed out "
                    + "(and will discover this on its next heartbeat attempt), or a peer timed out "
                    + "and this consumer is being rebalanced as a consequence.",
            List.of(
                    "GC pause: A long stop-the-world GC pause blocked the heartbeat thread. "
                            + "Check GC logs for pauses exceeding session.timeout.ms",
                    "Process crash: The JVM or container was killed (OOMKilled, SIGKILL). "
                            + "Check pod events (kubectl describe pod) and node conditions",
                    "Network partition: The consumer lost connectivity to the broker. "
                            + "Check for network policy changes, DNS issues, or node failures",
                    "CPU starvation: The heartbeat thread couldn't get scheduled. "
                            + "Check container CPU limits and node CPU pressure",
                    "Thread deadlock: The heartbeat thread is blocked by a deadlock. "
                            + "Take a thread dump to investigate"
            ),
            List.of(
                    "Check GC logs: enable -Xlog:gc* and look for pauses > session.timeout.ms",
                    "Check pod events: kubectl describe pod <name> — look for OOMKilled, Evicted",
                    "Check container resources: is the CPU limit too low for the workload?",
                    "Increase session.timeout.ms if the consumer is healthy but slow to heartbeat "
                            + "(at the cost of slower failure detection)",
                    "If using a VM-based container, check for noisy-neighbor effects on the node"
            )
    ),

    POLL_TIMEOUT(
            "A consumer was kicked out — it took too long between poll() calls",
            "The broker removed a consumer because it did not call poll() within "
                    + "max.poll.interval.ms. Unlike session timeout, the heartbeat thread was still "
                    + "running — the broker knows the process is alive, but the consumer's application "
                    + "thread is stuck or processing records too slowly. The consumer will send a "
                    + "LeaveGroup on its next poll() attempt.",
            "This consumer took too long to process the last batch of records before "
                    + "calling poll() again. The broker decided the consumer is stuck and removed it.",
            List.of(
                    "Slow record processing: The business logic for processing each record "
                            + "is too slow for the current max.poll.records / max.poll.interval.ms ratio",
                    "Blocking I/O in consumer loop: An HTTP call, database query, or external "
                            + "service call is hanging or timing out",
                    "Thread starvation: The consumer thread can't get CPU time due to other threads "
                            + "in the same JVM consuming all resources",
                    "Lock contention: The consumer thread is blocked waiting for a lock",
                    "Large batch size: max.poll.records is set too high, causing each poll() "
                            + "to return more records than can be processed in time"
            ),
            List.of(
                    "Reduce max.poll.records to process fewer records per poll cycle",
                    "Increase max.poll.interval.ms (but this delays detection of truly stuck consumers)",
                    "Profile the record processing code to find the bottleneck",
                    "Add timeouts to all external calls (HTTP, database, gRPC)",
                    "Consider async processing: commit offsets and process records in a separate thread pool",
                    "Check thread dumps during slow periods: jstack <pid> or kubectl exec"
            )
    ),

    SUBSCRIPTION_CHANGED(
            "The topic subscription changed",
            "Broker received a JoinGroup request where the member's subscription "
                    + "differs from its previous subscription, triggering a rebalance to "
                    + "account for the new set of topics.",
            "This consumer (or a peer in the group) changed which topics it subscribes to.",
            List.of(
                    "Application code changed the subscription (consumer.subscribe() called with different topics)",
                    "A topic matching a regex subscription was created or deleted",
                    "Configuration change caused a different set of topics to be subscribed"
            ),
            List.of(
                    "If unexpected, check recent deployments for configuration changes",
                    "If using regex subscriptions, check if new topics were created that match the pattern"
            )
    ),

    COORDINATOR_CHANGED(
            "The group coordinator broker changed — all consumers must rejoin",
            "The broker that was serving as this consumer group's coordinator is no longer "
                    + "available or no longer owns the __consumer_offsets partition for this group. "
                    + "All consumers in the group must find the new coordinator and rejoin, which "
                    + "triggers a full rebalance. This is a broker-side event, not a consumer-side issue.",
            "This consumer's group coordinator changed. The consumer must discover the new "
                    + "coordinator and rejoin the group. All partitions will be revoked and reassigned.",
            List.of(
                    "Broker restart: The coordinator broker was restarted (maintenance, upgrade, crash). "
                            + "Check broker logs and deployment history",
                    "Broker overload: The coordinator broker became unresponsive under load and was "
                            + "fenced by the controller. Check broker CPU, memory, disk I/O, and network",
                    "Partition leadership migration: The __consumer_offsets partition that hashes "
                            + "to this group was moved to a different broker (preferred leader election, "
                            + "broker decommission, or rack-aware rebalance)",
                    "Controller failover: The Kafka controller changed, causing leadership changes "
                            + "across internal partitions including __consumer_offsets",
                    "Network partition: This consumer lost connectivity to the old coordinator "
                            + "but can reach a different broker to discover the new one",
                    "WarpStream agent restart: If using WarpStream, an agent pod was rescheduled "
                            + "or restarted, changing the coordinator endpoint"
            ),
            List.of(
                    "Check broker/agent logs around the time of the rebalance for errors or restarts",
                    "Check if a broker/agent deployment or maintenance was in progress",
                    "Check Kubernetes events for the broker/agent pods: kubectl get events --sort-by=.lastTimestamp",
                    "Monitor __consumer_offsets partition leadership: kafka-metadata.sh or Redpanda Console",
                    "If using WarpStream: check WarpStream console for agent health and virtual cluster events",
                    "If frequent: consider increasing session.timeout.ms to tolerate brief coordinator blips"
            )
    ),

    STATIC_MEMBER_REJOIN(
            "A static member rejoined the group",
            "Broker received a JoinGroup request with a group.instance.id that was previously "
                    + "registered. If the member's session hasn't expired, the broker reassigns its "
                    + "previous partitions without a full rebalance. If the session expired, a full "
                    + "rebalance occurs.",
            "A consumer with static membership rejoined. This typically happens during "
                    + "rolling deployments where pods are replaced one at a time.",
            List.of(
                    "Rolling deployment: A pod was replaced and the new instance reused the same group.instance.id",
                    "Container restart: The container was restarted by Kubernetes (liveness probe failure, OOMKill)"
            ),
            List.of(
                    "If the rejoin causes a full rebalance, the old session may have expired — "
                            + "increase session.timeout.ms to cover the deployment window",
                    "Check pod restart reasons: kubectl describe pod <name>"
            )
    ),

    UNKNOWN(
            "Rebalance cause could not be determined",
            "A rebalance occurred but the available signals were insufficient to determine the cause.",
            "This consumer experienced a rebalance but the library could not determine why.",
            List.of(
                    "The rebalance may have been triggered by a peer consumer or broker-side event "
                            + "that this consumer has no visibility into"
            ),
            List.of(
                    "Check broker logs for the consumer group around the rebalance timestamp",
                    "Check Redpanda/WarpStream console for consumer group details",
                    "Check other consumer instances in the same group for errors or restarts"
            )
    );

    private final String description;
    private final String brokerPerspective;
    private final String consumerPerspective;
    private final List<String> likelyRootCauses;
    private final List<String> suggestedActions;

    RebalanceCause(String description,
                   String brokerPerspective,
                   String consumerPerspective,
                   List<String> likelyRootCauses,
                   List<String> suggestedActions) {
        this.description = description;
        this.brokerPerspective = brokerPerspective;
        this.consumerPerspective = consumerPerspective;
        this.likelyRootCauses = likelyRootCauses;
        this.suggestedActions = suggestedActions;
    }

    public String description() {
        return description;
    }

    public String brokerPerspective() {
        return brokerPerspective;
    }

    public String consumerPerspective() {
        return consumerPerspective;
    }

    public List<String> likelyRootCauses() {
        return likelyRootCauses;
    }

    public List<String> suggestedActions() {
        return suggestedActions;
    }

    /**
     * Returns a full diagnostic report for this cause, suitable for logging
     * at WARN or ERROR level during a rebalance.
     */
    public String fullDiagnostic() {
        var sb = new StringBuilder();
        sb.append("CAUSE: ").append(description);
        sb.append("\n\n  What happened (broker side):\n    ").append(brokerPerspective);
        sb.append("\n\n  What happened (consumer side):\n    ").append(consumerPerspective);
        sb.append("\n\n  Likely root causes:");
        for (int i = 0; i < likelyRootCauses.size(); i++) {
            sb.append("\n    ").append(i + 1).append(". ").append(likelyRootCauses.get(i));
        }
        sb.append("\n\n  Suggested actions:");
        for (int i = 0; i < suggestedActions.size(); i++) {
            sb.append("\n    ").append(i + 1).append(". ").append(suggestedActions.get(i));
        }
        return sb.toString();
    }

    @Override
    public String toString() {
        return name() + ": " + description;
    }
}
