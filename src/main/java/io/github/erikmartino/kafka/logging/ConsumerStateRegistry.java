package io.github.erikmartino.kafka.logging;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Global registry of all tracked consumer states, keyed by group ID.
 *
 * <p>This allows a single place to inspect the state of all consumers in
 * the JVM, useful for health checks and diagnostic endpoints.</p>
 */
public final class ConsumerStateRegistry {

    private static final Map<String, ConsumerState> STATES = new ConcurrentHashMap<>();

    private ConsumerStateRegistry() {}

    public static ConsumerState getOrCreate(String groupId, String clientId) {
        return STATES.computeIfAbsent(groupId, gid -> new ConsumerState(gid, clientId));
    }

    public static ConsumerState get(String groupId) {
        return STATES.get(groupId);
    }

    public static Collection<ConsumerState> all() {
        return Collections.unmodifiableCollection(STATES.values());
    }

    public static void remove(String groupId) {
        STATES.remove(groupId);
    }

    /**
     * Returns a human-readable summary of all tracked consumers.
     */
    public static String summaryAll() {
        if (STATES.isEmpty()) {
            return "No consumers registered";
        }
        var sb = new StringBuilder();
        sb.append("=== Kafka Consumer Summary (").append(STATES.size()).append(" consumers) ===\n");
        STATES.values().forEach(state -> sb.append("\n").append(state.summary()).append("\n"));
        return sb.toString();
    }
}
