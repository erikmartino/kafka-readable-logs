package io.github.erikmartino.kafka.logging;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class RebalanceDiagnosticsTest {

    private RebalanceDiagnostics diagnostics;

    @BeforeEach
    void setUp() {
        diagnostics = new RebalanceDiagnostics("test-group");
        diagnostics.setMaxPollInterval(Duration.ofMinutes(5));
        diagnostics.setSessionTimeout(Duration.ofSeconds(45));
    }

    @Test
    void firstRebalance_shouldBeInitialJoin() {
        var partitions = List.of(
                new TopicPartition("my-topic", 0),
                new TopicPartition("my-topic", 1)
        );

        var event = diagnostics.diagnose(
                List.of(), partitions, partitions,
                1, 1, 100, null, null
        );

        assertThat(event.getCause()).isEqualTo(RebalanceCause.INITIAL_JOIN);
        assertThat(event.summary()).contains("INITIAL_JOIN");
        assertThat(event.summary()).contains("joining the group for the first time");

        System.out.println(event.summary());
    }

    @Test
    void memberCountIncrease_shouldBeMemberJoined() {
        // First rebalance (initial join)
        diagnostics.diagnose(
                List.of(), List.of(new TopicPartition("t", 0)), List.of(new TopicPartition("t", 0)),
                1, 1, 100, null, null
        );

        // Second rebalance — member count increased
        var event = diagnostics.diagnose(
                List.of(), List.of(), List.of(new TopicPartition("t", 0)),
                2, 2, 100, null, null
        );

        assertThat(event.getCause()).isEqualTo(RebalanceCause.MEMBER_JOINED);
        assertThat(event.getCauseDetail()).contains("1 -> 2 members");

        System.out.println(event.summary());
    }

    @Test
    void memberCountDecrease_graceful_shouldBeMemberLeft() {
        // First rebalance with 3 members
        diagnostics.diagnose(
                List.of(), List.of(new TopicPartition("t", 0)), List.of(new TopicPartition("t", 0)),
                3, 1, 100, null, null
        );

        // Wait some time (not close to session timeout)
        // Simulate by recording a poll right before the rebalance
        diagnostics.recordPoll();

        // Member count decreased — but timing doesn't match session timeout
        var event = diagnostics.diagnose(
                List.of(), List.of(new TopicPartition("t", 1)),
                List.of(new TopicPartition("t", 0), new TopicPartition("t", 1)),
                2, 2, 100, null, null
        );

        assertThat(event.getCause()).isEqualTo(RebalanceCause.MEMBER_LEFT);
        assertThat(event.getCauseDetail()).contains("3 -> 2 members");
        assertThat(event.getCauseDetail()).contains("left gracefully");

        System.out.println(event.summary());
    }

    @Test
    void coordinatorChange_shouldExplainBrokerSide() {
        // First rebalance
        diagnostics.diagnose(
                List.of(), List.of(new TopicPartition("t", 0)), List.of(new TopicPartition("t", 0)),
                1, 1, 100, "broker-1.example.com:9092", null, null
        );
        diagnostics.recordPoll();

        // Coordinator changed
        var event = diagnostics.diagnose(
                List.of(), List.of(), List.of(new TopicPartition("t", 0)),
                1, 2, 200, "broker-2.example.com:9092", null, null
        );

        assertThat(event.getCause()).isEqualTo(RebalanceCause.COORDINATOR_CHANGED);
        assertThat(event.getCauseDetail()).contains("GROUP COORDINATOR CHANGED");
        assertThat(event.getCauseDetail()).contains("node 100");
        assertThat(event.getCauseDetail()).contains("node 200");
        assertThat(event.getCauseDetail()).contains("broker-1.example.com:9092");
        assertThat(event.getCauseDetail()).contains("broker-2.example.com:9092");
        assertThat(event.getCauseDetail()).contains("__consumer_offsets");
        assertThat(event.getCauseDetail()).contains("Why the coordinator might have changed");

        System.out.println(event.summary());
    }

    @Test
    void coordinatorChange_withNetworkError_shouldHighlightConnectivity() {
        diagnostics.diagnose(
                List.of(), List.of(new TopicPartition("t", 0)), List.of(new TopicPartition("t", 0)),
                1, 1, 100, null, null
        );
        diagnostics.recordPoll();

        // Network error before coordinator change
        diagnostics.recordNetworkError("org.apache.kafka.common.errors.DisconnectException: "
                + "Connection to node 100 was disconnected");

        var event = diagnostics.diagnose(
                List.of(), List.of(), List.of(new TopicPartition("t", 0)),
                1, 2, 200, null, null
        );

        assertThat(event.getCause()).isEqualTo(RebalanceCause.COORDINATOR_CHANGED);
        assertThat(event.getCauseDetail()).contains("Network error observed");
        assertThat(event.getCauseDetail()).contains("DisconnectException");

        System.out.println(event.summary());
    }

    @Test
    void subscriptionChanged_shouldShowAddedAndRemoved() {
        diagnostics.recordSubscription(Set.of("topic-a", "topic-b"));
        diagnostics.diagnose(
                List.of(), List.of(new TopicPartition("topic-a", 0)),
                List.of(new TopicPartition("topic-a", 0)),
                1, 1, 100, null, null
        );
        diagnostics.recordPoll();

        // Subscription changed — added topic-c, removed topic-b
        var event = diagnostics.diagnose(
                List.of(), List.of(new TopicPartition("topic-c", 0)),
                List.of(new TopicPartition("topic-a", 0), new TopicPartition("topic-c", 0)),
                1, 2, 100, Set.of("topic-a", "topic-c"), null
        );

        assertThat(event.getCause()).isEqualTo(RebalanceCause.SUBSCRIPTION_CHANGED);
        assertThat(event.getCauseDetail()).contains("topic-c");
        assertThat(event.getCauseDetail()).contains("topic-b");

        System.out.println(event.summary());
    }

    @Test
    void causeHistorySummary_shouldDetectPatterns() {
        // Simulate 5 poll timeouts
        for (int i = 0; i < 5; i++) {
            diagnostics.diagnose(
                    List.of(), List.of(new TopicPartition("t", 0)),
                    List.of(new TopicPartition("t", 0)),
                    1, i + 1, 100, null, null
            );
        }
        // Override cause counts directly is not possible, so let's test with
        // the reason string that infers POLL_TIMEOUT
        var diag2 = new RebalanceDiagnostics("poll-timeout-group");
        // Initial join
        diag2.diagnose(List.of(), List.of(new TopicPartition("t", 0)),
                List.of(new TopicPartition("t", 0)),
                1, 1, 100, null, null);
        // Simulate repeated poll timeouts via reason string
        for (int i = 0; i < 4; i++) {
            diag2.recordPoll(); // record poll to avoid poll timeout detection
            diag2.diagnose(List.of(), List.of(new TopicPartition("t", 0)),
                    List.of(new TopicPartition("t", 0)),
                    1, i + 2, 100, null, "member kicked out due to poll timeout");
        }

        String summary = diag2.causeHistorySummary();
        assertThat(summary).contains("POLL_TIMEOUT");
        assertThat(summary).contains("CHRONIC POLL TIMEOUTS");

        System.out.println(summary);
    }

    @Test
    void shortSummary_shouldBeOneLiner() {
        var event = diagnostics.diagnose(
                List.of(), List.of(new TopicPartition("t", 0), new TopicPartition("t", 1)),
                List.of(new TopicPartition("t", 0), new TopicPartition("t", 1)),
                1, 1, 100, null, null
        );

        String shortSummary = event.shortSummary();
        assertThat(shortSummary).doesNotContain("\n");
        assertThat(shortSummary).contains("INITIAL_JOIN");
        assertThat(shortSummary).contains("assigned=2");

        System.out.println("Short: " + shortSummary);
    }

    @Test
    void fullCauseReference_shouldContainBothPerspectives() {
        var cause = RebalanceCause.COORDINATOR_CHANGED;
        String diagnostic = cause.fullDiagnostic();

        assertThat(diagnostic).contains("broker side");
        assertThat(diagnostic).contains("consumer side");
        assertThat(diagnostic).contains("Likely root causes");
        assertThat(diagnostic).contains("Suggested actions");
        assertThat(diagnostic).contains("__consumer_offsets");

        System.out.println(diagnostic);
    }
}
