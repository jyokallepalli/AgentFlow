package io.jyothirmai.agentflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class WorkflowTest {
    @Test
    void rejectsDefinitionsThatCannotRun() {
        assertThrows(IllegalArgumentException.class, () -> Workflow.named(" "));
        assertThrows(IllegalStateException.class, () -> Workflow.named("empty").build());
        assertThrows(IllegalArgumentException.class,
                () -> Workflow.named("twice").task("a", c -> "").task("a", c -> ""));
    }

    @Test
    void rejectsUnknownDependenciesAndCycles() {
        assertThrows(IllegalStateException.class,
                () -> Workflow.named("unknown").task("a", c -> "", "missing").build());
        assertThrows(IllegalStateException.class,
                () -> Workflow.named("self").task("a", c -> "", "a").build());
        assertThrows(IllegalStateException.class, () -> Workflow.named("loop")
                .task("start", c -> "")
                .task("a", c -> "", "start", "b")
                .task("b", c -> "", "a")
                .build());
    }

    @Test
    void theWaitDoublesAndVariesByAFifth() {
        RetryPolicy policy = new RetryPolicy(4, Duration.ofSeconds(1));
        assertEquals(Duration.ofMillis(800), policy.waitAfter(1, 0));
        assertEquals(Duration.ofSeconds(1), policy.waitAfter(1, 0.5));
        assertEquals(Duration.ofSeconds(2), policy.waitAfter(2, 0.5));
        assertEquals(Duration.ofSeconds(4), policy.waitAfter(3, 0.5));
        assertEquals(Duration.ofMillis(1200), policy.waitAfter(1, 1));
        assertThrows(IllegalArgumentException.class, () -> new RetryPolicy(0, Duration.ZERO));
    }
}
