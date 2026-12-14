package io.jyothirmai.agentflow;

import static org.junit.jupiter.api.Assertions.assertThrows;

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
}
