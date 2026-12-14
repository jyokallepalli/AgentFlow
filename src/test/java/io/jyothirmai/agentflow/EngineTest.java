package io.jyothirmai.agentflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Runs against a real PostgreSQL in Docker. */
class EngineTest {
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");
    private static PGSimpleDataSource dataSource;
    private static AgentFlow flow;

    @BeforeAll
    static void startDatabase() {
        POSTGRES.start();
        dataSource = new PGSimpleDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUser(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        flow = new AgentFlow(dataSource);
        flow.migrate();
    }

    @AfterAll
    static void stopDatabase() {
        POSTGRES.stop();
    }

    @BeforeEach
    void emptyTables() throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute("TRUNCATE workflow_runs CASCADE");
        }
    }

    @Test
    void runsEveryTaskOnceInOrderAndSucceeds() {
        List<String> seen = new ArrayList<>();
        Workflow workflow = Workflow.named("report")
                .task("fetch", c -> { seen.add(c.taskName() + " " + c.input()); return "ok"; })
                .task("render", c -> { seen.add(c.taskName() + " " + c.input()); return "ok"; })
                .build();
        UUID run = flow.start(workflow, "42");
        Worker worker = flow.worker(workflow);

        assertEquals(RunStatus.RUNNING, flow.status(run));
        worker.runOnce();
        assertEquals(RunStatus.RUNNING, flow.status(run));
        worker.runOnce();

        assertFalse(worker.runOnce());
        assertEquals(List.of("fetch 42", "render 42"), seen);
        assertEquals(RunStatus.SUCCEEDED, flow.status(run));
    }

    @Test
    void aFailingTaskFailsTheRunAndKeepsTheError() throws SQLException {
        Workflow workflow = Workflow.named("broken")
                .task("boom", c -> { throw new IllegalStateException("no disk"); })
                .task("fine", c -> "done")
                .build();
        UUID run = flow.start(workflow, null);
        Worker worker = flow.worker(workflow);

        while (worker.runOnce()) {
            // until idle
        }

        assertEquals(RunStatus.FAILED, flow.status(run));
        assertEquals("FAILED java.lang.IllegalStateException: no disk",
                query("SELECT status || ' ' || error FROM tasks WHERE name = 'boom'"));
        assertEquals("SUCCEEDED done", query("SELECT status || ' ' || output FROM tasks WHERE name = 'fine'"));
    }

    @Test
    void aTaskWaitsForAllOfItsParents() throws SQLException {
        List<String> order = new ArrayList<>();
        // "join" is listed first, so it runs last only because of its dependencies.
        Workflow workflow = Workflow.named("diamond")
                .task("join", c -> { order.add("join"); return ""; }, "left", "right")
                .task("left", c -> { order.add("left"); return ""; }, "top")
                .task("right", c -> { order.add("right"); return ""; }, "top")
                .task("top", c -> { order.add("top"); return ""; })
                .build();
        UUID run = flow.start(workflow, null);
        Worker worker = flow.worker(workflow);

        worker.runOnce();
        worker.runOnce();
        assertEquals("BLOCKED 1", query("SELECT status || ' ' || remaining_parents FROM tasks WHERE name = 'join'"));
        while (worker.runOnce()) {
            // until idle
        }

        assertEquals(List.of("top", "left", "right", "join"), order);
        assertEquals(RunStatus.SUCCEEDED, flow.status(run));
    }

    @Test
    void aFailureSkipsEverythingBelowItButNotOtherBranches() throws SQLException {
        Workflow workflow = Workflow.named("branches")
                .task("a", c -> "")
                .task("b", c -> { throw new IllegalStateException("bad"); }, "a")
                .task("c", c -> "", "b")
                .task("e", c -> "", "c", "d")
                .task("d", c -> "")
                .build();
        UUID run = flow.start(workflow, null);
        Worker worker = flow.worker(workflow);

        while (worker.runOnce()) {
            // until idle
        }

        assertEquals("a=SUCCEEDED,b=FAILED,c=SKIPPED,d=SUCCEEDED,e=SKIPPED",
                query("SELECT string_agg(name || '=' || status, ',' ORDER BY name) FROM tasks"));
        assertEquals(RunStatus.FAILED, flow.status(run));
    }

    @Test
    void theIdempotencyKeyNamesTheRunAndTask() {
        List<String> keys = new ArrayList<>();
        Workflow workflow = Workflow.named("keys").task("send", c -> { keys.add(c.idempotencyKey()); return null; })
                .build();
        UUID run = flow.start(workflow, null);

        flow.worker(workflow).runOnce();

        assertEquals(List.of(run + ":send"), keys);
    }

    @Test
    void leavesOtherWorkflowsAlone() {
        Workflow mine = Workflow.named("mine").task("a", c -> "").build();
        Workflow theirs = Workflow.named("theirs").task("a", c -> "").build();
        UUID run = flow.start(theirs, null);

        assertFalse(flow.worker(mine).runOnce());
        assertEquals(RunStatus.RUNNING, flow.status(run));
    }

    @Test
    void migratingAgainKeepsTheData() {
        Workflow workflow = Workflow.named("kept").task("a", c -> "").build();
        UUID run = flow.start(workflow, null);

        flow.migrate();

        assertEquals(RunStatus.RUNNING, flow.status(run));
    }

    private static String query(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement();
                ResultSet row = s.executeQuery(sql)) {
            row.next();
            return row.getString(1);
        }
    }
}
