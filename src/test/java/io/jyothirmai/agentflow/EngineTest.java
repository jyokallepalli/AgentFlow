package io.jyothirmai.agentflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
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
                .retry("boom", new RetryPolicy(1, Duration.ZERO))
                .build();
        UUID run = flow.start(workflow, null);
        Worker worker = flow.worker(workflow);

        while (worker.runOnce()) {
            // until idle
        }

        assertEquals(RunStatus.FAILED, flow.status(run));
        assertEquals("DEAD java.lang.IllegalStateException: no disk",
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
                .retry("b", new RetryPolicy(1, Duration.ZERO))
                .build();
        UUID run = flow.start(workflow, null);
        Worker worker = flow.worker(workflow);

        while (worker.runOnce()) {
            // until idle
        }

        assertEquals("a=SUCCEEDED,b=DEAD,c=SKIPPED,d=SUCCEEDED,e=SKIPPED",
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

    @Test
    void aFailedTaskIsTriedAgainWithTheSameKey() throws SQLException {
        List<String> keys = new ArrayList<>();
        Workflow workflow = Workflow.named("flaky")
                .task("call", c -> {
                    keys.add(c.idempotencyKey());
                    if (keys.size() < 3) {
                        throw new IllegalStateException("network");
                    }
                    return "ok";
                })
                .retry("call", new RetryPolicy(4, Duration.ZERO))
                .build();
        UUID run = flow.start(workflow, null);
        Worker worker = flow.worker(workflow);

        while (worker.runOnce()) {
            // until idle
        }

        assertEquals(List.of(run + ":call", run + ":call", run + ":call"), keys);
        assertEquals("SUCCEEDED 3", query("SELECT status || ' ' || attempts FROM tasks"));
        assertEquals(RunStatus.SUCCEEDED, flow.status(run));
    }

    @Test
    void afterTheLastTryTheTaskIsDeadAndWhatFollowsIsSkipped() throws SQLException {
        Workflow workflow = Workflow.named("hopeless")
                .task("a", c -> { throw new IllegalStateException("still bad"); })
                .task("b", c -> "", "a")
                .retry("a", new RetryPolicy(3, Duration.ZERO))
                .build();
        UUID run = flow.start(workflow, null);
        Worker worker = flow.worker(workflow);

        worker.runOnce();
        worker.runOnce();
        assertEquals(RunStatus.RUNNING, flow.status(run));
        worker.runOnce();

        assertFalse(worker.runOnce());
        assertEquals("a=DEAD 3,b=SKIPPED 0",
                query("SELECT string_agg(name || '=' || status || ' ' || attempts, ',' ORDER BY name) FROM tasks"));
        assertEquals(RunStatus.FAILED, flow.status(run));
    }

    @Test
    void aRetryIsNotTakenBeforeItsWaitIsOver() throws SQLException {
        Workflow workflow = Workflow.named("patient")
                .task("a", c -> { throw new IllegalStateException("later"); })
                .retry("a", new RetryPolicy(2, Duration.ofMinutes(30)))
                .build();
        flow.start(workflow, null);
        Worker worker = flow.worker(workflow);

        worker.runOnce();

        assertFalse(worker.runOnce());
        assertEquals("PENDING true",
                query("SELECT status || ' ' || (run_at > now() + INTERVAL '20 minutes')::text FROM tasks"));
    }

    @Test
    void aWorkerThatLostItsLeaseCannotSaveItsResult() throws SQLException {
        AtomicInteger calls = new AtomicInteger();
        Workflow[] workflow = new Workflow[1];
        workflow[0] = Workflow.named("zombie")
                .task("slow", c -> {
                    if (calls.incrementAndGet() > 1) {
                        return "fresh";
                    }
                    // Stands in for a long freeze: the lease runs out and a second worker takes over.
                    execute("UPDATE tasks SET lease_until = now() - INTERVAL '1 second' WHERE name = 'slow'");
                    flow.worker(workflow[0]).runOnce();
                    return "stale";
                })
                .task("after", c -> "", "slow")
                .build();
        UUID run = flow.start(workflow[0], null);

        flow.worker(workflow[0]).runOnce();

        assertEquals("SUCCEEDED fresh 2",
                query("SELECT status || ' ' || output || ' ' || attempts FROM tasks WHERE name = 'slow'"));
        assertEquals("PENDING 0",
                query("SELECT status || ' ' || remaining_parents FROM tasks WHERE name = 'after'"));
        assertEquals(RunStatus.RUNNING, flow.status(run));
    }

    @Test
    void theHeartbeatKeepsALongTaskWithItsWorker() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        Workflow workflow = Workflow.named("long")
                .task("work", c -> {
                    started.countDown();
                    Thread.sleep(2500);
                    return "";
                })
                .build();
        flow.start(workflow, null);
        Thread first = Thread.ofPlatform().start(() -> flow.worker(workflow).lease(Duration.ofSeconds(1)).runOnce());
        started.await();

        Thread.sleep(1800);
        assertFalse(flow.worker(workflow).runOnce());

        first.join();
        assertEquals("SUCCEEDED 1", query("SELECT status || ' ' || attempts FROM tasks"));
    }

    @Test
    void aTaskThatLosesItsWorkerOnTheLastTryIsDead() throws SQLException {
        Workflow workflow = Workflow.named("poison")
                .task("crash", c -> {
                    throw new AssertionError("must not run");
                })
                .retry("crash", new RetryPolicy(1, Duration.ZERO))
                .build();
        UUID run = flow.start(workflow, null);
        execute("UPDATE tasks SET status = 'RUNNING', attempts = 1, lease_until = now() - INTERVAL '1 second'");

        flow.worker(workflow).runOnce();

        assertEquals("DEAD", query("SELECT status FROM tasks"));
        assertEquals(RunStatus.FAILED, flow.status(run));
    }

    @Test
    void aWorkerSkipsATaskThatAnotherWorkerIsClaiming() throws SQLException {
        List<String> ran = new ArrayList<>();
        Workflow workflow = Workflow.named("two")
                .task("first", c -> { ran.add("first"); return ""; })
                .task("second", c -> { ran.add("second"); return ""; })
                .build();
        flow.start(workflow, null);

        try (Connection other = dataSource.getConnection(); Statement s = other.createStatement()) {
            other.setAutoCommit(false);
            // Stands in for a second worker that is half way through claiming "first".
            s.executeQuery("SELECT id FROM tasks WHERE name = 'first' FOR UPDATE").close();

            // Without SKIP LOCKED this would wait for the lock and time out.
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> flow.worker(workflow).runOnce());

            other.rollback();
        }
        assertEquals(List.of("second"), ran);
    }

    @Test
    void manyWorkersRunEveryTaskExactlyOnce() throws Exception {
        Map<String, AtomicInteger> executions = new ConcurrentHashMap<>();
        TaskHandler count = c -> {
            executions.computeIfAbsent(c.idempotencyKey(), k -> new AtomicInteger()).incrementAndGet();
            return "";
        };
        Workflow workflow = Workflow.named("load")
                .task("top", count)
                .task("left", count, "top")
                .task("right", count, "top")
                .task("join", count, "left", "right")
                .build();
        for (int i = 0; i < 50; i++) {
            flow.start(workflow, null);
        }

        List<Thread> workers = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            workers.add(Thread.ofPlatform().start(flow.worker(workflow)));
        }
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (!query("SELECT count(*) FROM workflow_runs WHERE status = 'RUNNING'").equals("0")
                    && System.nanoTime() < deadline) {
                Thread.sleep(100);
            }
        } finally {
            workers.forEach(Thread::interrupt);
            for (Thread worker : workers) {
                worker.join();
            }
        }

        assertEquals("50", query("SELECT count(*) FROM workflow_runs WHERE status = 'SUCCEEDED'"));
        assertEquals(200, executions.size());
        assertEquals(List.of(), executions.entrySet().stream().filter(e -> e.getValue().get() != 1).toList());
    }

    private static void execute(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }

    private static String query(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement();
                ResultSet row = s.executeQuery(sql)) {
            row.next();
            return row.getString(1);
        }
    }
}
