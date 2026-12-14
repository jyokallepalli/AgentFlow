package io.jyothirmai.agentflow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

/**
 * Takes tasks that are ready and runs them, one at a time. Many workers, in one process or in many,
 * can share a database.
 *
 * <p>No transaction is open while a task's code runs. Instead the worker holds a lease on the task and
 * renews it. If the worker dies or freezes, the lease runs out and another worker takes the task over.
 * A task can therefore run more than once: side effects must use the idempotency key.
 */
public final class Worker implements Runnable {
    private static final System.Logger LOG = System.getLogger(Worker.class.getName());
    private static final Duration IDLE_WAIT = Duration.ofMillis(100);
    private static final Duration DEFAULT_LEASE = Duration.ofSeconds(10);

    private record Claim(long taskId, String workflow, int attempt, int maxAttempts, long token, TaskContext context) {
    }

    private final DataSource dataSource;
    private final String id = ProcessHandle.current().pid() + ":" + UUID.randomUUID();
    private Duration lease = DEFAULT_LEASE;
    private final Map<String, Workflow> workflows = new HashMap<>();

    Worker(DataSource dataSource, Workflow... definitions) {
        this.dataSource = dataSource;
        for (Workflow workflow : definitions) {
            if (workflows.putIfAbsent(workflow.name(), workflow) != null) {
                throw new IllegalArgumentException("Duplicate workflow: " + workflow.name());
            }
        }
    }

    /**
     * How long a task stays with this worker without a heartbeat. The heartbeat runs three times as
     * often. Shorter means faster recovery and more risk of losing a task to a short pause.
     * Call before the worker starts.
     */
    public Worker lease(Duration duration) {
        if (duration.toMillis() < 100) {
            throw new IllegalArgumentException("The lease must be at least 100 ms");
        }
        this.lease = duration;
        return this;
    }

    /** Keeps running tasks until the thread is interrupted, pausing while there is nothing to do. */
    @Override
    public void run() {
        while (!Thread.currentThread().isInterrupted()) {
            boolean worked = false;
            try {
                worked = runOnce();
            } catch (RuntimeException e) {
                // A short database outage must not stop the worker for good.
                LOG.log(System.Logger.Level.WARNING, "Worker will try again", e);
            }
            if (!worked) {
                try {
                    Thread.sleep(IDLE_WAIT);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /**
     * Runs one task: first one whose worker was lost, otherwise the pending task due the longest.
     * Returns false when there was nothing to do.
     */
    public boolean runOnce() {
        Claim claim = claim(EXPIRED);
        if (claim == null) {
            claim = claim(PENDING);
        }
        if (claim == null) {
            return false;
        }
        // A task that keeps killing its workers must not be retried for ever.
        if (claim.attempt() > claim.maxAttempts()) {
            finish(claim, "DEAD", null, "The lease ran out on the last attempt", null);
            return true;
        }
        TaskHandler handler = workflows.get(claim.workflow()).tasks().get(claim.context().taskName());
        if (handler == null) {
            finish(claim, "DEAD", null, "No handler for task " + claim.context().taskName(), null);
            return true;
        }
        String output;
        CountDownLatch done = startHeartbeat(claim);
        try {
            output = handler.handle(claim.context());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            retryOrGiveUp(claim, e.toString());
            return true;
        } finally {
            done.countDown();
        }
        finish(claim, "SUCCEEDED", output, null, null);
        return true;
    }

    /** Renews the lease until the returned latch is opened. */
    private CountDownLatch startHeartbeat(Claim claim) {
        CountDownLatch done = new CountDownLatch(1);
        long every = lease.toMillis() / 3;
        Thread.ofVirtual().start(() -> {
            try {
                while (!done.await(every, TimeUnit.MILLISECONDS)) {
                    try {
                        renew(claim);
                    } catch (RuntimeException e) {
                        LOG.log(System.Logger.Level.WARNING, "Heartbeat failed, will try again", e);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        return done;
    }

    private void renew(Claim claim) {
        Database.inTransaction(dataSource, connection -> {
            try (PreparedStatement update = connection.prepareStatement(
                    "UPDATE tasks SET lease_until = now() + ? * INTERVAL '1 millisecond' "
                            + "WHERE id = ? AND fencing_token = ? AND status = 'RUNNING'")) {
                update.setLong(1, lease.toMillis());
                update.setLong(2, claim.taskId());
                update.setLong(3, claim.token());
                return update.executeUpdate();
            }
        });
    }

    private void retryOrGiveUp(Claim claim, String error) {
        if (claim.attempt() >= claim.maxAttempts()) {
            finish(claim, "DEAD", null, error, null);
            return;
        }
        RetryPolicy policy = workflows.get(claim.workflow()).retryPolicyOf(claim.context().taskName());
        Duration wait = policy.waitAfter(claim.attempt(), ThreadLocalRandom.current().nextDouble());
        finish(claim, "PENDING", null, error, wait);
    }

    private static final String EXPIRED = """
            SELECT t.id FROM tasks t JOIN workflow_runs w ON w.id = t.run_id
            WHERE t.status = 'RUNNING' AND t.lease_until < now() AND w.workflow = ANY (?)
            ORDER BY t.lease_until LIMIT 1
            FOR UPDATE OF t SKIP LOCKED
            """;
    private static final String PENDING = """
            SELECT t.id FROM tasks t JOIN workflow_runs w ON w.id = t.run_id
            WHERE t.status = 'PENDING' AND t.run_at <= now() AND w.workflow = ANY (?)
            ORDER BY t.run_at, t.id LIMIT 1
            FOR UPDATE OF t SKIP LOCKED
            """;

    private Claim claim(String pick) {
        String sql = """
                UPDATE tasks SET status = 'RUNNING', attempts = attempts + 1, updated_at = now(),
                    lease_owner = ?, lease_until = now() + ? * INTERVAL '1 millisecond',
                    fencing_token = fencing_token + 1
                FROM workflow_runs r
                WHERE r.id = tasks.run_id AND tasks.id = (%s)
                RETURNING tasks.id, r.workflow, tasks.run_id, tasks.name, r.input, tasks.idempotency_key,
                    tasks.attempts, tasks.max_attempts, tasks.fencing_token
                """.formatted(pick);
        return Database.inTransaction(dataSource, connection -> {
            try (PreparedStatement update = connection.prepareStatement(sql)) {
                update.setString(1, id);
                update.setLong(2, lease.toMillis());
                update.setArray(3, connection.createArrayOf("text", workflows.keySet().toArray()));
                try (ResultSet row = update.executeQuery()) {
                    if (!row.next()) {
                        return null;
                    }
                    TaskContext context = new TaskContext(row.getObject(3, UUID.class),
                            row.getString(4), row.getString(5), row.getString(6));
                    return new Claim(row.getLong(1), row.getString(2), row.getInt(7), row.getInt(8),
                            row.getLong(9), context);
                }
            }
        });
    }

    /**
     * In one transaction: saves the result, updates the tasks below it and, at the end, the run.
     *
     * @param retryIn how long a task going back to PENDING must wait; null otherwise
     */
    private void finish(Claim claim, String status, String output, String error, Duration retryIn) {
        UUID runId = claim.context().runId();
        Database.inTransaction(dataSource, connection -> {
            // Locking the run makes "was that the last task?" safe once there are several workers.
            try (PreparedStatement lock = connection.prepareStatement(
                    "SELECT 1 FROM workflow_runs WHERE id = ? FOR UPDATE")) {
                lock.setObject(1, runId);
                lock.executeQuery().close();
            }
            try (PreparedStatement task = connection.prepareStatement(
                    "UPDATE tasks SET status = ?, output = ?, error = ?, updated_at = now(), "
                            + "run_at = now() + ? * INTERVAL '1 millisecond', lease_owner = NULL, lease_until = NULL "
                            + "WHERE id = ? AND fencing_token = ? AND status = 'RUNNING'")) {
                task.setString(1, status);
                task.setString(2, output);
                task.setString(3, error);
                task.setLong(4, retryIn == null ? 0 : retryIn.toMillis());
                task.setLong(5, claim.taskId());
                task.setLong(6, claim.token());
                // The fencing check: a worker that lost its lease changes nothing.
                if (task.executeUpdate() != 1) {
                    LOG.log(System.Logger.Level.WARNING,
                            "Result of task " + claim.taskId() + " rejected: the lease was lost");
                    return null;
                }
            }
            if (status.equals("SUCCEEDED")) {
                releaseChildren(connection, claim.taskId());
            } else if (status.equals("DEAD")) {
                skipDescendants(connection, claim);
            }
            try (PreparedStatement run = connection.prepareStatement("""
                    UPDATE workflow_runs SET updated_at = now(),
                        status = CASE WHEN EXISTS (SELECT 1 FROM tasks WHERE run_id = ? AND status = 'DEAD')
                                      THEN 'FAILED' ELSE 'SUCCEEDED' END
                    WHERE id = ?
                      AND NOT EXISTS (SELECT 1 FROM tasks WHERE run_id = ? AND status IN ('BLOCKED', 'PENDING', 'RUNNING'))
                    """)) {
                run.setObject(1, runId);
                run.setObject(2, runId);
                run.setObject(3, runId);
                run.executeUpdate();
            }
            return null;
        });
    }

    /** Counts one parent off each child; a child with none left becomes ready. */
    private static void releaseChildren(Connection connection, long taskId) throws SQLException {
        try (PreparedStatement update = connection.prepareStatement("""
                UPDATE tasks SET remaining_parents = remaining_parents - 1,
                    status = CASE WHEN remaining_parents = 1 THEN 'PENDING' ELSE status END,
                    updated_at = now()
                WHERE status = 'BLOCKED'
                  AND id IN (SELECT child_id FROM task_dependencies WHERE parent_id = ?)
                """)) {
            update.setLong(1, taskId);
            update.executeUpdate();
        }
    }

    /** Marks everything below a failed task as skipped, however deep. */
    private static void skipDescendants(Connection connection, Claim claim) throws SQLException {
        try (PreparedStatement update = connection.prepareStatement("""
                WITH RECURSIVE below (id) AS (
                    SELECT child_id FROM task_dependencies WHERE parent_id = ?
                    UNION
                    SELECT d.child_id FROM task_dependencies d JOIN below b ON d.parent_id = b.id
                )
                UPDATE tasks SET status = 'SKIPPED', error = ?, updated_at = now()
                WHERE status = 'BLOCKED' AND id IN (SELECT id FROM below)
                """)) {
            update.setLong(1, claim.taskId());
            update.setString(2, "Skipped because " + claim.context().taskName() + " is dead");
            update.executeUpdate();
        }
    }
}
