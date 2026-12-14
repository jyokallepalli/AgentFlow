package io.jyothirmai.agentflow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import javax.sql.DataSource;

/**
 * Takes tasks that are ready and runs them, one at a time. Many workers, in one process or in many,
 * can share a database.
 *
 * <p>No transaction is open while a task's code runs.
 */
public final class Worker implements Runnable {
    private static final System.Logger LOG = System.getLogger(Worker.class.getName());
    private static final Duration IDLE_WAIT = Duration.ofMillis(100);

    private record Claim(long taskId, String workflow, int attempt, int maxAttempts, TaskContext context) {
    }

    private final DataSource dataSource;
    private final Map<String, Workflow> workflows = new HashMap<>();

    Worker(DataSource dataSource, Workflow... definitions) {
        this.dataSource = dataSource;
        for (Workflow workflow : definitions) {
            if (workflows.putIfAbsent(workflow.name(), workflow) != null) {
                throw new IllegalArgumentException("Duplicate workflow: " + workflow.name());
            }
        }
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

    /** Runs the pending task that has been due the longest. Returns false when there was nothing to do. */
    public boolean runOnce() {
        Claim claim = claim();
        if (claim == null) {
            return false;
        }
        TaskHandler handler = workflows.get(claim.workflow()).tasks().get(claim.context().taskName());
        if (handler == null) {
            finish(claim, "DEAD", null, "No handler for task " + claim.context().taskName(), null);
            return true;
        }
        String output;
        try {
            output = handler.handle(claim.context());
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            retryOrGiveUp(claim, e.toString());
            return true;
        }
        finish(claim, "SUCCEEDED", output, null, null);
        return true;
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

    private Claim claim() {
        String sql = """
                UPDATE tasks SET status = 'RUNNING', attempts = attempts + 1, updated_at = now()
                FROM workflow_runs r
                WHERE r.id = tasks.run_id
                  AND tasks.id = (SELECT t.id FROM tasks t
                                  JOIN workflow_runs w ON w.id = t.run_id
                                  WHERE t.status = 'PENDING' AND t.run_at <= now() AND w.workflow = ANY (?)
                                  ORDER BY t.run_at, t.id LIMIT 1
                                  FOR UPDATE OF t SKIP LOCKED)
                RETURNING tasks.id, r.workflow, tasks.run_id, tasks.name, r.input, tasks.idempotency_key,
                    tasks.attempts, tasks.max_attempts
                """;
        return Database.inTransaction(dataSource, connection -> {
            try (PreparedStatement update = connection.prepareStatement(sql)) {
                update.setArray(1, connection.createArrayOf("text", workflows.keySet().toArray()));
                try (ResultSet row = update.executeQuery()) {
                    if (!row.next()) {
                        return null;
                    }
                    TaskContext context = new TaskContext(row.getObject(3, UUID.class),
                            row.getString(4), row.getString(5), row.getString(6));
                    return new Claim(row.getLong(1), row.getString(2), row.getInt(7), row.getInt(8), context);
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
                            + "run_at = now() + ? * INTERVAL '1 millisecond' WHERE id = ?")) {
                task.setString(1, status);
                task.setString(2, output);
                task.setString(3, error);
                task.setLong(4, retryIn == null ? 0 : retryIn.toMillis());
                task.setLong(5, claim.taskId());
                if (task.executeUpdate() != 1) {
                    throw new SQLException("Task " + claim.taskId() + " disappeared");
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
