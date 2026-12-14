package io.jyothirmai.agentflow;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;
import javax.sql.DataSource;

/** Entry point of the library: creates the tables, starts runs and reports on them. */
public final class AgentFlow {
    private final DataSource dataSource;

    public AgentFlow(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /** Creates any missing tables. Safe to call on every start. */
    public void migrate() {
        String schema = readSchema();
        Database.inTransaction(dataSource, connection -> {
            try (Statement statement = connection.createStatement()) {
                // Two processes starting together must not create the same table at once.
                statement.execute("SELECT pg_advisory_xact_lock(hashtext('agentflow.migrate'))");
                statement.execute(schema);
            }
            return null;
        });
    }

    /** Saves a new run and all of its tasks in one transaction. */
    public UUID start(Workflow workflow, String input) {
        UUID runId = UUID.randomUUID();
        Database.inTransaction(dataSource, connection -> {
            try (PreparedStatement run = connection.prepareStatement(
                    "INSERT INTO workflow_runs (id, workflow, input) VALUES (?, ?, ?)")) {
                run.setObject(1, runId);
                run.setString(2, workflow.name());
                run.setString(3, input);
                run.executeUpdate();
            }
            try (PreparedStatement task = connection.prepareStatement(
                    "INSERT INTO tasks (run_id, name, idempotency_key, status, remaining_parents, max_attempts) "
                            + "VALUES (?, ?, ?, ?, ?, ?)")) {
                for (String name : workflow.tasks().keySet()) {
                    task.setObject(1, runId);
                    task.setString(2, name);
                    task.setString(3, runId + ":" + name);
                    int parents = workflow.parentsOf(name).size();
                    task.setString(4, parents == 0 ? "PENDING" : "BLOCKED");
                    task.setInt(5, parents);
                    task.setInt(6, workflow.retryPolicyOf(name).maxAttempts());
                    task.addBatch();
                }
                task.executeBatch();
            }
            try (PreparedStatement link = connection.prepareStatement("""
                    INSERT INTO task_dependencies (parent_id, child_id)
                    SELECT p.id, c.id FROM tasks p JOIN tasks c ON c.run_id = p.run_id
                    WHERE p.run_id = ? AND p.name = ? AND c.name = ?
                    """)) {
                for (String child : workflow.tasks().keySet()) {
                    for (String parent : workflow.parentsOf(child)) {
                        link.setObject(1, runId);
                        link.setString(2, parent);
                        link.setString(3, child);
                        link.addBatch();
                    }
                }
                link.executeBatch();
            }
            return null;
        });
        return runId;
    }

    public RunStatus status(UUID runId) {
        return Database.inTransaction(dataSource, connection -> readStatus(connection, runId));
    }

    public Worker worker(Workflow... workflows) {
        return new Worker(dataSource, workflows);
    }

    private static RunStatus readStatus(Connection connection, UUID runId) throws SQLException {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT status FROM workflow_runs WHERE id = ?")) {
            select.setObject(1, runId);
            try (ResultSet row = select.executeQuery()) {
                if (!row.next()) {
                    throw new IllegalArgumentException("No such run: " + runId);
                }
                return RunStatus.valueOf(row.getString(1));
            }
        }
    }

    private static String readSchema() {
        try (InputStream in = AgentFlow.class.getResourceAsStream("/agentflow/schema.sql")) {
            if (in == null) {
                throw new IllegalStateException("schema.sql is missing from the library");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
