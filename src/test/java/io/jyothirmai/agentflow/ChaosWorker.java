package io.jyothirmai.agentflow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;

/** A worker in its own process, for ChaosTest to kill. */
public final class ChaosWorker {
    private ChaosWorker() {
    }

    public static void main(String[] args) {
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setUrl(args[0]);
        dataSource.setUser(args[1]);
        dataSource.setPassword(args[2]);
        Duration lease = Duration.ofMillis(Long.parseLong(args[3]));
        long taskMillis = Long.parseLong(args[4]);
        new AgentFlow(dataSource).worker(workflow(dataSource, taskMillis)).lease(lease).run();
    }

    /** A diamond: top, then left and right, then join. */
    static Workflow workflow(DataSource dataSource, long taskMillis) {
        TaskHandler work = context -> {
            write(dataSource, "INSERT INTO executions (key, pid) VALUES (?, " + ProcessHandle.current().pid() + ")",
                    context.idempotencyKey());
            Thread.sleep(taskMillis);
            // The side effect. The key is unique, so doing the task again changes nothing.
            write(dataSource, "INSERT INTO effects (key) VALUES (?) ON CONFLICT (key) DO NOTHING",
                    context.idempotencyKey());
            return "";
        };
        RetryPolicy manyTries = new RetryPolicy(50, Duration.ZERO);
        return Workflow.named("chaos")
                .task("top", work)
                .task("left", work, "top")
                .task("right", work, "top")
                .task("join", work, "left", "right")
                .retry("top", manyTries)
                .retry("left", manyTries)
                .retry("right", manyTries)
                .retry("join", manyTries)
                .build();
    }

    private static void write(DataSource dataSource, String sql, String key) throws SQLException {
        try (Connection connection = dataSource.getConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, key);
            statement.executeUpdate();
        }
    }
}
