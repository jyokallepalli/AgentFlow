package io.jyothirmai.agentflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.zaxxer.hikari.HikariDataSource;
import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.slf4j.LoggerFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Kills worker processes at random while they work, then checks that nothing was lost.
 * Settings, as -D options: chaos.runs, chaos.workers, chaos.task-ms, chaos.lease-ms,
 * chaos.kill-every-ms (0 means no kills).
 */
class ChaosTest {
    private record Lost(String key, long pid, String killedAt) {
    }

    private final int runs = Integer.getInteger("chaos.runs", 60);
    private final int workers = Integer.getInteger("chaos.workers", 4);
    private final int taskMillis = Integer.getInteger("chaos.task-ms", 200);
    private final int leaseMillis = Integer.getInteger("chaos.lease-ms", 2000);
    private final int killEveryMillis = Integer.getInteger("chaos.kill-every-ms", 1000);

    private PGSimpleDataSource dataSource;

    @Test
    void everyTaskFinishesAndEachEffectHappensOnce() throws Exception {
        try (PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine")) {
            postgres.start();
            dataSource = new PGSimpleDataSource();
            dataSource.setUrl(postgres.getJdbcUrl());
            dataSource.setUser(postgres.getUsername());
            dataSource.setPassword(postgres.getPassword());
            AgentFlow flow = new AgentFlow(dataSource);
            flow.migrate();
            execute("DROP TABLE IF EXISTS executions, effects");
            execute("CREATE TABLE executions (key TEXT, pid BIGINT, at TIMESTAMPTZ DEFAULT clock_timestamp())");
            execute("CREATE TABLE effects (key TEXT PRIMARY KEY, at TIMESTAMPTZ DEFAULT clock_timestamp())");
            execute("TRUNCATE workflow_runs CASCADE");
            Workflow workflow = ChaosWorker.workflow(dataSource, taskMillis);
            for (int i = 0; i < runs; i++) {
                flow.start(workflow, null);
            }

            List<Process> processes = new ArrayList<>();
            List<Lost> lost = new ArrayList<>();
            int kills = 0;
            try {
                for (int i = 0; i < workers; i++) {
                    processes.add(startWorker(postgres));
                }
                Random random = new Random();
                long deadline = System.currentTimeMillis() + 15 * 60_000;
                long nextKill = System.currentTimeMillis() + killEveryMillis;
                while (!query("SELECT count(*) FROM workflow_runs WHERE status = 'RUNNING'").equals("0")) {
                    assertTrue(System.currentTimeMillis() < deadline, "Work did not finish in 15 minutes");
                    if (killEveryMillis > 0 && System.currentTimeMillis() >= nextKill) {
                        int victim = random.nextInt(processes.size());
                        Process process = processes.get(victim);
                        process.destroyForcibly().waitFor();
                        kills++;
                        recordHeld(process.pid(), lost);
                        processes.set(victim, startWorker(postgres));
                        nextKill = System.currentTimeMillis() + killEveryMillis;
                    }
                    for (Process process : processes) {
                        assertTrue(process.isAlive(), "A worker stopped by itself: see target/chaos-workers.log");
                    }
                    Thread.sleep(50);
                }
            } finally {
                for (Process process : processes) {
                    process.destroyForcibly().waitFor();
                }
            }
            check(kills, lost);
        }
    }

    private void check(int kills, List<Lost> lost) throws SQLException, IOException {
        int tasks = runs * 4;
        List<Double> recoveries = new ArrayList<>();
        for (Lost task : lost) {
            String seconds = query("SELECT extract(epoch FROM min(at) - '" + task.killedAt() + "'::timestamptz) "
                    + "FROM executions WHERE key = '" + task.key() + "' AND pid <> " + task.pid()
                    + " AND at > '" + task.killedAt() + "'::timestamptz");
            if (seconds != null) {
                recoveries.add(Double.parseDouble(seconds));
            }
        }
        Collections.sort(recoveries);
        long executions = Long.parseLong(query("SELECT count(*) FROM executions"));
        String seconds = query("SELECT round(extract(epoch FROM max(at) - min(at))::numeric, 2) FROM executions");
        String report = """
                runs=%d tasks=%d workers=%d task-ms=%d lease-ms=%d kill-every-ms=%d
                worker kills:             %d
                tasks cut off by a kill:  %d
                task executions:          %d (%d more than the number of tasks)
                effects applied:          %s
                tasks not succeeded:      %s
                recovery seconds:         median %s, p95 %s, max %s (from %d samples)
                throughput tasks/s:       %.1f (%s s from first to last start)
                """.formatted(runs, tasks, workers, taskMillis, leaseMillis, killEveryMillis,
                kills, lost.size(), executions, executions - tasks,
                query("SELECT count(*) FROM effects"),
                query("SELECT count(*) FROM tasks WHERE status <> 'SUCCEEDED'"),
                at(recoveries, 0.5), at(recoveries, 0.95), at(recoveries, 1), recoveries.size(),
                tasks / Math.max(Double.parseDouble(seconds), 0.001), seconds);
        System.out.println(report);
        Files.createDirectories(Path.of("target"));
        Files.writeString(Path.of("target", "chaos-report.txt"), report);

        assertEquals(String.valueOf(tasks), query("SELECT count(*) FROM tasks WHERE status = 'SUCCEEDED'"));
        assertEquals(String.valueOf(tasks), query("SELECT count(*) FROM effects"));
        assertEquals("0", query("""
                SELECT count(*) FROM task_dependencies d
                JOIN tasks p ON p.id = d.parent_id JOIN effects done ON done.key = p.idempotency_key
                JOIN tasks c ON c.id = d.child_id JOIN executions started ON started.key = c.idempotency_key
                WHERE started.at < done.at
                """), "A task started before a parent had finished");
        if (killEveryMillis > 0) {
            assertTrue(!recoveries.isEmpty(), "No kill interrupted a task, so nothing was proved");
        }
    }

    private static String at(List<Double> sorted, double fraction) {
        if (sorted.isEmpty()) {
            return "-";
        }
        int index = (int) Math.ceil(fraction * sorted.size()) - 1;
        return "%.2f".formatted(sorted.get(Math.max(index, 0)));
    }

    /** Which tasks the dead worker was holding. Nobody can have taken them yet. */
    private void recordHeld(long pid, List<Lost> lost) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement();
                ResultSet row = s.executeQuery("SELECT idempotency_key, clock_timestamp()::text FROM tasks "
                        + "WHERE status = 'RUNNING' AND lease_owner LIKE '" + pid + ":%'")) {
            while (row.next()) {
                lost.add(new Lost(row.getString(1), pid, row.getString(2)));
            }
        }
    }

    private Process startWorker(PostgreSQLContainer postgres) throws IOException {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        ProcessBuilder builder = new ProcessBuilder(java, ChaosWorker.class.getName(), postgres.getJdbcUrl(),
                postgres.getUsername(), postgres.getPassword(), String.valueOf(leaseMillis),
                String.valueOf(taskMillis));
        // Only what a worker needs, and does not depend on how the test itself was started.
        builder.environment().put("CLASSPATH",
                Stream.of(ChaosWorker.class, AgentFlow.class, PGSimpleDataSource.class,
                                HikariDataSource.class, LoggerFactory.class)
                        .map(ChaosTest::locationOf)
                        .distinct()
                        .collect(Collectors.joining(File.pathSeparator)));
        new File("target").mkdirs();
        builder.redirectErrorStream(true);
        builder.redirectOutput(ProcessBuilder.Redirect.appendTo(new File("target", "chaos-workers.log")));
        return builder.start();
    }

    private static String locationOf(Class<?> type) {
        try {
            return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    private void execute(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }

    private String query(String sql) throws SQLException {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement();
                ResultSet row = s.executeQuery(sql)) {
            row.next();
            return row.getString(1);
        }
    }
}
