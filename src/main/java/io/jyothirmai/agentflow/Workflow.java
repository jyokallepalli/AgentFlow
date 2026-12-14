package io.jyothirmai.agentflow;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;

/** A named graph of tasks, with no cycles. Immutable once built. */
public final class Workflow {
    private final String name;
    private final Map<String, TaskHandler> tasks;

    private final Map<String, List<String>> parents;

    private final Map<String, RetryPolicy> retries;

    private Workflow(String name, Map<String, TaskHandler> tasks, Map<String, List<String>> parents,
            Map<String, RetryPolicy> retries) {
        this.name = name;
        this.tasks = tasks;
        this.parents = parents;
        this.retries = retries;
    }

    public static Builder named(String name) {
        return new Builder(requireName(name));
    }

    public String name() {
        return name;
    }

    /** Task names to handlers, in the order they were added. */
    Map<String, TaskHandler> tasks() {
        return tasks;
    }

    RetryPolicy retryPolicyOf(String taskName) {
        return retries.getOrDefault(taskName, RetryPolicy.DEFAULT);
    }

    /** The tasks that must succeed before this one can start. */
    List<String> parentsOf(String taskName) {
        return parents.get(taskName);
    }

    private static String requireName(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("A name must not be blank");
        }
        return name;
    }

    public static final class Builder {
        private final String name;
        private final Map<String, TaskHandler> tasks = new LinkedHashMap<>();

        private final Map<String, List<String>> parents = new LinkedHashMap<>();

        private final Map<String, RetryPolicy> retries = new LinkedHashMap<>();

        private Builder(String name) {
            this.name = name;
        }

        /**
         * Adds a task. It starts only after every task named in {@code dependsOn} has succeeded.
         * Those tasks may be added before or after this one.
         */
        public Builder task(String taskName, TaskHandler handler, String... dependsOn) {
            requireName(taskName);
            Objects.requireNonNull(handler, "handler");
            if (tasks.putIfAbsent(taskName, handler) != null) {
                throw new IllegalArgumentException("Duplicate task: " + taskName);
            }
            parents.put(taskName, Arrays.stream(dependsOn).distinct().toList());
            return this;
        }

        /** Replaces {@link RetryPolicy#DEFAULT} for one task. */
        public Builder retry(String taskName, RetryPolicy policy) {
            retries.put(requireName(taskName), Objects.requireNonNull(policy, "policy"));
            return this;
        }

        public Workflow build() {
            if (tasks.isEmpty()) {
                throw new IllegalStateException("A workflow needs at least one task");
            }
            rejectUnknownTasks();
            for (String taskName : retries.keySet()) {
                if (!tasks.containsKey(taskName)) {
                    throw new IllegalStateException("Retry policy for an unknown task: " + taskName);
                }
            }
            rejectCycles();
            return new Workflow(name, Collections.unmodifiableMap(new LinkedHashMap<>(tasks)),
                    Map.copyOf(parents), Map.copyOf(retries));
        }

        private void rejectUnknownTasks() {
            parents.forEach((task, needed) -> {
                for (String parent : needed) {
                    if (!tasks.containsKey(parent)) {
                        throw new IllegalStateException(task + " depends on an unknown task: " + parent);
                    }
                }
            });
        }

        /** Topological sort (Kahn's algorithm): tasks that can never be reached are on or behind a cycle. */
        private void rejectCycles() {
            Map<String, Integer> waitingFor = new LinkedHashMap<>();
            Map<String, List<String>> children = new LinkedHashMap<>();
            Queue<String> ready = new ArrayDeque<>();
            parents.forEach((task, needed) -> {
                waitingFor.put(task, needed.size());
                if (needed.isEmpty()) {
                    ready.add(task);
                }
                needed.forEach(parent -> children.computeIfAbsent(parent, k -> new ArrayList<>()).add(task));
            });
            while (!ready.isEmpty()) {
                String done = ready.remove();
                waitingFor.remove(done);
                for (String child : children.getOrDefault(done, List.of())) {
                    if (waitingFor.merge(child, -1, Integer::sum) == 0) {
                        ready.add(child);
                    }
                }
            }
            if (!waitingFor.isEmpty()) {
                throw new IllegalStateException("These tasks can never start because of a cycle: "
                        + String.join(", ", waitingFor.keySet()));
            }
        }
    }
}
