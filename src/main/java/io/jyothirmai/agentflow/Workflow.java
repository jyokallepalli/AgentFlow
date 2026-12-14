package io.jyothirmai.agentflow;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** A named set of tasks. Immutable once built. */
public final class Workflow {
    private final String name;
    private final Map<String, TaskHandler> tasks;

    private Workflow(String name, Map<String, TaskHandler> tasks) {
        this.name = name;
        this.tasks = tasks;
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

    private static String requireName(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("A name must not be blank");
        }
        return name;
    }

    public static final class Builder {
        private final String name;
        private final Map<String, TaskHandler> tasks = new LinkedHashMap<>();

        private Builder(String name) {
            this.name = name;
        }

        public Builder task(String taskName, TaskHandler handler) {
            requireName(taskName);
            Objects.requireNonNull(handler, "handler");
            if (tasks.putIfAbsent(taskName, handler) != null) {
                throw new IllegalArgumentException("Duplicate task: " + taskName);
            }
            return this;
        }

        public Workflow build() {
            if (tasks.isEmpty()) {
                throw new IllegalStateException("A workflow needs at least one task");
            }
            return new Workflow(name, Collections.unmodifiableMap(new LinkedHashMap<>(tasks)));
        }
    }
}
