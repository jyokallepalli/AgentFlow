package io.jyothirmai.agentflow;

@FunctionalInterface
public interface TaskHandler {
    String handle(TaskContext context) throws Exception;
}