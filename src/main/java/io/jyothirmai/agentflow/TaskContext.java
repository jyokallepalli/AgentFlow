package io.jyothirmai.agentflow;

import java.util.UUID;

public record TaskContext(UUID runId, String taskName, String input, String idempotencyKey) {
}