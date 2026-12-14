package io.jyothirmai.agentflow;

import java.time.Duration;
import java.util.Objects;

/**
 * How often a task is tried, and how long to wait in between. The wait doubles after each failure.
 *
 * @param maxAttempts all tries, including the first one
 * @param firstWait   the wait after the first failure
 */
public record RetryPolicy(int maxAttempts, Duration firstWait) {
    public static final RetryPolicy DEFAULT = new RetryPolicy(4, Duration.ofSeconds(1));
    private static final Duration LONGEST_WAIT = Duration.ofHours(1);

    public RetryPolicy {
        Objects.requireNonNull(firstWait, "firstWait");
        if (maxAttempts < 1 || firstWait.isNegative()) {
            throw new IllegalArgumentException("Need at least one attempt and a wait that is not negative");
        }
    }

    /**
     * The wait after the given failed attempt, moved up or down by as much as 20% so that tasks
     * which failed together do not all come back together.
     *
     * @param random a number from 0 to 1
     */
    Duration waitAfter(int failedAttempt, double random) {
        double millis = firstWait.toMillis() * Math.pow(2, failedAttempt - 1) * (0.8 + 0.4 * random);
        return Duration.ofMillis((long) Math.min(millis, LONGEST_WAIT.toMillis()));
    }
}
