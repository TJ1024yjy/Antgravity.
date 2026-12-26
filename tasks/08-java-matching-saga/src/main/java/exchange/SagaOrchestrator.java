package exchange;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Append-only saga orchestrator with step retries, reverse compensation and
 * crash recovery.
 */
public class SagaOrchestrator {
    private static final class SagaRuntime {
        SagaStatus status = SagaStatus.RUNNING;
        int totalSteps = -1;
        int completedSteps = 0;
        final Set<Integer> compensatedSteps = new HashSet<>();
    }

    private final Path logPath;
    private final int maxRetriesPerStep;
    private final Map<String, SagaRuntime> runtimes = new ConcurrentHashMap<>();
    private final Map<String, Object> sagaLocks = new ConcurrentHashMap<>();
    private final Object logLock = new Object();
    private BufferedWriter writer;

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        this.logPath = logPath;
        this.maxRetriesPerStep = Math.max(0, maxRetriesPerStep);
        if (logPath != null) {
            try {
                Path parent = logPath.toAbsolutePath().getParent();
                if (parent != null) {
                    Files.createDirectories(parent);
                }
                if (Files.exists(logPath)) {
                    recoverLog();
                }
                writer = Files.newBufferedWriter(
                        logPath, StandardCharsets.UTF_8,
                        java.nio.file.StandardOpenOption.CREATE,
                        java.nio.file.StandardOpenOption.APPEND);
            } catch (Exception e) {
                throw new IllegalStateException("failed to initialize saga log: " + logPath, e);
            }
        }
    }

    public SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        Object lock = sagaLocks.computeIfAbsent(sagaId, ignored -> new Object());
        synchronized (lock) {
            SagaRuntime runtime = runtimes.computeIfAbsent(sagaId, ignored -> new SagaRuntime());
            if (runtime.status == SagaStatus.COMPLETED
                    || runtime.status == SagaStatus.COMPENSATED
                    || runtime.status == SagaStatus.FAILED) {
                return runtime.status;
            }
            if (steps == null || steps.isEmpty()) {
                appendEvent(sagaId, "STATUS", SagaStatus.COMPLETED.name());
                runtime.status = SagaStatus.COMPLETED;
                runtime.completedSteps = 0;
                runtime.totalSteps = 0;
                return SagaStatus.COMPLETED;
            }
            if (runtime.totalSteps < 0) {
                runtime.totalSteps = steps.size();
                appendEvent(sagaId, "START", Integer.toString(steps.size()));
            }
            return runForwardAndCompensate(sagaId, steps, runtime);
        }
    }

    public Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        Map<String, SagaStatus> result = new LinkedHashMap<>();
        if (registry == null) {
            return result;
        }
        for (Map.Entry<String, List<SagaStep>> entry : registry.entrySet()) {
            String sagaId = entry.getKey();
            SagaRuntime runtime = runtimes.get(sagaId);
            if (runtime == null) {
                continue;
            }
            if (runtime.status == SagaStatus.COMPLETED
                    || runtime.status == SagaStatus.COMPENSATED) {
                result.put(sagaId, runtime.status);
                continue;
            }
            Object lock = sagaLocks.computeIfAbsent(sagaId, ignored -> new Object());
            synchronized (lock) {
                runtime = runtimes.get(sagaId);
                if (runtime.status == SagaStatus.COMPLETED
                        || runtime.status == SagaStatus.COMPENSATED) {
                    result.put(sagaId, runtime.status);
                    continue;
                }
                result.put(sagaId, runForwardAndCompensate(sagaId, entry.getValue(), runtime));
            }
        }
        return result;
    }

    public SagaStatus getStatus(String sagaId) {
        SagaRuntime runtime = runtimes.get(sagaId);
        return runtime == null ? null : runtime.status;
    }

    private SagaStatus runForwardAndCompensate(String sagaId, List<SagaStep> steps,
                                               SagaRuntime runtime) {
        try {
            while (runtime.completedSteps < steps.size()) {
                int index = runtime.completedSteps;
                SagaStep step = steps.get(index);
                Exception lastFailure = null;
                boolean succeeded = false;

                for (int attempt = 0; attempt <= maxRetriesPerStep; attempt++) {
                    try {
                        step.execute(sagaId);
                        succeeded = true;
                        break;
                    } catch (Exception e) {
                        lastFailure = e;
                    }
                }

                if (!succeeded) {
                    appendEvent(sagaId, "STATUS", SagaStatus.COMPENSATING.name());
                    runtime.status = SagaStatus.COMPENSATING;
                    return compensate(sagaId, steps, runtime, lastFailure);
                }

                runtime.completedSteps = index + 1;
                appendEvent(sagaId, "STEP_COMPLETED", Integer.toString(index));
            }

            runtime.status = SagaStatus.COMPLETED;
            appendEvent(sagaId, "STATUS", SagaStatus.COMPLETED.name());
            return SagaStatus.COMPLETED;
        } catch (Exception unexpected) {
            // Compensation errors leave a resumable FAILED/COMPENSATING state.
            runtime.status = SagaStatus.FAILED;
            appendEvent(sagaId, "STATUS", SagaStatus.FAILED.name());
            return SagaStatus.FAILED;
        }
    }

    private SagaStatus compensate(String sagaId, List<SagaStep> steps, SagaRuntime runtime,
                                  Exception executionFailure) {
        runtime.status = SagaStatus.COMPENSATING;
        for (int index = runtime.completedSteps - 1; index >= 0; index--) {
            if (runtime.compensatedSteps.contains(index)) {
                continue;
            }
            try {
                steps.get(index).compensate(sagaId);
            } catch (Exception e) {
                runtime.status = SagaStatus.FAILED;
                appendEvent(sagaId, "STATUS", SagaStatus.FAILED.name());
                return SagaStatus.FAILED;
            }
            runtime.compensatedSteps.add(index);
            appendEvent(sagaId, "COMPENSATED", Integer.toString(index));
        }
        runtime.status = SagaStatus.COMPENSATED;
        appendEvent(sagaId, "STATUS", SagaStatus.COMPENSATED.name());
        return SagaStatus.COMPENSATED;
    }

    private void appendEvent(String sagaId, String event, String... data) {
        if (logPath == null) {
            return;
        }
        String[] fields = new String[data.length + 3];
        fields[0] = "V1";
        fields[1] = encode(sagaId);
        fields[2] = event;
        for (int i = 0; i < data.length; i++) {
            fields[i + 3] = encode(data[i]);
        }
        String line = String.join("|", fields);
        synchronized (logLock) {
            try {
                writer.write(line);
                writer.newLine();
                writer.flush();
            } catch (Exception e) {
                throw new IllegalStateException("failed to append saga event", e);
            }
        }
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String value) {
        return new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
    }

    private void recoverLog() throws Exception {
        Map<String, SagaRuntime> parsed = new HashMap<>();
        try (BufferedReader reader = Files.newBufferedReader(logPath, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                String[] parts = line.split("\\|", -1);
                if (parts.length < 3 || !"V1".equals(parts[0])) {
                    continue;
                }
                String sagaId = decode(parts[1]);
                String event = parts[2];
                SagaRuntime runtime = parsed.computeIfAbsent(sagaId, ignored -> new SagaRuntime());
                switch (event) {
                    case "START" -> {
                        runtime.totalSteps = Integer.parseInt(decode(parts[3]));
                        runtime.status = SagaStatus.RUNNING;
                    }
                    case "STEP_COMPLETED" -> {
                        int index = Integer.parseInt(decode(parts[3]));
                        runtime.completedSteps = Math.max(runtime.completedSteps, index + 1);
                        if (runtime.status != SagaStatus.COMPENSATING
                                && runtime.status != SagaStatus.COMPENSATED) {
                            runtime.status = SagaStatus.RUNNING;
                        }
                    }
                    case "COMPENSATED" -> {
                        int index = Integer.parseInt(decode(parts[3]));
                        runtime.compensatedSteps.add(index);
                        runtime.status = SagaStatus.COMPENSATING;
                    }
                    case "STATUS" -> runtime.status = SagaStatus.valueOf(decode(parts[3]));
                    default -> {
                        // Ignore future event types.
                    }
                }
            }
        }
        runtimes.putAll(parsed);
    }
}
