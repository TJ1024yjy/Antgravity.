package exchange;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;

/**
 * Crash-recoverable distributed Saga orchestrator with per-step retries,
 * durable step-by-step logging, strict reverse compensation, and idempotency.
 */
public class SagaOrchestrator {

    private record StepRecord(int index, String name) {}

    private static final class SagaState {
        volatile SagaStatus status;
        final List<StepRecord> completedSteps = new ArrayList<>();
        final Set<Integer> completedIndices = new HashSet<>();
        final Set<Integer> compensatedIndices = new HashSet<>();

        SagaState(SagaStatus status) {
            this.status = status;
        }

        void recordCompleted(int index, String name) {
            if (completedIndices.add(index)) {
                completedSteps.add(new StepRecord(index, name));
            }
        }

        void recordCompensated(int index) {
            compensatedIndices.add(index);
        }

        boolean isTerminal() {
            return status == SagaStatus.COMPLETED
                    || status == SagaStatus.COMPENSATED
                    || status == SagaStatus.FAILED;
        }

        boolean hasUncompensatedSteps() {
            for (StepRecord rec : completedSteps) {
                if (!compensatedIndices.contains(rec.index())) {
                    return true;
                }
            }
            return false;
        }
    }

    private final Path logPath;
    private final int maxRetriesPerStep;
    private final ReentrantLock logLock = new ReentrantLock();
    private final ConcurrentHashMap<String, SagaState> sagas = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Object> sagaLocks = new ConcurrentHashMap<>();

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        this.logPath = logPath;
        this.maxRetriesPerStep = Math.max(0, maxRetriesPerStep);
        if (this.logPath != null) {
            ensureParentDir(this.logPath);
            loadLog(this.logPath);
        }
    }

    public SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        Objects.requireNonNull(sagaId, "sagaId must not be null");
        Objects.requireNonNull(steps, "steps must not be null");

        Object mutex = sagaLocks.computeIfAbsent(sagaId, k -> new Object());
        synchronized (mutex) {
            SagaState existing = sagas.get(sagaId);
            if (existing != null && existing.isTerminal()) {
                return existing.status;
            }
            if (existing != null && (existing.status == SagaStatus.RUNNING || existing.status == SagaStatus.COMPENSATING)) {
                return compensatePendingLocked(sagaId, existing, steps);
            }

            SagaState state = new SagaState(SagaStatus.RUNNING);
            sagas.put(sagaId, state);
            appendEvent("START", sagaId, -1, null);

            for (int i = 0; i < steps.size(); i++) {
                SagaStep step = steps.get(i);
                String stepName = step.name() == null ? ("step-" + i) : step.name();
                boolean succeeded = runWithRetry(() -> step.execute(sagaId));
                if (succeeded) {
                    state.recordCompleted(i, stepName);
                    appendEvent("STEP_DONE", sagaId, i, stepName);
                } else {
                    return compensatePendingLocked(sagaId, state, steps);
                }
            }

            state.status = SagaStatus.COMPLETED;
            appendEvent("COMPLETED", sagaId, -1, null);
            return SagaStatus.COMPLETED;
        }
    }

    public Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        if (registry == null || registry.isEmpty()) {
            return Map.of();
        }
        Map<String, SagaStatus> results = new LinkedHashMap<>();
        List<String> sagaIds = new ArrayList<>(sagas.keySet());
        for (String sagaId : sagaIds) {
            Object mutex = sagaLocks.computeIfAbsent(sagaId, k -> new Object());
            synchronized (mutex) {
                SagaState state = sagas.get(sagaId);
                if (state == null) {
                    continue;
                }
                boolean needsRecovery = state.status == SagaStatus.RUNNING
                        || state.status == SagaStatus.COMPENSATING
                        || (state.status == SagaStatus.FAILED && state.hasUncompensatedSteps());
                if (!needsRecovery) {
                    continue;
                }
                List<SagaStep> steps = registry.get(sagaId);
                if (steps == null) {
                    continue;
                }
                SagaStatus terminal = compensatePendingLocked(sagaId, state, steps);
                results.put(sagaId, terminal);
            }
        }
        return results;
    }

    public SagaStatus getStatus(String sagaId) {
        if (sagaId == null) {
            return null;
        }
        SagaState state = sagas.get(sagaId);
        return state == null ? null : state.status;
    }

    private SagaStatus compensatePendingLocked(String sagaId, SagaState state, List<SagaStep> steps) {
        if (state.status != SagaStatus.COMPENSATING) {
            state.status = SagaStatus.COMPENSATING;
            appendEvent("COMPENSATING", sagaId, -1, null);
        }

        for (int i = state.completedSteps.size() - 1; i >= 0; i--) {
            StepRecord rec = state.completedSteps.get(i);
            if (state.compensatedIndices.contains(rec.index())) {
                continue; // Already compensated before crash: NEVER compensate twice
            }
            SagaStep step = resolveStep(steps, rec);
            if (step == null) {
                state.status = SagaStatus.FAILED;
                appendEvent("FAILED", sagaId, rec.index(), rec.name());
                return SagaStatus.FAILED;
            }
            boolean compensated = runWithRetry(() -> step.compensate(sagaId));
            if (compensated) {
                state.recordCompensated(rec.index());
                appendEvent("COMP_DONE", sagaId, rec.index(), rec.name());
            } else {
                state.status = SagaStatus.FAILED;
                appendEvent("FAILED", sagaId, rec.index(), rec.name());
                return SagaStatus.FAILED;
            }
        }

        state.status = SagaStatus.COMPENSATED;
        appendEvent("COMPENSATED", sagaId, -1, null);
        return SagaStatus.COMPENSATED;
    }

    private static SagaStep resolveStep(List<SagaStep> steps, StepRecord rec) {
        if (rec.index() >= 0 && rec.index() < steps.size()) {
            SagaStep candidate = steps.get(rec.index());
            if (Objects.equals(candidate.name(), rec.name())) {
                return candidate;
            }
        }
        for (SagaStep s : steps) {
            if (Objects.equals(s.name(), rec.name())) {
                return s;
            }
        }
        return (rec.index() >= 0 && rec.index() < steps.size()) ? steps.get(rec.index()) : null;
    }

    @FunctionalInterface
    private interface ThrowingAction {
        void run() throws Exception;
    }

    /**
     * Runs an action with up to maxRetriesPerStep retries on Exception.
     * Deliberately does NOT catch Error so simulated crash Errors abort immediately
     * without corrupting durable log state.
     */
    private boolean runWithRetry(ThrowingAction action) {
        int maxAttempts = 1 + maxRetriesPerStep;
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            try {
                action.run();
                return true;
            } catch (Exception ex) {
                if (attempt + 1 >= maxAttempts) {
                    return false;
                }
            }
        }
        return false;
    }

    private void appendEvent(String eventType, String sagaId, int stepIndex, String stepName) {
        if (logPath == null) {
            return;
        }
        StringBuilder sb = new StringBuilder(128);
        sb.append(eventType).append('\t');
        EngineWal.appendEscaped(sb, sagaId);
        if (stepIndex >= 0) {
            sb.append('\t').append(stepIndex).append('\t');
            EngineWal.appendEscaped(sb, stepName == null ? "" : stepName);
        }
        String payload = sb.toString();
        CRC32 crc = new CRC32();
        byte[] payloadBytes = payload.getBytes(StandardCharsets.UTF_8);
        crc.update(payloadBytes, 0, payloadBytes.length);
        String line = Long.toHexString(crc.getValue()) + "\t" + payload + "\n";

        logLock.lock();
        try {
            Files.writeString(
                    logPath,
                    line,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND
            );
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append saga log: " + logPath, e);
        } finally {
            logLock.unlock();
        }
    }

    private void loadLog(Path path) {
        if (!Files.exists(path)) {
            return;
        }
        try (BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            CRC32 crc = new CRC32();
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isEmpty()) {
                    continue;
                }
                int tab = line.indexOf('\t');
                if (tab <= 0) {
                    continue;
                }
                long expectedCrc;
                try {
                    expectedCrc = Long.parseLong(line.substring(0, tab), 16);
                } catch (NumberFormatException ex) {
                    continue;
                }
                String payload = line.substring(tab + 1);
                crc.reset();
                byte[] payloadBytes = payload.getBytes(StandardCharsets.UTF_8);
                crc.update(payloadBytes, 0, payloadBytes.length);
                if (crc.getValue() != expectedCrc) {
                    continue;
                }
                applyLogPayload(payload);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read saga log: " + path, e);
        }
    }

    private void applyLogPayload(String payload) {
        String[] parts = payload.split("\t", -1);
        if (parts.length < 2) {
            return;
        }
        String type = parts[0];
        String sagaId = EngineWal.unescape(parts[1]);
        SagaState state = sagas.computeIfAbsent(sagaId, k -> new SagaState(SagaStatus.RUNNING));
        switch (type) {
            case "START" -> state.status = SagaStatus.RUNNING;
            case "STEP_DONE" -> {
                if (parts.length >= 4) {
                    int idx = Integer.parseInt(parts[2]);
                    String name = EngineWal.unescape(parts[3]);
                    state.recordCompleted(idx, name);
                }
            }
            case "COMPENSATING" -> state.status = SagaStatus.COMPENSATING;
            case "COMP_DONE" -> {
                if (parts.length >= 3) {
                    int idx = Integer.parseInt(parts[2]);
                    state.recordCompensated(idx);
                }
            }
            case "COMPLETED" -> state.status = SagaStatus.COMPLETED;
            case "COMPENSATED" -> state.status = SagaStatus.COMPENSATED;
            case "FAILED" -> state.status = SagaStatus.FAILED;
            default -> {
                // Ignore unknown event
            }
        }
    }

    private static void ensureParentDir(Path path) {
        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) {
            try {
                Files.createDirectories(parent);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to create saga log directory: " + parent, e);
            }
        }
    }
}
