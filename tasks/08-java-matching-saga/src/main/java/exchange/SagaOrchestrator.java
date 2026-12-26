package exchange;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Crash-recoverable Saga orchestrator with per-step retries, strict reverse-order
 * compensation (excluding failed step), and durable append-only step/compensation journal.
 */
public class SagaOrchestrator implements AutoCloseable {

    private static final class SagaRecord {
        String status = null; // null means started or running without explicit status record
        final Set<Integer> executed = new TreeSet<>();
        final Set<Integer> compensated = new TreeSet<>();
        boolean compensating = false;
    }

    private final Path logPath;
    private final int maxRetriesPerStep;
    private final Map<String, SagaRecord> records = new HashMap<>();
    private final Map<String, SagaStatus> statuses = new ConcurrentHashMap<>();
    private final Map<String, Object> sagaLocks = new ConcurrentHashMap<>();
    private final Object logLock = new Object();
    private RandomAccessFile raf;

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        this.logPath = logPath;
        this.maxRetriesPerStep = Math.max(0, maxRetriesPerStep);
        if (logPath != null) {
            try {
                if (logPath.getParent() != null) Files.createDirectories(logPath.getParent());
                loadExistingLog(logPath);
                this.raf = new RandomAccessFile(logPath.toFile(), "rw");
                this.raf.seek(this.raf.length());
            } catch (IOException e) {
                throw new RuntimeException("Failed to open saga log " + logPath, e);
            }
        }
    }

    private void loadExistingLog(Path path) throws IOException {
        if (!Files.exists(path)) return;
        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        // Ignore any incomplete trailing line from a mid-write crash.
        if (!lines.isEmpty() && lines.get(lines.size() - 1).isEmpty()) {
            // skip
        }
        for (String line : lines) {
            if (line.isEmpty()) continue;
            String[] parts = line.split("\\|", -1);
            if (parts.length < 2) continue; // torn/partial line
            try {
                String type = parts[0];
                String sagaId = new String(Base64.getDecoder().decode(parts[1]), StandardCharsets.UTF_8);
                SagaRecord rec = records.computeIfAbsent(sagaId, k -> new SagaRecord());
                switch (type) {
                    case "RUN" -> {
                        rec.status = SagaStatus.RUNNING.name();
                        statuses.put(sagaId, SagaStatus.RUNNING);
                    }
                    case "DONE" -> {
                        int idx = Integer.parseInt(parts[2]);
                        rec.executed.add(idx);
                    }
                    case "CMP_START" -> {
                        rec.compensating = true;
                        rec.status = SagaStatus.COMPENSATING.name();
                        statuses.put(sagaId, SagaStatus.COMPENSATING);
                    }
                    case "COMP" -> {
                        int idx = Integer.parseInt(parts[2]);
                        rec.compensated.add(idx);
                    }
                    case "STATUS" -> {
                        SagaStatus st = SagaStatus.valueOf(parts[2]);
                        rec.status = st.name();
                        statuses.put(sagaId, st);
                        if (st == SagaStatus.COMPLETED || st == SagaStatus.COMPENSATED) {
                            rec.compensating = false;
                        }
                    }
                    default -> { /* ignore */ }
                }
            } catch (Exception ignored) {
                // Skip malformed trailing record caused by crash during write.
            }
        }
    }

    private void appendLine(String line) {
        synchronized (logLock) {
            if (raf == null) return;
            try {
                raf.write((line + "\n").getBytes(StandardCharsets.UTF_8));
                raf.getChannel().force(false);
            } catch (IOException e) {
                throw new RuntimeException("Failed to write saga log", e);
            }
        }
    }

    private String enc(String s) {
        return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    private Object lockFor(String sagaId) {
        return sagaLocks.computeIfAbsent(sagaId, k -> new Object());
    }

    public SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        synchronized (lockFor(sagaId)) {
            SagaStatus existing = statuses.get(sagaId);
            if (existing == SagaStatus.COMPLETED || existing == SagaStatus.COMPENSATED || existing == SagaStatus.FAILED) {
                return existing;
            }

            SagaRecord rec = records.computeIfAbsent(sagaId, k -> new SagaRecord());
            appendLine("RUN|" + enc(sagaId));
            rec.status = SagaStatus.RUNNING.name();
            statuses.put(sagaId, SagaStatus.RUNNING);

            int failedAt = runExecutePhase(sagaId, steps, rec);
            if (failedAt < 0) {
                appendLine("STATUS|" + enc(sagaId) + "|" + SagaStatus.COMPLETED.name());
                rec.status = SagaStatus.COMPLETED.name();
                statuses.put(sagaId, SagaStatus.COMPLETED);
                return SagaStatus.COMPLETED;
            }

            return compensateFrom(sagaId, steps, rec, failedAt - 1);
        }
    }

    /**
     * Executes not-yet-executed steps starting from the first unexecuted index
     * (used by both fresh execution and forward recovery of interrupted execution).
     * Returns -1 on all-success, or index of the failed step.
     */
    private int runExecutePhase(String sagaId, List<SagaStep> steps, SagaRecord rec) {
        int startIdx = 0;
        while (startIdx < steps.size() && rec.executed.contains(startIdx)) startIdx++;

        for (int i = startIdx; i < steps.size(); i++) {
            if (rec.executed.contains(i)) continue;
            boolean ok = false;
            int attempts = 1 + maxRetriesPerStep;
            for (int attempt = 0; attempt < attempts; attempt++) {
                try {
                    steps.get(i).execute(sagaId);
                    ok = true;
                    break;
                } catch (Exception ignored) {
                }
            }
            if (!ok) return i;
            appendLine("DONE|" + enc(sagaId) + "|" + i);
            rec.executed.add(i);
        }
        return -1;
    }

    private SagaStatus compensateFrom(String sagaId, List<SagaStep> steps, SagaRecord rec, int fromIdx) {
        appendLine("CMP_START|" + enc(sagaId));
        rec.compensating = true;
        rec.status = SagaStatus.COMPENSATING.name();
        statuses.put(sagaId, SagaStatus.COMPENSATING);

        // Strictly reverse order of previously executed steps, descending index.
        for (int j = fromIdx; j >= 0; j--) {
            if (!rec.executed.contains(j) || rec.compensated.contains(j)) continue;
            compensateStep(sagaId, steps.get(j), j);
            appendLine("COMP|" + enc(sagaId) + "|" + j);
            rec.compensated.add(j);
        }

        appendLine("STATUS|" + enc(sagaId) + "|" + SagaStatus.COMPENSATED.name());
        rec.status = SagaStatus.COMPENSATED.name();
        rec.compensating = false;
        statuses.put(sagaId, SagaStatus.COMPENSATED);
        return SagaStatus.COMPENSATED;
    }

    private void compensateStep(String sagaId, SagaStep step, int idx) {
        int attempts = 1 + maxRetriesPerStep;
        for (int attempt = 0; attempt < attempts; attempt++) {
            try {
                step.compensate(sagaId);
                return;
            } catch (Exception ignored) {
            }
        }
        // Compensation failed permanently: continue remaining compensations; status still recorded.
    }

    public Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        Map<String, SagaStatus> result = new LinkedHashMap<>();
        List<String> sagaIds = new ArrayList<>(records.keySet());
        Collections.sort(sagaIds);

        for (String sagaId : sagaIds) {
            List<SagaStep> steps = registry.get(sagaId);
            synchronized (lockFor(sagaId)) {
                SagaRecord rec = records.get(sagaId);
                SagaStatus current = statuses.get(sagaId);
                if (current == SagaStatus.COMPLETED || current == SagaStatus.COMPENSATED) {
                    result.put(sagaId, current);
                    continue;
                }
                if (steps == null || steps.isEmpty()) {
                    // No step implementation available: return best known status (or FAILED).
                    if (current != null) result.put(sagaId, current);
                    continue;
                }

                boolean inCompensation = rec.compensating || !rec.compensated.isEmpty()
                        || SagaStatus.COMPENSATING.name().equals(rec.status);
                if (inCompensation) {
                    int maxExecuted = -1;
                    for (int idx : rec.executed) maxExecuted = Math.max(maxExecuted, idx);
                    SagaStatus st = compensateFrom(sagaId, steps, rec, maxExecuted);
                    result.put(sagaId, st);
                } else {
                    int failedAt = runExecutePhase(sagaId, steps, rec);
                    if (failedAt < 0) {
                        appendLine("STATUS|" + enc(sagaId) + "|" + SagaStatus.COMPLETED.name());
                        rec.status = SagaStatus.COMPLETED.name();
                        statuses.put(sagaId, SagaStatus.COMPLETED);
                        result.put(sagaId, SagaStatus.COMPLETED);
                    } else {
                        SagaStatus st = compensateFrom(sagaId, steps, rec, failedAt - 1);
                        result.put(sagaId, st);
                    }
                }
            }
        }
        return result;
    }

    public SagaStatus getStatus(String sagaId) {
        return statuses.get(sagaId);
    }

    @Override
    public void close() {
        synchronized (logLock) {
            if (raf != null) {
                try {
                    raf.close();
                } catch (IOException ignored) {
                }
                raf = null;
            }
        }
    }
}
