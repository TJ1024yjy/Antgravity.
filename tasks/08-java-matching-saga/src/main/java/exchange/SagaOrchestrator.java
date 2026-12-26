package exchange;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Crash-recoverable saga orchestrator with persisted step/compensation
 * checkpoints and strict reverse-order compensation.
 */
public class SagaOrchestrator {

    private static final class Record {
        SagaStatus status = SagaStatus.RUNNING;
        boolean started = false;
        final TreeSet<Integer> completed = new TreeSet<>();
        final TreeSet<Integer> compensated = new TreeSet<>();
    }

    private final Path logPath;
    private final int maxRetries;
    private final Object logLock = new Object();
    private BufferedWriter logWriter;
    private final Map<String, Record> records = new HashMap<>();

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        this.logPath = logPath;
        this.maxRetries = Math.max(0, maxRetriesPerStep);
        if (logPath != null && Files.exists(logPath)) {
            loadLog(logPath);
        }
        if (logPath != null) {
            try {
                logWriter = Files.newBufferedWriter(logPath, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    // ------------------------------------------------------------------ log

    private void loadLog(Path path) {
        try (BufferedReader r = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String line;
            while ((line = r.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) {
                    continue;
                }
                Map<String, Object> rec;
                try {
                    rec = MiniJson.parse(line);
                } catch (RuntimeException torn) {
                    continue; // ignore torn tail record
                }
                String saga = (String) rec.get("saga");
                Record rec2 = records.computeIfAbsent(saga, k -> new Record());
                String op = (String) rec.get("op");
                switch (op) {
                    case "start" -> rec2.started = true;
                    case "step" -> rec2.completed.add((int) ln(rec.get("idx")));
                    case "comp" -> rec2.compensated.add((int) ln(rec.get("idx")));
                    case "status" -> rec2.status = SagaStatus.valueOf((String) rec.get("status"));
                    default -> { }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static long ln(Object o) {
        return ((Number) o).longValue();
    }

    private void logLine(String line) {
        if (logWriter == null) {
            return;
        }
        synchronized (logLock) {
            try {
                logWriter.write(line);
                logWriter.write("\n");
                logWriter.flush();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private void logStatus(String sagaId, SagaStatus status) {
        logLine("{\"op\":\"status\",\"saga\":" + MiniJson.esc(sagaId)
                + ",\"status\":" + MiniJson.esc(status.name()) + "}");
    }

    // -------------------------------------------------------------- execution

    public SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        synchronized (this) {
            Record rec = records.computeIfAbsent(sagaId, k -> new Record());
            if (isTerminal(rec.status)) {
                return rec.status; // idempotent for finished sagas
            }
            if (!rec.started) {
                rec.started = true;
                rec.status = SagaStatus.RUNNING;
                logLine("{\"op\":\"start\",\"saga\":" + MiniJson.esc(sagaId) + "}");
            }

            if (rec.status == SagaStatus.RUNNING) {
                int next = rec.completed.isEmpty() ? 0 : rec.completed.last() + 1;
                for (int i = next; i < steps.size(); i++) {
                    SagaStep step = steps.get(i);
                    boolean ok = false;
                    Exception last = null;
                    for (int attempt = 0; attempt <= maxRetries; attempt++) {
                        try {
                            step.execute(sagaId);
                            ok = true;
                            break;
                        } catch (Exception e) {
                            last = e;
                        }
                    }
                    if (!ok) {
                        rec.status = SagaStatus.COMPENSATING;
                        logStatus(sagaId, SagaStatus.COMPENSATING);
                        return compensate(sagaId, rec, steps, last);
                    }
                    rec.completed.add(i);
                    logLine("{\"op\":\"step\",\"saga\":" + MiniJson.esc(sagaId)
                            + ",\"idx\":" + i + "}");
                }
                rec.status = SagaStatus.COMPLETED;
                logStatus(sagaId, SagaStatus.COMPLETED);
                return SagaStatus.COMPLETED;
            }

            // COMPENSATING: resume interrupted compensation
            return compensate(sagaId, rec, steps, null);
        }
    }

    private SagaStatus compensate(String sagaId, Record rec, List<SagaStep> steps,
                                  Exception cause) {
        for (int idx : rec.completed.descendingSet()) {
            if (rec.compensated.contains(idx)) {
                continue; // never compensate twice
            }
            SagaStep step = idx < steps.size() ? steps.get(idx) : null;
            if (step != null) {
                Exception last = null;
                boolean ok = false;
                for (int attempt = 0; attempt <= maxRetries; attempt++) {
                    try {
                        step.compensate(sagaId);
                        ok = true;
                        break;
                    } catch (Exception e) {
                        last = e;
                    }
                }
                if (!ok) {
                    // keep COMPENSATING persisted so a later resume can continue
                    if (cause != null && last != null) {
                        cause.addSuppressed(last);
                    }
                    throw last != null
                            ? (last instanceof RuntimeException rte ? rte : new RuntimeException(last))
                            : new IllegalStateException("compensation failed for " + sagaId);
                }
            }
            rec.compensated.add(idx);
            logLine("{\"op\":\"comp\",\"saga\":" + MiniJson.esc(sagaId)
                    + ",\"idx\":" + idx + "}");
        }
        rec.status = SagaStatus.COMPENSATED;
        logStatus(sagaId, SagaStatus.COMPENSATED);
        return SagaStatus.COMPENSATED;
    }

    private static boolean isTerminal(SagaStatus s) {
        return s == SagaStatus.COMPLETED || s == SagaStatus.COMPENSATED
                || s == SagaStatus.FAILED;
    }

    public Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        Map<String, SagaStatus> out = new LinkedHashMap<>();
        synchronized (this) {
            for (Map.Entry<String, Record> e : records.entrySet()) {
                String sagaId = e.getKey();
                Record rec = e.getValue();
                if (isTerminal(rec.status)) {
                    out.put(sagaId, rec.status);
                    continue;
                }
                List<SagaStep> steps = registry == null ? null : registry.get(sagaId);
                if (steps == null) {
                    out.put(sagaId, rec.status);
                    continue;
                }
                out.put(sagaId, executeSaga(sagaId, steps));
            }
        }
        return out;
    }

    public SagaStatus getStatus(String sagaId) {
        synchronized (this) {
            Record rec = records.get(sagaId);
            return rec == null ? null : rec.status;
        }
    }
}
