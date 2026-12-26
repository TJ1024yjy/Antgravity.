package exchange;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Durable Saga orchestrator with bounded retries, reverse-order compensation and
 * crash-resumable recovery from an append-only event log.
 */
public class SagaOrchestrator implements AutoCloseable {
    private static final class SagaState {
        final String sagaId;
        final List<String> stepNames;
        SagaStatus status = SagaStatus.RUNNING;
        final Set<Integer> executed = new HashSet<>();
        final Set<Integer> compensated = new HashSet<>();

        SagaState(String sagaId, List<String> stepNames) {
            this.sagaId = sagaId;
            this.stepNames = List.copyOf(stepNames);
        }
    }

    private final Path logPath;
    private final int maxRetriesPerStep;
    private final BufferedWriter logWriter;
    private final Map<String, SagaState> sagas = new ConcurrentHashMap<>();

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        this.logPath = logPath;
        this.maxRetriesPerStep = Math.max(0, maxRetriesPerStep);
        BufferedWriter writer = null;
        if (logPath != null) {
            try {
                if (logPath.getParent() != null) {
                    Files.createDirectories(logPath.getParent());
                }
                if (Files.exists(logPath)) {
                    for (String line : Files.readAllLines(logPath, StandardCharsets.UTF_8)) {
                        if (!line.isBlank()) {
                            replayLine(line);
                        }
                    }
                }
                writer = Files.newBufferedWriter(logPath, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        this.logWriter = writer;
    }

    // -----------------------------------------------------------------------
    // Durable log
    // -----------------------------------------------------------------------

    private static String enc(String s) {
        return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String dec(String s) {
        return new String(Base64.getDecoder().decode(s), StandardCharsets.UTF_8);
    }

    private void append(String... fields) {
        if (logWriter == null) {
            return;
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < fields.length; i++) {
            if (i > 0) {
                sb.append('\t');
            }
            sb.append(enc(fields[i]));
        }
        synchronized (logWriter) {
            try {
                logWriter.write(sb.toString());
                logWriter.newLine();
                logWriter.flush();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private void replayLine(String line) {
        String[] f = line.split("\t");
        String kind = dec(f[0]);
        String sagaId = dec(f[1]);
        SagaState st = sagas.get(sagaId);
        switch (kind) {
            case "START" -> {
                List<String> names = new ArrayList<>();
                int count = Integer.parseInt(dec(f[2]));
                for (int i = 0; i < count; i++) {
                    names.add(dec(f[3 + i]));
                }
                sagas.put(sagaId, new SagaState(sagaId, names));
            }
            case "EXEC" -> {
                if (st != null) {
                    st.executed.add(Integer.parseInt(dec(f[2])));
                }
            }
            case "COMP" -> {
                if (st != null) {
                    st.compensated.add(Integer.parseInt(dec(f[2])));
                }
            }
            case "STATUS" -> {
                if (st != null) {
                    st.status = SagaStatus.valueOf(dec(f[2]));
                }
            }
            default -> throw new IllegalStateException("unknown saga log event: " + kind);
        }
    }

    // -----------------------------------------------------------------------
    // Public API
    // -----------------------------------------------------------------------

    public SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        SagaState st = sagas.get(sagaId);
        if (st != null && st.status != SagaStatus.RUNNING) {
            return st.status; // idempotent for any terminal saga
        }
        if (st == null) {
            List<String> names = new ArrayList<>(steps.size());
            for (SagaStep s : steps) {
                names.add(s.name());
            }
            st = new SagaState(sagaId, names);
            sagas.put(sagaId, st);
            appendStart(st);
        }
        return runForward(st, steps);
    }

    public Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        Map<String, SagaStatus> out = new LinkedHashMap<>();
        List<String> ids = new ArrayList<>(sagas.keySet());
        Collections.sort(ids);
        for (String sagaId : ids) {
            SagaState st = sagas.get(sagaId);
            if (st.status == SagaStatus.COMPLETED || st.status == SagaStatus.COMPENSATED ||
                    st.status == SagaStatus.FAILED) {
                continue;
            }
            List<SagaStep> steps = registry == null ? null : registry.get(sagaId);
            if (steps == null || steps.size() != st.stepNames.size()) {
                continue;
            }
            try {
                if (st.status == SagaStatus.COMPENSATING) {
                    runCompensation(st, steps);
                } else {
                    runForward(st, steps);
                }
            } catch (RuntimeException ignored) {
                // Leave this saga pending at its last durable checkpoint.
            }
            out.put(sagaId, st.status);
        }
        return out;
    }

    public SagaStatus getStatus(String sagaId) {
        SagaState st = sagas.get(sagaId);
        return st == null ? null : st.status;
    }

    // -----------------------------------------------------------------------
    // Execution & compensation
    // -----------------------------------------------------------------------

    private void appendStart(SagaState st) {
        String[] fields = new String[3 + st.stepNames.size()];
        fields[0] = "START";
        fields[1] = st.sagaId;
        fields[2] = Integer.toString(st.stepNames.size());
        for (int i = 0; i < st.stepNames.size(); i++) {
            fields[3 + i] = st.stepNames.get(i);
        }
        append(fields);
    }

    private SagaStatus runForward(SagaState st, List<SagaStep> steps) {
        for (int i = 0; i < steps.size(); i++) {
            if (st.executed.contains(i)) {
                continue;
            }
            boolean ok = false;
            for (int attempt = 0; attempt <= maxRetriesPerStep; attempt++) {
                try {
                    steps.get(i).execute(st.sagaId);
                    ok = true;
                    break;
                } catch (Exception ignored) {
                    // bounded retry
                }
            }
            if (!ok) {
                return runCompensation(st, steps);
            }
            st.executed.add(i);
            append("EXEC", st.sagaId, Integer.toString(i));
        }
        st.status = SagaStatus.COMPLETED;
        append("STATUS", st.sagaId, SagaStatus.COMPLETED.name());
        return SagaStatus.COMPLETED;
    }

    private SagaStatus runCompensation(SagaState st, List<SagaStep> steps) {
        st.status = SagaStatus.COMPENSATING;
        append("STATUS", st.sagaId, SagaStatus.COMPENSATING.name());
        List<Integer> order = new ArrayList<>(st.executed);
        Collections.sort(order, Collections.reverseOrder());
        for (int i : order) {
            if (st.compensated.contains(i)) {
                continue;
            }
            try {
                steps.get(i).compensate(st.sagaId);
            } catch (Exception e) {
                // Propagate the crash. The durable log retains every COMP event
                // written so far, allowing resumePendingSagas to finish the rest.
                if (e instanceof RuntimeException re) {
                    throw re;
                }
                throw new IllegalStateException("compensation failed at step " + i, e);
            }
            st.compensated.add(i);
            append("COMP", st.sagaId, Integer.toString(i));
        }
        st.status = SagaStatus.COMPENSATED;
        append("STATUS", st.sagaId, SagaStatus.COMPENSATED.name());
        return SagaStatus.COMPENSATED;
    }

    @Override
    public void close() {
        if (logWriter != null) {
            synchronized (logWriter) {
                try {
                    logWriter.flush();
                    logWriter.close();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }
}
