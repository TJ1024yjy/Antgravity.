package exchange;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Crash-recoverable distributed Saga orchestrator with per-step retries and
 * strictly reverse-order idempotent compensation persisted to logPath.
 */
public class SagaOrchestrator {
    private static final class SagaState {
        SagaStatus status = SagaStatus.RUNNING;
        final LinkedHashSet<String> completedSteps = new LinkedHashSet<>();
        final Set<String> compensatedSteps = new HashSet<>();
    }

    private final Path logPath;
    private final int maxRetriesPerStep;
    private final Map<String, SagaState> states = new LinkedHashMap<>();
    private final Object lock = new Object();

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        if (maxRetriesPerStep < 0) {
            throw new IllegalArgumentException("maxRetriesPerStep must be >= 0");
        }
        this.logPath = logPath;
        this.maxRetriesPerStep = maxRetriesPerStep;
        if (logPath != null) {
            try {
                if (logPath.getParent() != null) {
                    Files.createDirectories(logPath.getParent());
                }
                if (Files.exists(logPath)) {
                    replayLog();
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }

    private static String dec(String s) {
        return URLDecoder.decode(s, StandardCharsets.UTF_8);
    }

    private void replayLog() throws IOException {
        try (BufferedReader br = Files.newBufferedReader(logPath, StandardCharsets.UTF_8)) {
            String line;
            while ((line = br.readLine()) != null) {
                if (line.isEmpty()) {
                    continue;
                }
                String[] parts = line.split("\t");
                if (parts.length < 3) {
                    continue;
                }
                String type = parts[0];
                String sagaId = dec(parts[1]);
                String val = dec(parts[2]);
                SagaState st = states.computeIfAbsent(sagaId, k -> new SagaState());
                switch (type) {
                    case "STATUS" -> st.status = SagaStatus.valueOf(val);
                    case "STEP_DONE" -> st.completedSteps.add(val);
                    case "COMP_DONE" -> st.compensatedSteps.add(val);
                    default -> {
                    }
                }
            }
        }
    }

    private void appendLog(String line) {
        if (logPath == null) {
            return;
        }
        try (BufferedWriter bw = Files.newBufferedWriter(
                logPath,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
        )) {
            bw.write(line);
            bw.newLine();
            bw.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void setStatus(String sagaId, SagaState state, SagaStatus status) {
        synchronized (lock) {
            state.status = status;
            appendLog("STATUS\t" + enc(sagaId) + "\t" + status.name());
        }
    }

    private void markStepDone(String sagaId, SagaState state, String stepName) {
        synchronized (lock) {
            state.completedSteps.add(stepName);
            appendLog("STEP_DONE\t" + enc(sagaId) + "\t" + enc(stepName));
        }
    }

    private void markCompDone(String sagaId, SagaState state, String stepName) {
        synchronized (lock) {
            state.compensatedSteps.add(stepName);
            appendLog("COMP_DONE\t" + enc(sagaId) + "\t" + enc(stepName));
        }
    }

    private static boolean isTerminal(SagaStatus status) {
        return status == SagaStatus.COMPLETED
                || status == SagaStatus.COMPENSATED
                || status == SagaStatus.FAILED;
    }

    public SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        SagaState state;
        synchronized (lock) {
            state = states.get(sagaId);
            if (state != null && isTerminal(state.status)) {
                return state.status;
            }
            if (state == null) {
                state = new SagaState();
                states.put(sagaId, state);
                appendLog("STATUS\t" + enc(sagaId) + "\t" + SagaStatus.RUNNING.name());
            } else if (state.status == SagaStatus.COMPENSATING) {
                // Resume compensation directly
                return compensateAll(sagaId, state, steps);
            }
        }

        for (SagaStep step : steps) {
            boolean alreadyDone;
            synchronized (lock) {
                alreadyDone = state.completedSteps.contains(step.name());
            }
            if (alreadyDone) {
                continue;
            }

            boolean succeeded = false;
            for (int attempt = 0; attempt <= maxRetriesPerStep; attempt++) {
                try {
                    step.execute(sagaId);
                    succeeded = true;
                    break;
                } catch (Exception e) {
                    // Retry up to maxRetriesPerStep times; let Error propagate to simulate crash.
                }
            }

            if (!succeeded) {
                setStatus(sagaId, state, SagaStatus.COMPENSATING);
                return compensateAll(sagaId, state, steps);
            }
            markStepDone(sagaId, state, step.name());
        }

        setStatus(sagaId, state, SagaStatus.COMPLETED);
        return SagaStatus.COMPLETED;
    }

    private SagaStatus compensateAll(String sagaId, SagaState state, List<SagaStep> steps) {
        Map<String, SagaStep> byName = new HashMap<>();
        for (SagaStep s : steps) {
            byName.put(s.name(), s);
        }

        List<String> completedOrder;
        synchronized (lock) {
            completedOrder = new ArrayList<>(state.completedSteps);
        }

        for (int i = completedOrder.size() - 1; i >= 0; i--) {
            String name = completedOrder.get(i);
            boolean alreadyComp;
            synchronized (lock) {
                alreadyComp = state.compensatedSteps.contains(name);
            }
            if (alreadyComp) {
                continue;
            }
            SagaStep step = byName.get(name);
            if (step == null) {
                setStatus(sagaId, state, SagaStatus.FAILED);
                return SagaStatus.FAILED;
            }

            boolean ok = false;
            for (int attempt = 0; attempt <= maxRetriesPerStep; attempt++) {
                try {
                    step.compensate(sagaId);
                    ok = true;
                    break;
                } catch (Exception e) {
                    // Retry; let Error propagate to simulate mid-compensation crash.
                }
            }
            if (!ok) {
                setStatus(sagaId, state, SagaStatus.FAILED);
                return SagaStatus.FAILED;
            }
            markCompDone(sagaId, state, name);
        }

        setStatus(sagaId, state, SagaStatus.COMPENSATED);
        return SagaStatus.COMPENSATED;
    }

    public Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        List<String> pendingIds = new ArrayList<>();
        synchronized (lock) {
            for (Map.Entry<String, SagaState> e : states.entrySet()) {
                if (!isTerminal(e.getValue().status)) {
                    pendingIds.add(e.getKey());
                }
            }
        }

        Map<String, SagaStatus> results = new HashMap<>();
        for (String id : pendingIds) {
            List<SagaStep> steps = registry.get(id);
            if (steps == null) {
                continue;
            }
            SagaState state;
            synchronized (lock) {
                state = states.get(id);
            }
            if (state.status == SagaStatus.COMPENSATING) {
                results.put(id, compensateAll(id, state, steps));
            } else {
                results.put(id, executeSaga(id, steps));
            }
        }
        return results;
    }

    public SagaStatus getStatus(String sagaId) {
        synchronized (lock) {
            SagaState st = states.get(sagaId);
            return st == null ? null : st.status;
        }
    }
}
