package exchange;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Crash-recoverable saga orchestrator with per-step retries, reverse-order
 * compensation and persistent progress logging.
 */
public class SagaOrchestrator {
    private static final class SagaState {
        SagaStatus status = SagaStatus.RUNNING;
        final TreeSet<Integer> executed = new TreeSet<>();
        final TreeSet<Integer> compensated = new TreeSet<>();
        final Map<Integer, String> stepNames = new HashMap<>();
    }

    private final Path logPath;
    private final int maxRetriesPerStep;
    private final Map<String, SagaState> states = new LinkedHashMap<>();
    private final Object logLock = new Object();
    private DataOutputStream out;

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        this.logPath = logPath;
        this.maxRetriesPerStep = Math.max(0, maxRetriesPerStep);
        if (logPath != null) {
            replayLog(logPath);
            try {
                Path abs = logPath.toAbsolutePath();
                Path parent = abs.getParent();
                if (parent != null) {
                    Files.createDirectories(parent);
                }
                out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(
                        logPath, StandardOpenOption.CREATE, StandardOpenOption.APPEND, StandardOpenOption.WRITE)));
            } catch (IOException e) {
                throw new RuntimeException("failed to open saga log: " + logPath, e);
            }
        }
    }

    private void replayLog(Path path) {
        if (!Files.exists(path)) {
            return;
        }
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(path)))) {
            while (true) {
                int type;
                try {
                    type = in.readByte();
                } catch (EOFException eof) {
                    break;
                }
                if (type == 1) {
                    String sagaId = in.readUTF();
                    SagaState st = states.computeIfAbsent(sagaId, k -> new SagaState());
                    if (!isTerminal(st.status)) {
                        st.status = SagaStatus.RUNNING;
                    }
                } else if (type == 2) {
                    String sagaId = in.readUTF();
                    int idx = in.readInt();
                    String name = in.readUTF();
                    SagaState st = states.computeIfAbsent(sagaId, k -> new SagaState());
                    st.executed.add(idx);
                    st.stepNames.put(idx, name);
                    if (!isTerminal(st.status)) {
                        st.status = SagaStatus.RUNNING;
                    }
                } else if (type == 3) {
                    String sagaId = in.readUTF();
                    SagaState st = states.computeIfAbsent(sagaId, k -> new SagaState());
                    st.status = SagaStatus.COMPENSATING;
                } else if (type == 4) {
                    String sagaId = in.readUTF();
                    int idx = in.readInt();
                    SagaState st = states.computeIfAbsent(sagaId, k -> new SagaState());
                    st.compensated.add(idx);
                    if (!isTerminal(st.status)) {
                        st.status = SagaStatus.COMPENSATING;
                    }
                } else if (type == 5) {
                    String sagaId = in.readUTF();
                    SagaState st = states.computeIfAbsent(sagaId, k -> new SagaState());
                    st.status = SagaStatus.COMPLETED;
                } else if (type == 6) {
                    String sagaId = in.readUTF();
                    SagaState st = states.computeIfAbsent(sagaId, k -> new SagaState());
                    st.status = SagaStatus.COMPENSATED;
                } else {
                    break;
                }
            }
        } catch (EOFException partial) {
            // Ignore a torn trailing record; all earlier records are durable.
        } catch (IOException e) {
            throw new RuntimeException("failed to replay saga log: " + path, e);
        }
    }

    private static boolean isTerminal(SagaStatus st) {
        return st == SagaStatus.COMPLETED || st == SagaStatus.COMPENSATED || st == SagaStatus.FAILED;
    }

    private void writeStart(String sagaId) {
        synchronized (logLock) {
            if (out == null) {
                return;
            }
            try {
                out.writeByte(1);
                out.writeUTF(sagaId);
                out.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private void writeExecuted(String sagaId, int idx, String name) {
        synchronized (logLock) {
            if (out == null) {
                return;
            }
            try {
                out.writeByte(2);
                out.writeUTF(sagaId);
                out.writeInt(idx);
                out.writeUTF(name == null ? "" : name);
                out.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private void writeCompensating(String sagaId) {
        synchronized (logLock) {
            if (out == null) {
                return;
            }
            try {
                out.writeByte(3);
                out.writeUTF(sagaId);
                out.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private void writeCompensated(String sagaId, int idx) {
        synchronized (logLock) {
            if (out == null) {
                return;
            }
            try {
                out.writeByte(4);
                out.writeUTF(sagaId);
                out.writeInt(idx);
                out.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private void writeCompleted(String sagaId) {
        synchronized (logLock) {
            if (out == null) {
                return;
            }
            try {
                out.writeByte(5);
                out.writeUTF(sagaId);
                out.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    private void writeCompensatedDone(String sagaId) {
        synchronized (logLock) {
            if (out == null) {
                return;
            }
            try {
                out.writeByte(6);
                out.writeUTF(sagaId);
                out.flush();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    public synchronized SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        if (sagaId == null) {
            return SagaStatus.FAILED;
        }
        List<SagaStep> stepList = steps == null ? List.of() : steps;
        SagaState st = states.get(sagaId);
        if (st != null && isTerminal(st.status)) {
            return st.status;
        }
        if (st == null) {
            st = new SagaState();
            states.put(sagaId, st);
            writeStart(sagaId);
        } else if (st.status == SagaStatus.COMPENSATING) {
            return compensateRemaining(sagaId, st, stepList);
        } else {
            // A previously pending RUNNING saga: restart its compensation safely.
            st.status = SagaStatus.COMPENSATING;
            writeCompensating(sagaId);
            return compensateRemaining(sagaId, st, stepList);
        }

        for (int i = 0; i < stepList.size(); i++) {
            SagaStep step = stepList.get(i);
            boolean ok = false;
            int attempts = 0;
            while (attempts <= maxRetriesPerStep) {
                try {
                    step.execute(sagaId);
                    ok = true;
                    break;
                } catch (Exception e) {
                    attempts++;
                }
            }
            if (!ok) {
                st.status = SagaStatus.COMPENSATING;
                writeCompensating(sagaId);
                return compensateRemaining(sagaId, st, stepList);
            }
            st.executed.add(i);
            st.stepNames.put(i, step.name());
            writeExecuted(sagaId, i, step.name());
        }
        st.status = SagaStatus.COMPLETED;
        writeCompleted(sagaId);
        return SagaStatus.COMPLETED;
    }

    private SagaStatus compensateRemaining(String sagaId, SagaState st, List<SagaStep> steps) {
        List<Integer> pending = new ArrayList<>();
        for (Integer idx : st.executed) {
            if (!st.compensated.contains(idx)) {
                pending.add(idx);
            }
        }
        Collections.sort(pending, Collections.reverseOrder());
        for (int idx : pending) {
            if (idx < 0 || idx >= steps.size()) {
                // The step is no longer available in the registry; skip it but
                // do not loop forever.
                continue;
            }
            SagaStep step = steps.get(idx);
            try {
                step.compensate(sagaId);
            } catch (RuntimeException e) {
                // A crash during compensation leaves durable progress intact;
                // resumePendingSagas can continue from the exact interruption point.
                throw e;
            } catch (Exception e) {
                throw new RuntimeException("compensation failed for saga " + sagaId + " step " + idx, e);
            }
            st.compensated.add(idx);
            writeCompensated(sagaId, idx);
        }
        st.status = SagaStatus.COMPENSATED;
        writeCompensatedDone(sagaId);
        return SagaStatus.COMPENSATED;
    }

    public synchronized Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        Map<String, SagaStatus> result = new LinkedHashMap<>();
        if (registry == null) {
            return result;
        }
        for (Map.Entry<String, SagaState> en : states.entrySet()) {
            String sagaId = en.getKey();
            SagaState st = en.getValue();
            if (isTerminal(st.status)) {
                continue;
            }
            List<SagaStep> steps = registry.get(sagaId);
            if (steps == null) {
                continue;
            }
            if (st.status != SagaStatus.COMPENSATING) {
                st.status = SagaStatus.COMPENSATING;
                writeCompensating(sagaId);
            }
            SagaStatus finalStatus = compensateRemaining(sagaId, st, steps);
            result.put(sagaId, finalStatus);
        }
        return result;
    }

    public synchronized SagaStatus getStatus(String sagaId) {
        SagaState st = states.get(sagaId);
        return st == null ? null : st.status;
    }
}
