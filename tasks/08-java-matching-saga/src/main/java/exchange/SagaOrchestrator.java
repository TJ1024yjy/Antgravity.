package exchange;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;

/**
 * Crash-recoverable distributed Saga orchestrator with configurable per-step retries,
 * strict reverse-order compensation, idempotent terminal execution, and CRC32 WAL persistence.
 */
public class SagaOrchestrator {

    private static final int SAGA_WAL_MAGIC = 0x53414731; // "SAG1"
    private static final byte EVT_STARTED = 1;
    private static final byte EVT_STEP_DONE = 2;
    private static final byte EVT_COMPENSATING = 3;
    private static final byte EVT_COMP_DONE = 4;
    private static final byte EVT_COMPLETED = 5;
    private static final byte EVT_COMPENSATED = 6;
    private static final byte EVT_COMP_FAILED = 7;

    private static final class SagaState {
        final String sagaId;
        final ReentrantLock lock = new ReentrantLock();
        volatile SagaStatus status;
        final TreeSet<Integer> completedSteps = new TreeSet<>();
        final Set<Integer> compensatedSteps = new HashSet<>();

        SagaState(String sagaId, SagaStatus status) {
            this.sagaId = sagaId;
            this.status = status;
        }
    }

    private final Path logPath;
    private final int maxRetriesPerStep;
    private final ConcurrentHashMap<String, SagaState> sagas = new ConcurrentHashMap<>();
    private final ReentrantLock logLock = new ReentrantLock();

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        if (maxRetriesPerStep < 0) {
            throw new IllegalArgumentException("maxRetriesPerStep must be >= 0");
        }
        this.logPath = logPath;
        this.maxRetriesPerStep = maxRetriesPerStep;
        if (logPath != null) {
            loadWal(logPath);
        }
    }

    public SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        if (sagaId == null || sagaId.isBlank()) {
            throw new IllegalArgumentException("sagaId required");
        }
        Objects.requireNonNull(steps, "steps required");

        SagaState state = sagas.computeIfAbsent(sagaId, id -> new SagaState(id, null));
        state.lock.lock();
        try {
            // Terminal idempotency: COMPLETED or COMPENSATED sagas never re-execute
            if (state.status == SagaStatus.COMPLETED || state.status == SagaStatus.COMPENSATED) {
                return state.status;
            }
            if (state.status == SagaStatus.FAILED && state.completedSteps.isEmpty()) {
                return SagaStatus.FAILED;
            }

            state.status = SagaStatus.RUNNING;
            persistEvent(EVT_STARTED, sagaId, steps.size());

            if (steps.isEmpty()) {
                state.status = SagaStatus.COMPLETED;
                persistEvent(EVT_COMPLETED, sagaId, 0);
                return SagaStatus.COMPLETED;
            }

            for (int i = 0; i < steps.size(); i++) {
                if (state.completedSteps.contains(i)) {
                    continue;
                }
                SagaStep step = steps.get(i);
                boolean stepSucceeded = runWithRetries(() -> step.execute(sagaId));
                if (stepSucceeded) {
                    state.completedSteps.add(i);
                    persistEvent(EVT_STEP_DONE, sagaId, i);
                } else {
                    // Exhausted retries -> transition to COMPENSATING and compensate 0..(i-1) in reverse!
                    state.status = SagaStatus.COMPENSATING;
                    persistEvent(EVT_COMPENSATING, sagaId, i);
                    return compensateRemainingLocked(state, steps);
                }
            }

            state.status = SagaStatus.COMPLETED;
            persistEvent(EVT_COMPLETED, sagaId, steps.size());
            return SagaStatus.COMPLETED;
        } finally {
            state.lock.unlock();
        }
    }

    public Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        if (registry == null || sagas.isEmpty()) {
            return Map.of();
        }
        Map<String, SagaStatus> resumed = new LinkedHashMap<>();
        for (Map.Entry<String, SagaState> entry : sagas.entrySet()) {
            String sagaId = entry.getKey();
            SagaState state = entry.getValue();
            state.lock.lock();
            try {
                if (state.status == SagaStatus.COMPLETED || state.status == SagaStatus.COMPENSATED) {
                    continue;
                }
                List<SagaStep> steps = registry.get(sagaId);
                if (steps == null) {
                    continue;
                }
                // Any interrupted RUNNING, COMPENSATING, or partially-compensated FAILED saga
                // rolls back remaining uncompensated executed steps in strict reverse order!
                state.status = SagaStatus.COMPENSATING;
                persistEvent(EVT_COMPENSATING, sagaId, -1);
                SagaStatus finalStatus = compensateRemainingLocked(state, steps);
                resumed.put(sagaId, finalStatus);
            } finally {
                state.lock.unlock();
            }
        }
        return resumed;
    }

    public SagaStatus getStatus(String sagaId) {
        if (sagaId == null) {
            return null;
        }
        SagaState st = sagas.get(sagaId);
        return st == null ? null : st.status;
    }

    private SagaStatus compensateRemainingLocked(SagaState state, List<SagaStep> steps) {
        // Compensate completed steps in strict reverse order, skipping any already compensated!
        for (Integer idx : state.completedSteps.descendingSet()) {
            if (state.compensatedSteps.contains(idx)) {
                continue;
            }
            if (idx < 0 || idx >= steps.size()) {
                continue;
            }
            SagaStep step = steps.get(idx);
            boolean compOk = runWithRetries(() -> step.compensate(state.sagaId));
            if (!compOk) {
                state.status = SagaStatus.FAILED;
                persistEvent(EVT_COMP_FAILED, state.sagaId, idx);
                return SagaStatus.FAILED;
            }
            state.compensatedSteps.add(idx);
            persistEvent(EVT_COMP_DONE, state.sagaId, idx);
        }

        state.status = SagaStatus.COMPENSATED;
        persistEvent(EVT_COMPENSATED, state.sagaId, 0);
        return SagaStatus.COMPENSATED;
    }

    @FunctionalInterface
    private interface ThrowingAction {
        void run() throws Exception;
    }

    private boolean runWithRetries(ThrowingAction action) {
        int maxAttempts = 1 + maxRetriesPerStep;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                action.run();
                return true;
            } catch (Exception e) {
                if (attempt == maxAttempts) {
                    return false;
                }
            }
        }
        return false;
    }

    // --- Durable CRC32 Event Log ---

    private void loadWal(Path path) {
        try {
            if (!Files.exists(path) || Files.size(path) == 0) {
                return;
            }
            byte[] bytes = Files.readAllBytes(path);
            int offset = 0;
            while (offset + 12 <= bytes.length) {
                ByteBuffer hdr = ByteBuffer.wrap(bytes, offset, 12);
                int magic = hdr.getInt();
                if (magic != SAGA_WAL_MAGIC) {
                    break;
                }
                int expectedCrc = hdr.getInt();
                int len = hdr.getInt();
                if (len <= 0 || offset + 12L + len > bytes.length) {
                    break;
                }
                CRC32 crc = new CRC32();
                crc.update(bytes, offset + 12, len);
                if ((int) crc.getValue() != expectedCrc) {
                    break;
                }

                try (DataInputStream in = new DataInputStream(
                        new ByteArrayInputStream(bytes, offset + 12, len))) {
                    byte evt = in.readByte();
                    String sagaId = in.readUTF();
                    int stepIndex = in.readInt();

                    SagaState st = sagas.computeIfAbsent(sagaId, id -> new SagaState(id, SagaStatus.RUNNING));
                    switch (evt) {
                        case EVT_STARTED -> {
                            if (st.status == null) {
                                st.status = SagaStatus.RUNNING;
                            }
                        }
                        case EVT_STEP_DONE -> {
                            st.completedSteps.add(stepIndex);
                            if (st.status == null) {
                                st.status = SagaStatus.RUNNING;
                            }
                        }
                        case EVT_COMPENSATING -> st.status = SagaStatus.COMPENSATING;
                        case EVT_COMP_DONE -> {
                            st.compensatedSteps.add(stepIndex);
                            st.status = SagaStatus.COMPENSATING;
                        }
                        case EVT_COMPLETED -> st.status = SagaStatus.COMPLETED;
                        case EVT_COMPENSATED -> st.status = SagaStatus.COMPENSATED;
                        case EVT_COMP_FAILED -> st.status = SagaStatus.FAILED;
                        default -> {
                        }
                    }
                }
                offset += 12 + len;
            }

            if (offset < bytes.length) {
                try (FileChannel ch = FileChannel.open(path, StandardOpenOption.WRITE)) {
                    ch.truncate(offset);
                    ch.force(true);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load Saga WAL", e);
        }
    }

    private void persistEvent(byte evtType, String sagaId, int stepIndex) {
        if (logPath == null) {
            return;
        }
        logLock.lock();
        try {
            if (logPath.getParent() != null) {
                Files.createDirectories(logPath.getParent());
            }
            ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
            try (DataOutputStream dout = new DataOutputStream(baos)) {
                dout.writeByte(evtType);
                dout.writeUTF(sagaId);
                dout.writeInt(stepIndex);
            }
            byte[] payload = baos.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(payload);

            ByteBuffer frame = ByteBuffer.allocate(12 + payload.length);
            frame.putInt(SAGA_WAL_MAGIC);
            frame.putInt((int) crc.getValue());
            frame.putInt(payload.length);
            frame.put(payload);
            frame.flip();

            try (FileChannel ch = FileChannel.open(
                    logPath,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND
            )) {
                while (frame.hasRemaining()) {
                    ch.write(frame);
                }
                ch.force(true);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist Saga event", e);
        } finally {
            logLock.unlock();
        }
    }
}
