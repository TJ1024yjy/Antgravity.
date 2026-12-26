package exchange;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32;

/**
 * Crash-recoverable Saga orchestrator with per-step retries, strict reverse-order compensation,
 * idempotent terminal saga replay, and CRC-protected fsynced journal persistence.
 *
 * <p>Journal entries are written and fsynced synchronously before advancing to the next step
 * or compensation, so crashing mid-forward or mid-compensation leaves an exact recovery point
 * on disk. On restart, {@link #resumePendingSagas(Map)} resumes {@code RUNNING} sagas from
 * the first uncompleted step and finishes {@code COMPENSATING} sagas without ever repeating
 * already-compensated steps.
 */
public class SagaOrchestrator {
    private static final byte[] LOG_MAGIC = "SAGALOG1".getBytes(StandardCharsets.US_ASCII);
    private static final byte OP_RUNNING = 1;
    private static final byte OP_STEP_DONE = 2;
    private static final byte OP_COMPENSATING = 3;
    private static final byte OP_COMP_DONE = 4;
    private static final byte OP_COMPLETED = 5;
    private static final byte OP_COMPENSATED = 6;
    private static final byte OP_FAILED = 7;
    private static final int MAX_RECORD_BYTES = 16 * 1024 * 1024;

    private static final class SagaState {
        volatile SagaStatus status = SagaStatus.RUNNING;
        final TreeSet<Integer> completedSteps = new TreeSet<>();
        final Set<Integer> compensatedSteps = new HashSet<>();
    }

    private final Path logPath;
    private final int maxRetriesPerStep;
    private final ReentrantLock logLock = new ReentrantLock();
    private final ConcurrentHashMap<String, SagaState> states = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, ReentrantLock> sagaLocks = new ConcurrentHashMap<>();

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        if (maxRetriesPerStep < 0) {
            throw new IllegalArgumentException("maxRetriesPerStep must be non-negative: " + maxRetriesPerStep);
        }
        this.logPath = logPath;
        this.maxRetriesPerStep = maxRetriesPerStep;
        if (logPath != null) {
            loadJournal();
        }
    }

    public SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        if (sagaId == null) {
            throw new IllegalArgumentException("sagaId must not be null");
        }
        if (steps == null) {
            throw new IllegalArgumentException("steps must not be null");
        }
        ReentrantLock lock = sagaLock(sagaId);
        lock.lock();
        try {
            SagaState state = states.get(sagaId);
            if (state != null) {
                if (isTerminal(state.status)) {
                    return state.status;
                }
                return runFromState(sagaId, steps, state);
            }
            state = new SagaState();
            state.status = SagaStatus.RUNNING;
            states.put(sagaId, state);
            appendRecord(OP_RUNNING, sagaId, -1, "");
            return runFromState(sagaId, steps, state);
        } finally {
            lock.unlock();
        }
    }

    public Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        if (registry == null || registry.isEmpty()) {
            return Map.of();
        }
        List<String> candidates = new ArrayList<>();
        for (Map.Entry<String, SagaState> entry : states.entrySet()) {
            SagaStatus st = entry.getValue().status;
            if ((st == SagaStatus.RUNNING || st == SagaStatus.COMPENSATING)
                    && registry.containsKey(entry.getKey())) {
                candidates.add(entry.getKey());
            }
        }
        if (candidates.isEmpty()) {
            return Map.of();
        }
        Collections.sort(candidates);

        Map<String, SagaStatus> resumed = new LinkedHashMap<>();
        for (String sagaId : candidates) {
            List<SagaStep> steps = registry.get(sagaId);
            if (steps == null) {
                continue;
            }
            ReentrantLock lock = sagaLock(sagaId);
            lock.lock();
            try {
                SagaState state = states.get(sagaId);
                if (state == null || isTerminal(state.status)) {
                    continue;
                }
                SagaStatus finalStatus = runFromState(sagaId, steps, state);
                resumed.put(sagaId, finalStatus);
            } finally {
                lock.unlock();
            }
        }
        return resumed;
    }

    public SagaStatus getStatus(String sagaId) {
        if (sagaId == null) {
            return null;
        }
        SagaState state = states.get(sagaId);
        return state == null ? null : state.status;
    }

    private SagaStatus runFromState(String sagaId, List<SagaStep> steps, SagaState state) {
        if (state.status == SagaStatus.COMPENSATING) {
            return compensateRemaining(sagaId, steps, state);
        }

        // Forward phase: execute any step not yet durably marked completed.
        int maxAttempts = 1 + maxRetriesPerStep;
        for (int i = 0; i < steps.size(); i++) {
            if (state.completedSteps.contains(i)) {
                continue;
            }
            SagaStep step = steps.get(i);
            String stepName = safeName(step);
            boolean succeeded = false;
            for (int attempt = 0; attempt < maxAttempts; attempt++) {
                try {
                    step.execute(sagaId);
                    succeeded = true;
                    break;
                } catch (Exception e) {
                    // Retry until maxRetriesPerStep is exhausted.
                }
            }
            if (succeeded) {
                appendRecord(OP_STEP_DONE, sagaId, i, stepName);
                state.completedSteps.add(i);
            } else {
                appendRecord(OP_COMPENSATING, sagaId, i, stepName);
                state.status = SagaStatus.COMPENSATING;
                return compensateRemaining(sagaId, steps, state);
            }
        }

        appendRecord(OP_COMPLETED, sagaId, -1, "");
        state.status = SagaStatus.COMPLETED;
        return SagaStatus.COMPLETED;
    }

    private SagaStatus compensateRemaining(String sagaId, List<SagaStep> steps, SagaState state) {
        int maxAttempts = 1 + maxRetriesPerStep;
        for (int i = steps.size() - 1; i >= 0; i--) {
            if (!state.completedSteps.contains(i) || state.compensatedSteps.contains(i)) {
                continue;
            }
            SagaStep step = steps.get(i);
            String stepName = safeName(step);
            boolean compensated = false;
            for (int attempt = 0; attempt < maxAttempts; attempt++) {
                try {
                    step.compensate(sagaId);
                    compensated = true;
                    break;
                } catch (Exception e) {
                    // Retry compensation up to maxRetriesPerStep.
                }
            }
            if (!compensated) {
                appendRecord(OP_FAILED, sagaId, i, stepName);
                state.status = SagaStatus.FAILED;
                return SagaStatus.FAILED;
            }
            appendRecord(OP_COMP_DONE, sagaId, i, stepName);
            state.compensatedSteps.add(i);
        }

        appendRecord(OP_COMPENSATED, sagaId, -1, "");
        state.status = SagaStatus.COMPENSATED;
        return SagaStatus.COMPENSATED;
    }

    private void loadJournal() {
        logLock.lock();
        try {
            if (!Files.exists(logPath)) {
                return;
            }
            try (FileChannel ch = FileChannel.open(logPath, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long fileSize = ch.size();
                if (fileSize < LOG_MAGIC.length) {
                    if (fileSize > 0) {
                        ch.truncate(0);
                    }
                    return;
                }
                ByteBuffer magicBuf = ByteBuffer.allocate(LOG_MAGIC.length);
                if (!readFully(ch, magicBuf) || !Arrays.equals(magicBuf.array(), LOG_MAGIC)) {
                    ch.truncate(0);
                    return;
                }

                long validOffset = LOG_MAGIC.length;
                ByteBuffer header = ByteBuffer.allocate(8);
                CRC32 crc = new CRC32();
                while (validOffset + 8 <= fileSize) {
                    header.clear();
                    if (!readFully(ch, header)) {
                        break;
                    }
                    header.flip();
                    int payloadLen = header.getInt();
                    int expectedCrc = header.getInt();
                    if (payloadLen <= 0 || payloadLen > MAX_RECORD_BYTES || validOffset + 8L + payloadLen > fileSize) {
                        break;
                    }
                    ByteBuffer payload = ByteBuffer.allocate(payloadLen);
                    if (!readFully(ch, payload)) {
                        break;
                    }
                    crc.reset();
                    crc.update(payload.array(), 0, payloadLen);
                    if ((int) crc.getValue() != expectedCrc) {
                        break;
                    }
                    payload.flip();
                    if (!applyJournalRecord(payload)) {
                        break;
                    }
                    validOffset += 8L + payloadLen;
                }
                if (validOffset < fileSize) {
                    ch.truncate(validOffset);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load saga journal at " + logPath, e);
        } finally {
            logLock.unlock();
        }
    }

    private boolean applyJournalRecord(ByteBuffer p) {
        if (p.remaining() < 1) {
            return false;
        }
        byte op = p.get();
        String sagaId = readString(p);
        if (sagaId == null || p.remaining() < 4) {
            return false;
        }
        int stepIndex = p.getInt();
        String stepName = readString(p);
        if (stepName == null || p.hasRemaining()) {
            return false;
        }

        SagaState state = states.computeIfAbsent(sagaId, k -> new SagaState());
        switch (op) {
            case OP_RUNNING -> state.status = SagaStatus.RUNNING;
            case OP_STEP_DONE -> {
                if (stepIndex >= 0) {
                    state.completedSteps.add(stepIndex);
                }
            }
            case OP_COMPENSATING -> state.status = SagaStatus.COMPENSATING;
            case OP_COMP_DONE -> {
                if (stepIndex >= 0) {
                    state.compensatedSteps.add(stepIndex);
                }
            }
            case OP_COMPLETED -> state.status = SagaStatus.COMPLETED;
            case OP_COMPENSATED -> state.status = SagaStatus.COMPENSATED;
            case OP_FAILED -> state.status = SagaStatus.FAILED;
            default -> {
                return false;
            }
        }
        return true;
    }

    /**
     * Appends and fsyncs a single CRC-protected journal entry. Opens and closes the channel
     * per append so no OS file handles are leaked (important on Windows when callers delete
     * temporary log files without closing the orchestrator, which has no {@code close()} API).
     */
    private void appendRecord(byte op, String sagaId, int stepIndex, String stepName) {
        if (logPath == null) {
            return;
        }
        byte[] idBytes = sagaId.getBytes(StandardCharsets.UTF_8);
        byte[] nameBytes = stepName.getBytes(StandardCharsets.UTF_8);
        int payloadLen = 1 + (4 + idBytes.length) + 4 + (4 + nameBytes.length);
        ByteBuffer frame = ByteBuffer.allocate(8 + payloadLen);
        frame.putInt(payloadLen);
        frame.putInt(0); // CRC placeholder
        frame.put(op);
        frame.putInt(idBytes.length);
        frame.put(idBytes);
        frame.putInt(stepIndex);
        frame.putInt(nameBytes.length);
        frame.put(nameBytes);
        CRC32 crc = new CRC32();
        crc.update(frame.array(), 8, payloadLen);
        frame.putInt(4, (int) crc.getValue());
        frame.flip();

        logLock.lock();
        try {
            Path parent = logPath.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            try (FileChannel ch = FileChannel.open(logPath,
                    StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long size = ch.size();
                if (size == 0) {
                    ByteBuffer magic = ByteBuffer.wrap(LOG_MAGIC);
                    while (magic.hasRemaining()) {
                        ch.write(magic);
                    }
                } else {
                    ch.position(size);
                }
                while (frame.hasRemaining()) {
                    ch.write(frame);
                }
                ch.force(false);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to append saga journal record to " + logPath, e);
        } finally {
            logLock.unlock();
        }
    }

    private ReentrantLock sagaLock(String sagaId) {
        return sagaLocks.computeIfAbsent(sagaId, k -> new ReentrantLock());
    }

    private static boolean isTerminal(SagaStatus status) {
        return status == SagaStatus.COMPLETED
                || status == SagaStatus.COMPENSATED
                || status == SagaStatus.FAILED;
    }

    private static String safeName(SagaStep step) {
        String name = step.name();
        return name == null ? "" : name;
    }

    private static boolean readFully(FileChannel ch, ByteBuffer dst) throws IOException {
        while (dst.hasRemaining()) {
            int n = ch.read(dst);
            if (n < 0) {
                return false;
            }
        }
        return true;
    }

    private static String readString(ByteBuffer p) {
        if (p.remaining() < 4) {
            return null;
        }
        int len = p.getInt();
        if (len < 0 || len > p.remaining()) {
            return null;
        }
        byte[] bytes = new byte[len];
        p.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
