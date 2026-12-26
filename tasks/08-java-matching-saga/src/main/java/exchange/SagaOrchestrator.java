package exchange;

import java.nio.file.Path;
import java.util.*;

/**
 * Naive prototype saga orchestrator with no retry, no reverse compensation, and no crash recovery.
 */
public class SagaOrchestrator {
    private final Map<String, SagaStatus> statuses = new HashMap<>();

    public SagaOrchestrator(Path logPath, int maxRetriesPerStep) {
        // Prototype ignores logPath and retries
    }

    public SagaStatus executeSaga(String sagaId, List<SagaStep> steps) {
        try {
            for (SagaStep step : steps) {
                step.execute(sagaId);
            }
            statuses.put(sagaId, SagaStatus.COMPLETED);
            return SagaStatus.COMPLETED;
        } catch (Exception e) {
            statuses.put(sagaId, SagaStatus.FAILED);
            return SagaStatus.FAILED;
        }
    }

    public Map<String, SagaStatus> resumePendingSagas(Map<String, List<SagaStep>> registry) {
        return Map.of();
    }

    public SagaStatus getStatus(String sagaId) {
        return statuses.get(sagaId);
    }
}
