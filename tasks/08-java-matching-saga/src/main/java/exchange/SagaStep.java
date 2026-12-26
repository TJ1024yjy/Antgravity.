package exchange;

public interface SagaStep {
    String name();

    void execute(String sagaId) throws Exception;

    void compensate(String sagaId) throws Exception;
}
