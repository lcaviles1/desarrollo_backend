package cl.duoc.banco.batch.listener;

import org.springframework.batch.core.listener.SkipListener;
import org.springframework.batch.core.scope.context.StepContext;
import org.springframework.batch.core.scope.context.StepSynchronizationManager;
import org.springframework.batch.infrastructure.item.file.FlatFileParseException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class RejectedRecordSkipListener implements SkipListener<Object, Object> {

    private final JdbcTemplate jdbcTemplate;

    public RejectedRecordSkipListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void onSkipInRead(Throwable throwable) {
        String raw = throwable instanceof FlatFileParseException parseException
                ? parseException.getInput() : "NO_DISPONIBLE";
        save("READ", raw, throwable);
    }

    @Override
    public void onSkipInProcess(Object item, Throwable throwable) {
        save("PROCESS", String.valueOf(item), throwable);
    }

    @Override
    public void onSkipInWrite(Object item, Throwable throwable) {
        save("WRITE", String.valueOf(item), throwable);
    }

    private void save(String phase, String rawRecord, Throwable throwable) {
        StepContext context = StepSynchronizationManager.getContext();
        String jobName = context == null ? "unknown" : context.getStepExecution().getJobExecution().getJobInstance().getJobName();
        String stepName = context == null ? "unknown" : context.getStepExecution().getStepName();
        long runId = context == null ? 0L
                : context.getStepExecution().getJobExecution().getJobParameters().getLong("run.id", 0L);
        jdbcTemplate.update("""
                INSERT INTO rejected_records(run_id, job_name, step_name, phase, raw_record, error_type, error_message)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """, runId, jobName, stepName, phase, truncate(rawRecord, 2000),
                throwable.getClass().getSimpleName(), truncate(throwable.getMessage(), 1000));
    }

    private String truncate(String value, int max) {
        if (value == null) return null;
        return value.length() <= max ? value : value.substring(0, max);
    }
}
