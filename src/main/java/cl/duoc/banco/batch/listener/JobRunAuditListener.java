package cl.duoc.banco.batch.listener;

import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.listener.JobExecutionListener;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class JobRunAuditListener implements JobExecutionListener {

    private static final Logger LOGGER = LoggerFactory.getLogger(JobRunAuditListener.class);
    private final JdbcTemplate jdbcTemplate;

    public JobRunAuditListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void beforeJob(JobExecution jobExecution) {
        LOGGER.info("JOB_INICIO nombre={} executionId={} parametros={}",
                jobExecution.getJobInstance().getJobName(), jobExecution.getId(), jobExecution.getJobParameters());
        jdbcTemplate.update("""
                INSERT INTO batch_run_audit(job_execution_id, run_id, job_name, status, started_at)
                VALUES (?, ?, ?, 'STARTED', CURRENT_TIMESTAMP)
                ON CONFLICT (job_execution_id) DO UPDATE SET status='STARTED', started_at=CURRENT_TIMESTAMP
                """, jobExecution.getId(), jobExecution.getJobParameters().getLong("run.id", 0L),
                jobExecution.getJobInstance().getJobName());
    }

    @Override
    public void afterJob(JobExecution jobExecution) {
        long durationMs = jobExecution.getStartTime() == null || jobExecution.getEndTime() == null
                ? -1L : Duration.between(jobExecution.getStartTime(), jobExecution.getEndTime()).toMillis();
        var measuredSteps = measuredSteps(jobExecution);
        long read = measuredSteps.stream().mapToLong(StepExecution::getReadCount).sum();
        long written = measuredSteps.stream().mapToLong(StepExecution::getWriteCount).sum();
        long skipped = measuredSteps.stream().mapToLong(StepExecution::getSkipCount).sum();
        jdbcTemplate.update("""
                UPDATE batch_run_audit
                   SET status=?, ended_at=CURRENT_TIMESTAMP, duration_ms=?, read_count=?, write_count=?, skip_count=?
                 WHERE job_execution_id=?
                """, jobExecution.getStatus().name(), durationMs, read, written, skipped, jobExecution.getId());
        LOGGER.info("JOB_FIN nombre={} estado={} duracionMs={} leidos={} escritos={} omitidos={}",
                jobExecution.getJobInstance().getJobName(), jobExecution.getStatus(), durationMs, read, written, skipped);
    }

    private java.util.List<StepExecution> measuredSteps(JobExecution execution) {
        var workers = execution.getStepExecutions().stream()
                .filter(step -> step.getStepName().contains(":partition"))
                .toList();
        return workers.isEmpty() ? java.util.List.copyOf(execution.getStepExecutions()) : workers;
    }
}
