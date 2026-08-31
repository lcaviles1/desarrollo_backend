package cl.duoc.banco.batch.runner;

import cl.duoc.banco.batch.config.BatchApplicationProperties;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.step.StepExecution;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

@Component
public class BatchJobRunner implements ApplicationRunner {

    private static final Logger LOGGER = LoggerFactory.getLogger(BatchJobRunner.class);
    private final JobLauncher jobLauncher;
    private final BatchApplicationProperties properties;
    private final Map<String, Job> jobs = new LinkedHashMap<>();

    public BatchJobRunner(JobLauncher jobLauncher, BatchApplicationProperties properties,
                          @Qualifier("dailyTransactionJob") Job dailyTransactionJob,
                          @Qualifier("monthlyInterestJob") Job monthlyInterestJob,
                          @Qualifier("annualStatementJob") Job annualStatementJob) {
        this.jobLauncher = jobLauncher;
        this.properties = properties;
        jobs.put("daily-transactions", dailyTransactionJob);
        jobs.put("monthly-interest", monthlyInterestJob);
        jobs.put("annual-statements", annualStatementJob);
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        List<Map.Entry<String, Job>> selected = selectJobs(properties.getJob());
        long runId = properties.getRunId() > 0 ? properties.getRunId() : System.currentTimeMillis();
        boolean failed = false;
        LOGGER.info("CONFIGURACION gridSize={} corePool={} maxPool={} chunkSize={} job={}",
                properties.getTuning().getGridSize(), properties.getTuning().getCorePoolSize(),
                properties.getTuning().getMaxPoolSize(), properties.getTuning().getChunkSize(), properties.getJob());

        for (Map.Entry<String, Job> entry : selected) {
            JobExecution execution = jobLauncher.run(entry.getValue(), new JobParametersBuilder()
                    .addLong("run.id", runId)
                    .addString("dataset", "semana_3")
                    .toJobParameters());
            long durationMs = execution.getStartTime() == null || execution.getEndTime() == null
                    ? -1L : Duration.between(execution.getStartTime(), execution.getEndTime()).toMillis();
            var measuredSteps = measuredSteps(execution);
            long read = measuredSteps.stream().mapToLong(StepExecution::getReadCount).sum();
            long written = measuredSteps.stream().mapToLong(StepExecution::getWriteCount).sum();
            long skipped = measuredSteps.stream().mapToLong(StepExecution::getSkipCount).sum();
            LOGGER.info("EXECUTION_SUMMARY|{}|{}|{}|{}|{}|{}", entry.getKey(), execution.getStatus(),
                    durationMs, read, written, skipped);
            failed |= execution.getStatus() != BatchStatus.COMPLETED;
        }
        if (failed) {
            throw new IllegalStateException("Uno o mas jobs finalizaron con error; revise la evidencia de consola");
        }
    }

    private List<Map.Entry<String, Job>> selectJobs(String selection) {
        if (selection == null || selection.isBlank() || selection.equalsIgnoreCase("all")) {
            return List.copyOf(jobs.entrySet());
        }
        Job selected = jobs.get(selection);
        if (selected == null) {
            throw new IllegalArgumentException("Job desconocido: " + selection + ". Opciones: all, "
                    + String.join(", ", jobs.keySet()));
        }
        return List.of(Map.entry(selection, selected));
    }

    private List<StepExecution> measuredSteps(JobExecution execution) {
        var workers = execution.getStepExecutions().stream()
                .filter(step -> step.getStepName().contains(":partition"))
                .toList();
        return workers.isEmpty() ? List.copyOf(execution.getStepExecutions()) : workers;
    }
}
