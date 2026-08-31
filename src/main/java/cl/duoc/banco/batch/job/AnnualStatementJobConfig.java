package cl.duoc.banco.batch.job;

import cl.duoc.banco.batch.config.BatchApplicationProperties;
import cl.duoc.banco.batch.domain.AnnualMovement;
import cl.duoc.banco.batch.domain.AnnualMovementInput;
import cl.duoc.banco.batch.listener.JobRunAuditListener;
import cl.duoc.banco.batch.listener.RejectedRecordSkipListener;
import cl.duoc.banco.batch.listener.RetryLoggingListener;
import cl.duoc.banco.batch.partition.LineRangePartitioner;
import cl.duoc.banco.batch.policy.BusinessDataSkipPolicy;
import cl.duoc.banco.batch.policy.RetryBackoffFactory;
import cl.duoc.banco.batch.processor.AnnualMovementProcessor;
import javax.sql.DataSource;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.partition.Partitioner;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.infrastructure.item.database.JdbcBatchItemWriter;
import org.springframework.batch.infrastructure.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.infrastructure.item.file.FlatFileItemReader;
import org.springframework.batch.infrastructure.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.infrastructure.repeat.policy.SimpleCompletionPolicy;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.core.task.TaskExecutor;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

@Configuration
public class AnnualStatementJobConfig {

    @Bean
    public Partitioner annualPartitioner(BatchApplicationProperties properties, ResourceLoader loader) {
        return new LineRangePartitioner(loader.getResource(properties.getInput().getAnnualAccounts()));
    }

    @Bean
    @StepScope
    public FlatFileItemReader<AnnualMovementInput> annualReader(
            BatchApplicationProperties properties, ResourceLoader loader,
            @Value("#{stepExecutionContext['startIndex']}") Long startIndex,
            @Value("#{stepExecutionContext['itemCount']}") Long itemCount,
            @Value("#{stepExecutionContext['partitionNumber']}") Integer partitionNumber) {
        Resource resource = loader.getResource(properties.getInput().getAnnualAccounts());
        return new FlatFileItemReaderBuilder<AnnualMovementInput>()
                .name("annualReader-partition-" + partitionNumber)
                .resource(resource).encoding("UTF-8").strict(true)
                .linesToSkip(Math.toIntExact(startIndex + 1)).maxItemCount(Math.toIntExact(itemCount))
                .delimited().delimiter(",").names("cuenta_id", "fecha", "transaccion", "monto", "descripcion")
                .fieldSetMapper(fields -> new AnnualMovementInput(
                        fields.readString("cuenta_id"), fields.readString("fecha"),
                        fields.readString("transaccion"), fields.readString("monto"),
                        fields.readString("descripcion")))
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<AnnualMovement> annualWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<AnnualMovement>()
                .dataSource(dataSource)
                .sql("""
                        INSERT INTO annual_movements
                            (source_key, account_id, movement_date, movement_type, amount, description, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                        ON CONFLICT (source_key) DO UPDATE SET
                            account_id=EXCLUDED.account_id,
                            movement_date=EXCLUDED.movement_date,
                            movement_type=EXCLUDED.movement_type,
                            amount=EXCLUDED.amount,
                            description=EXCLUDED.description,
                            updated_at=CURRENT_TIMESTAMP
                        """)
                .itemPreparedStatementSetter((item, statement) -> {
                    statement.setString(1, item.sourceKey());
                    statement.setLong(2, item.accountId());
                    statement.setObject(3, item.date());
                    statement.setString(4, item.transaction());
                    statement.setBigDecimal(5, item.amount());
                    statement.setString(6, item.description());
                }).assertUpdates(false).build();
    }

    @Bean
    public Step annualPrepareStep(JobRepository repository, PlatformTransactionManager transactionManager,
                                  JdbcTemplate jdbcTemplate) {
        return new StepBuilder("annualPrepareStep", repository)
                .tasklet((contribution, context) -> {
                    jdbcTemplate.update("DELETE FROM annual_account_summaries");
                    jdbcTemplate.update("DELETE FROM annual_movements");
                    return org.springframework.batch.infrastructure.repeat.RepeatStatus.FINISHED;
                }, transactionManager).build();
    }

    @Bean
    public Step annualWorkerStep(JobRepository repository, PlatformTransactionManager transactionManager,
                                 FlatFileItemReader<AnnualMovementInput> annualReader,
                                 AnnualMovementProcessor processor, JdbcBatchItemWriter<AnnualMovement> annualWriter,
                                 BatchApplicationProperties properties,
                                 RejectedRecordSkipListener skipListener, RetryLoggingListener retryListener) {
        return new StepBuilder("annualWorkerStep", repository)
                .<AnnualMovementInput, AnnualMovement>chunk(
                        new SimpleCompletionPolicy(properties.getTuning().getChunkSize()), transactionManager)
                .reader(annualReader).processor(processor).writer(annualWriter)
                .faultTolerant()
                .skipPolicy(new BusinessDataSkipPolicy(properties.getTuning().getSkipLimit()))
                .retry(TransientDataAccessException.class)
                .retryLimit(properties.getTuning().getRetryLimit())
                .backOffPolicy(RetryBackoffFactory.from(properties))
                .listener(skipListener).listener(retryListener)
                .build();
    }

    @Bean
    public Step annualManagerStep(JobRepository repository,
                                  @Qualifier("annualWorkerStep") Step worker,
                                  @Qualifier("annualPartitioner") Partitioner partitioner,
                                  @Qualifier("partitionTaskExecutor") TaskExecutor executor,
                                  BatchApplicationProperties properties) {
        return new StepBuilder("annualManagerStep", repository)
                .partitioner(worker.getName(), partitioner).step(worker)
                .gridSize(properties.getTuning().getGridSize()).taskExecutor(executor).build();
    }

    @Bean
    public Step annualSummaryStep(JobRepository repository, PlatformTransactionManager transactionManager,
                                  JdbcTemplate jdbcTemplate) {
        return new StepBuilder("annualSummaryStep", repository)
                .tasklet((contribution, context) -> {
                    jdbcTemplate.update("""
                            INSERT INTO annual_account_summaries
                                (account_id, movement_year, movement_count, total_deposits,
                                 total_withdrawals, total_purchases, net_change, generated_at)
                            SELECT account_id,
                                   EXTRACT(YEAR FROM movement_date)::int,
                                   COUNT(*),
                                   COALESCE(SUM(amount) FILTER (WHERE movement_type='deposito'), 0),
                                   COALESCE(SUM(amount) FILTER (WHERE movement_type='retiro'), 0),
                                   COALESCE(SUM(amount) FILTER (WHERE movement_type='compra'), 0),
                                   COALESCE(SUM(CASE WHEN movement_type='deposito' THEN amount ELSE -amount END), 0),
                                   CURRENT_TIMESTAMP
                              FROM annual_movements
                             GROUP BY account_id, EXTRACT(YEAR FROM movement_date)
                            ON CONFLICT (account_id, movement_year) DO UPDATE SET
                                movement_count=EXCLUDED.movement_count,
                                total_deposits=EXCLUDED.total_deposits,
                                total_withdrawals=EXCLUDED.total_withdrawals,
                                total_purchases=EXCLUDED.total_purchases,
                                net_change=EXCLUDED.net_change,
                                generated_at=CURRENT_TIMESTAMP
                            """);
                    return org.springframework.batch.infrastructure.repeat.RepeatStatus.FINISHED;
                }, transactionManager).build();
    }

    @Bean
    public Job annualStatementJob(JobRepository repository,
                                  @Qualifier("annualPrepareStep") Step prepare,
                                  @Qualifier("annualManagerStep") Step manager,
                                  @Qualifier("annualSummaryStep") Step summary,
                                  JobRunAuditListener listener) {
        return new JobBuilder("annualStatementJob", repository)
                .listener(listener).start(prepare).next(manager).next(summary).build();
    }
}
