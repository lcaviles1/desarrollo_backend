package cl.duoc.banco.batch.job;

import cl.duoc.banco.batch.config.BatchApplicationProperties;
import cl.duoc.banco.batch.domain.ProcessedTransaction;
import cl.duoc.banco.batch.domain.TransactionInput;
import cl.duoc.banco.batch.listener.JobRunAuditListener;
import cl.duoc.banco.batch.listener.RejectedRecordSkipListener;
import cl.duoc.banco.batch.listener.RetryLoggingListener;
import cl.duoc.banco.batch.partition.LineRangePartitioner;
import cl.duoc.banco.batch.policy.BusinessDataSkipPolicy;
import cl.duoc.banco.batch.policy.RetryBackoffFactory;
import cl.duoc.banco.batch.processor.TransactionProcessor;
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
import org.springframework.batch.infrastructure.item.file.transform.DelimitedLineTokenizer;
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
public class DailyTransactionJobConfig {

    @Bean
    public Partitioner transactionPartitioner(BatchApplicationProperties properties, ResourceLoader loader) {
        return new LineRangePartitioner(loader.getResource(properties.getInput().getTransactions()));
    }

    @Bean
    @StepScope
    public FlatFileItemReader<TransactionInput> transactionReader(
            BatchApplicationProperties properties,
            ResourceLoader loader,
            @Value("#{stepExecutionContext['startIndex']}") Long startIndex,
            @Value("#{stepExecutionContext['itemCount']}") Long itemCount,
            @Value("#{stepExecutionContext['partitionNumber']}") Integer partitionNumber) {
        Resource resource = loader.getResource(properties.getInput().getTransactions());
        DelimitedLineTokenizer tokenizer = new DelimitedLineTokenizer(",");
        tokenizer.setNames("id", "fecha", "monto", "tipo");
        return new FlatFileItemReaderBuilder<TransactionInput>()
                .name("transactionReader-partition-" + partitionNumber)
                .resource(resource)
                .encoding("UTF-8")
                .strict(true)
                .linesToSkip(Math.toIntExact(startIndex + 1))
                .maxItemCount(Math.toIntExact(itemCount))
                .lineMapper((line, lineNumber) -> {
                    var fields = tokenizer.tokenize(line);
                    return new TransactionInput(fields.readString("id"), fields.readString("fecha"),
                            fields.readString("monto"), fields.readString("tipo"), lineNumber);
                })
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<ProcessedTransaction> transactionWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<ProcessedTransaction>()
                .dataSource(dataSource)
                .sql("""
                        INSERT INTO processed_transactions
                            (transaction_id, transaction_date, amount, transaction_type, anomaly,
                             anomaly_reason, source_line, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                        ON CONFLICT (transaction_id) DO UPDATE SET
                            transaction_date=EXCLUDED.transaction_date,
                            amount=EXCLUDED.amount,
                            transaction_type=EXCLUDED.transaction_type,
                            anomaly=EXCLUDED.anomaly,
                            anomaly_reason=EXCLUDED.anomaly_reason,
                            source_line=EXCLUDED.source_line,
                            updated_at=CURRENT_TIMESTAMP
                        WHERE processed_transactions.source_line <= EXCLUDED.source_line
                        """)
                .itemPreparedStatementSetter((item, statement) -> {
                    statement.setLong(1, item.id());
                    statement.setObject(2, item.date());
                    statement.setBigDecimal(3, item.amount());
                    statement.setString(4, item.type());
                    statement.setBoolean(5, item.anomaly());
                    statement.setString(6, item.anomalyReason());
                    statement.setInt(7, item.sourceLine());
                })
                .assertUpdates(false)
                .build();
    }

    @Bean
    public Step transactionPrepareStep(JobRepository repository, PlatformTransactionManager transactionManager,
                                       JdbcTemplate jdbcTemplate) {
        return new StepBuilder("transactionPrepareStep", repository)
                .tasklet((contribution, context) -> {
                    jdbcTemplate.update("DELETE FROM daily_transaction_summary");
                    jdbcTemplate.update("DELETE FROM processed_transactions");
                    return org.springframework.batch.infrastructure.repeat.RepeatStatus.FINISHED;
                }, transactionManager).build();
    }

    @Bean
    public Step transactionWorkerStep(JobRepository repository, PlatformTransactionManager transactionManager,
                                      FlatFileItemReader<TransactionInput> transactionReader,
                                      TransactionProcessor processor,
                                      JdbcBatchItemWriter<ProcessedTransaction> transactionWriter,
                                      BatchApplicationProperties properties,
                                      RejectedRecordSkipListener skipListener,
                                      RetryLoggingListener retryListener) {
        return new StepBuilder("transactionWorkerStep", repository)
                .<TransactionInput, ProcessedTransaction>chunk(
                        new SimpleCompletionPolicy(properties.getTuning().getChunkSize()), transactionManager)
                .reader(transactionReader)
                .processor(processor)
                .writer(transactionWriter)
                .faultTolerant()
                .skipPolicy(new BusinessDataSkipPolicy(properties.getTuning().getSkipLimit()))
                .retry(TransientDataAccessException.class)
                .retryLimit(properties.getTuning().getRetryLimit())
                .backOffPolicy(RetryBackoffFactory.from(properties))
                .listener(skipListener)
                .listener(retryListener)
                .build();
    }

    @Bean
    public Step transactionManagerStep(JobRepository repository,
                                       @Qualifier("transactionWorkerStep") Step worker,
                                       @Qualifier("transactionPartitioner") Partitioner partitioner,
                                       @Qualifier("partitionTaskExecutor") TaskExecutor executor,
                                       BatchApplicationProperties properties) {
        return new StepBuilder("transactionManagerStep", repository)
                .partitioner(worker.getName(), partitioner)
                .step(worker)
                .gridSize(properties.getTuning().getGridSize())
                .taskExecutor(executor)
                .build();
    }

    @Bean
    public Step transactionSummaryStep(JobRepository repository, PlatformTransactionManager transactionManager,
                                       JdbcTemplate jdbcTemplate) {
        return new StepBuilder("transactionSummaryStep", repository)
                .tasklet((contribution, context) -> {
                    jdbcTemplate.update("""
                            INSERT INTO daily_transaction_summary
                                (business_date, total_transactions, total_credits, total_debits, anomaly_count, net_amount)
                            SELECT transaction_date,
                                   COUNT(*),
                                   COUNT(*) FILTER (WHERE transaction_type='credito'),
                                   COUNT(*) FILTER (WHERE transaction_type='debito'),
                                   COUNT(*) FILTER (WHERE anomaly),
                                   COALESCE(SUM(CASE WHEN transaction_type='credito' THEN amount ELSE -amount END), 0)
                              FROM processed_transactions
                             GROUP BY transaction_date
                            ON CONFLICT (business_date) DO UPDATE SET
                                total_transactions=EXCLUDED.total_transactions,
                                total_credits=EXCLUDED.total_credits,
                                total_debits=EXCLUDED.total_debits,
                                anomaly_count=EXCLUDED.anomaly_count,
                                net_amount=EXCLUDED.net_amount
                            """);
                    return org.springframework.batch.infrastructure.repeat.RepeatStatus.FINISHED;
                }, transactionManager).build();
    }

    @Bean
    public Job dailyTransactionJob(JobRepository repository,
                                   @Qualifier("transactionPrepareStep") Step prepare,
                                   @Qualifier("transactionManagerStep") Step manager,
                                   @Qualifier("transactionSummaryStep") Step summary,
                                   JobRunAuditListener listener) {
        return new JobBuilder("dailyTransactionJob", repository)
                .listener(listener)
                .start(prepare)
                .next(manager)
                .next(summary)
                .build();
    }
}
