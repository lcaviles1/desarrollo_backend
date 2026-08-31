package cl.duoc.banco.batch.job;

import cl.duoc.banco.batch.config.BatchApplicationProperties;
import cl.duoc.banco.batch.domain.InterestInput;
import cl.duoc.banco.batch.domain.InterestResult;
import cl.duoc.banco.batch.listener.JobRunAuditListener;
import cl.duoc.banco.batch.listener.RejectedRecordSkipListener;
import cl.duoc.banco.batch.listener.RetryLoggingListener;
import cl.duoc.banco.batch.partition.LineRangePartitioner;
import cl.duoc.banco.batch.policy.BusinessDataSkipPolicy;
import cl.duoc.banco.batch.policy.RetryBackoffFactory;
import cl.duoc.banco.batch.processor.InterestProcessor;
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
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.batch.infrastructure.item.ItemWriter;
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
public class MonthlyInterestJobConfig {

    @Bean
    public Partitioner interestPartitioner(BatchApplicationProperties properties, ResourceLoader loader) {
        return new LineRangePartitioner(loader.getResource(properties.getInput().getInterests()));
    }

    @Bean
    @StepScope
    public FlatFileItemReader<InterestInput> interestReader(
            BatchApplicationProperties properties, ResourceLoader loader,
            @Value("#{stepExecutionContext['startIndex']}") Long startIndex,
            @Value("#{stepExecutionContext['itemCount']}") Long itemCount,
            @Value("#{stepExecutionContext['partitionNumber']}") Integer partitionNumber) {
        Resource resource = loader.getResource(properties.getInput().getInterests());
        DelimitedLineTokenizer tokenizer = new DelimitedLineTokenizer(",");
        tokenizer.setNames("cuenta_id", "nombre", "saldo", "edad", "tipo");
        return new FlatFileItemReaderBuilder<InterestInput>()
                .name("interestReader-partition-" + partitionNumber)
                .resource(resource).encoding("UTF-8").strict(true)
                .linesToSkip(Math.toIntExact(startIndex + 1)).maxItemCount(Math.toIntExact(itemCount))
                .lineMapper((line, lineNumber) -> {
                    var fields = tokenizer.tokenize(line);
                    return new InterestInput(fields.readString("cuenta_id"), fields.readString("nombre"),
                            fields.readString("saldo"), fields.readString("edad"), fields.readString("tipo"), lineNumber);
                })
                .build();
    }

    @Bean
    public ItemWriter<InterestResult> interestWriter(DataSource dataSource) {
        JdbcBatchItemWriter<InterestResult> delegate = new JdbcBatchItemWriterBuilder<InterestResult>()
                .dataSource(dataSource)
                .sql("""
                        INSERT INTO account_interest_results
                            (account_id, account_holder, original_balance, age, account_type,
                             monthly_rate, interest_amount, final_balance, source_line, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                        ON CONFLICT (account_id) DO UPDATE SET
                            account_holder=EXCLUDED.account_holder,
                            original_balance=EXCLUDED.original_balance,
                            age=EXCLUDED.age,
                            account_type=EXCLUDED.account_type,
                            monthly_rate=EXCLUDED.monthly_rate,
                            interest_amount=EXCLUDED.interest_amount,
                            final_balance=EXCLUDED.final_balance,
                            source_line=EXCLUDED.source_line,
                            updated_at=CURRENT_TIMESTAMP
                        WHERE account_interest_results.source_line <= EXCLUDED.source_line
                        """)
                .itemPreparedStatementSetter((item, statement) -> {
                    statement.setLong(1, item.accountId());
                    statement.setString(2, item.name());
                    statement.setBigDecimal(3, item.originalBalance());
                    statement.setInt(4, item.age());
                    statement.setString(5, item.accountType());
                    statement.setBigDecimal(6, item.monthlyRate());
                    statement.setBigDecimal(7, item.interestAmount());
                    statement.setBigDecimal(8, item.finalBalance());
                    statement.setInt(9, item.sourceLine());
                }).assertUpdates(false).build();
        return chunk -> {
            var ordered = chunk.getItems().stream()
                    .sorted(java.util.Comparator.comparingLong(InterestResult::accountId))
                    .toList();
            delegate.write(new Chunk<>(ordered));
        };
    }

    @Bean
    public Step interestPrepareStep(JobRepository repository, PlatformTransactionManager transactionManager,
                                    JdbcTemplate jdbcTemplate) {
        return new StepBuilder("interestPrepareStep", repository)
                .tasklet((contribution, context) -> {
                    jdbcTemplate.update("DELETE FROM account_interest_results");
                    return org.springframework.batch.infrastructure.repeat.RepeatStatus.FINISHED;
                }, transactionManager).build();
    }

    @Bean
    public Step interestWorkerStep(JobRepository repository, PlatformTransactionManager transactionManager,
                                   FlatFileItemReader<InterestInput> interestReader,
                                   InterestProcessor processor, ItemWriter<InterestResult> interestWriter,
                                   BatchApplicationProperties properties,
                                   RejectedRecordSkipListener skipListener, RetryLoggingListener retryListener) {
        return new StepBuilder("interestWorkerStep", repository)
                .<InterestInput, InterestResult>chunk(
                        new SimpleCompletionPolicy(properties.getTuning().getChunkSize()), transactionManager)
                .reader(interestReader).processor(processor).writer(interestWriter)
                .faultTolerant()
                .skipPolicy(new BusinessDataSkipPolicy(properties.getTuning().getSkipLimit()))
                .retry(TransientDataAccessException.class)
                .retryLimit(properties.getTuning().getRetryLimit())
                .backOffPolicy(RetryBackoffFactory.from(properties))
                .listener(skipListener).listener(retryListener)
                .build();
    }

    @Bean
    public Step interestManagerStep(JobRepository repository,
                                    @Qualifier("interestWorkerStep") Step worker,
                                    @Qualifier("interestPartitioner") Partitioner partitioner,
                                    @Qualifier("partitionTaskExecutor") TaskExecutor executor,
                                    BatchApplicationProperties properties) {
        return new StepBuilder("interestManagerStep", repository)
                .partitioner(worker.getName(), partitioner).step(worker)
                .gridSize(properties.getTuning().getGridSize()).taskExecutor(executor).build();
    }

    @Bean
    public Job monthlyInterestJob(JobRepository repository,
                                  @Qualifier("interestPrepareStep") Step prepare,
                                  @Qualifier("interestManagerStep") Step manager,
                                  JobRunAuditListener listener) {
        return new JobBuilder("monthlyInterestJob", repository)
                .listener(listener).start(prepare).next(manager).build();
    }
}
