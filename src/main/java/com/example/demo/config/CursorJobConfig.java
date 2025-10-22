package com.example.demo.config;

import com.example.demo.listener.MetricsChunkListener;
import com.example.demo.listener.MetricsItemReadListener;
import com.example.demo.listener.MetricsJobExecutionListener;
import com.example.demo.model.SampleRecord;
import com.example.demo.processor.SampleItemProcessor;
import com.example.demo.provider.SqlQueryProvider;
import com.example.demo.reader.LimitedItemReader;
import com.example.demo.writer.SampleItemWriter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.ItemReader;
import org.springframework.batch.item.database.JdbcCursorItemReader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.ColumnMapRowMapper;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.util.Map;

@Slf4j
@Configuration
@RequiredArgsConstructor
public class CursorJobConfig {

    private final JobRepository jobRepository;
    private final PlatformTransactionManager transactionManager;
    @Qualifier("oracleDataSource")
    private final DataSource dataSource;
    private final SampleItemProcessor processor;
    private final SampleItemWriter writer;
    private final MetricsJobExecutionListener jobListener;
    private final MetricsItemReadListener itemReadListener;
    private final MetricsChunkListener chunkListener;
    private final com.example.demo.listener.MetricsItemProcessListener itemProcessListener;
    private final SqlQueryProvider sqlQueryProvider;

    @Bean
    @StepScope
    public JdbcCursorItemReader<Map<String, Object>> cursorItemReader(
            @Value("#{jobParameters['fetchSize'] ?: 10}") Integer fetchSize) {

        log.info("Initializing JdbcCursorItemReader with fetch size: {}", fetchSize);

        return createCursorItemReader(fetchSize);
    }

    public JdbcCursorItemReader<Map<String, Object>> createCursorItemReader(Integer fetchSize) {
        JdbcCursorItemReader<Map<String, Object>> reader = new JdbcCursorItemReader<>();
        reader.setDataSource(dataSource);
        reader.setSql(sqlQueryProvider.getSampleDataCursorQuery());
        reader.setRowMapper(new ColumnMapRowMapper());
        reader.setFetchSize(fetchSize);
        reader.setSaveState(false);

        try {
            reader.afterPropertiesSet();
        } catch (Exception e) {
            throw new RuntimeException("Failed to initialize JdbcCursorItemReader", e);
        }

        return reader;
    }

    @Bean
    @StepScope
    public LimitedItemReader<Map<String, Object>> limitedCursorReader(
            @Value("#{jobParameters['maxRows'] ?: 0}") Integer maxRows,
            @Value("#{jobParameters['fetchSize'] ?: 10}") Integer fetchSize) {

        JdbcCursorItemReader<Map<String, Object>> baseReader = createCursorItemReader(fetchSize);
        return new LimitedItemReader<>(baseReader, maxRows > 0 ? maxRows : Integer.MAX_VALUE);
    }

    @Bean
    public Step cursorStep(@Value("${batch.chunk.size:10}") int chunkSize) {
        log.info("Configuring cursor step with chunk size: {}", chunkSize);

        return new StepBuilder("cursorStep", jobRepository)
                .<Map<String, Object>, Map<String, Object>>chunk(chunkSize, transactionManager)
                .reader(limitedCursorReader(null, null))
                .processor(processor)
                .writer(writer)
                .listener(itemReadListener)
                .listener(itemProcessListener)
                .listener(chunkListener)
                .build();
    }

    @Bean
    public Job cursorJob() {
        return new JobBuilder("cursorJob", jobRepository)
                .listener(jobListener)
                .start(cursorStep(10))
                .build();
    }
}
