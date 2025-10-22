package com.example.demo.config;

import com.example.demo.listener.MetricsChunkListener;
import com.example.demo.listener.MetricsItemReadListener;
import com.example.demo.listener.MetricsJobExecutionListener;
import com.example.demo.metrics.BatchMetricsService;
import com.example.demo.model.SampleRecord;
import com.example.demo.processor.SampleItemProcessor;
import com.example.demo.provider.SqlQueryProvider;
import com.example.demo.reader.LimitedItemReader;
import com.example.demo.reader.MetricsJdbcPagingItemReader;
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
import org.springframework.batch.item.database.JdbcPagingItemReader;
import org.springframework.batch.item.database.Order;
import org.springframework.batch.item.database.support.OraclePagingQueryProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.ColumnMapRowMapper;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.util.HashMap;
import java.util.Map;

@Slf4j
@Configuration
@RequiredArgsConstructor
public class PagingJobConfig {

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
    private final BatchMetricsService metricsService;
    private final SqlQueryProvider sqlQueryProvider;

    @Bean
    @StepScope
    public JdbcPagingItemReader<Map<String, Object>> pagingItemReader(
            @Value("#{jobParameters['pageSize'] ?: 10}") Integer pageSize) {

        log.info("Initializing JdbcPagingItemReader with page size: {}", pageSize);

        return createPagingItemReader(pageSize);
    }

    public MetricsJdbcPagingItemReader<Map<String, Object>> createPagingItemReader(Integer pageSize) {
        OraclePagingQueryProvider queryProvider = new OraclePagingQueryProvider();
        queryProvider.setSelectClause(sqlQueryProvider.getSampleDataSelect());
        queryProvider.setFromClause(sqlQueryProvider.getSampleDataFrom());

        Map<String, Order> sortKeys = new HashMap<>();
        sortKeys.put("id", Order.ASCENDING);
        queryProvider.setSortKeys(sortKeys);

        MetricsJdbcPagingItemReader<Map<String, Object>> reader = new MetricsJdbcPagingItemReader<>(metricsService);
        reader.setDataSource(dataSource);
        reader.setQueryProvider(queryProvider);
        reader.setPageSize(pageSize);
        reader.setRowMapper(new ColumnMapRowMapper());
        reader.setSaveState(false);

        try {
            reader.afterPropertiesSet();
        } catch (Exception e) {
            throw new RuntimeException("Failed to initialize MetricsJdbcPagingItemReader", e);
        }

        return reader;
    }

    @Bean
    @StepScope
    public LimitedItemReader<Map<String, Object>> limitedPagingReader(
            @Value("#{jobParameters['maxRows'] ?: 0}") Integer maxRows,
            @Value("#{jobParameters['pageSize'] ?: 10}") Integer pageSize) {

        MetricsJdbcPagingItemReader<Map<String, Object>> baseReader = createPagingItemReader(pageSize);

        // Wrap with limit - page tracking is built into MetricsJdbcPagingItemReader now!
        return new LimitedItemReader<>(baseReader, maxRows > 0 ? maxRows : Integer.MAX_VALUE);
    }

    @Bean
    public Step pagingStep(@Value("${batch.chunk.size:10}") int chunkSize) {
        log.info("Configuring paging step with chunk size: {}", chunkSize);

        return new StepBuilder("pagingStep", jobRepository)
                .<Map<String, Object>, Map<String, Object>>chunk(chunkSize, transactionManager)
                .reader(limitedPagingReader(null, null))
                .processor(processor)
                .writer(writer)
                .listener(itemReadListener)
                .listener((org.springframework.batch.core.ItemProcessListener) itemProcessListener)
                .listener(chunkListener)
                .build();
    }

    @Bean
    public Job pagingJob() {
        return new JobBuilder("pagingJob", jobRepository)
                .listener(jobListener)
                .start(pagingStep(10))
                .build();
    }
}
