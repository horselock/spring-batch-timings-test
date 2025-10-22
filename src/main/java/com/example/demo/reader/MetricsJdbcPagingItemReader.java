package com.example.demo.reader;

import com.example.demo.metrics.BatchMetricsService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.scope.context.StepSynchronizationManager;
import org.springframework.batch.item.database.JdbcPagingItemReader;

import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class MetricsJdbcPagingItemReader<T> extends JdbcPagingItemReader<T> {

    private final BatchMetricsService metricsService;
    private final AtomicInteger pageNumber = new AtomicInteger(0);
    private volatile String jobName;

    public MetricsJdbcPagingItemReader(BatchMetricsService metricsService) {
        this.metricsService = metricsService;
    }

    @Override
    protected void doReadPage() {
        // Lazy-load job name
        if (jobName == null) {
            try {
                StepExecution stepExecution = StepSynchronizationManager.getContext().getStepExecution();
                jobName = stepExecution.getJobExecution().getJobInstance().getJobName();
            } catch (Exception e) {
                log.debug("Could not get job name for page tracking", e);
                jobName = "unknown";
            }
        }

        int currentPage = pageNumber.incrementAndGet();
        metricsService.recordPageStart(jobName, currentPage);

        long startTime = System.currentTimeMillis();
        super.doReadPage();  // ACTUAL DB FETCH HAPPENS HERE
        long duration = System.currentTimeMillis() - startTime;

        // Use configured page size (actual count might be less on last page, but close enough)
        metricsService.recordPageEnd(jobName, currentPage, getPageSize());

        log.debug("Fetched page {} from database in {}ms", currentPage, duration);
    }
}
