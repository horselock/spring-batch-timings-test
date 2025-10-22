package com.example.demo;

import com.example.demo.config.DataSourceConfig;
import com.example.demo.metrics.BatchMetricsService;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.test.context.SpringBatchTest;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.TestPropertySource;

import javax.sql.DataSource;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@SpringBatchTest
@TestPropertySource(locations = "classpath:application.properties")
class PagingJobIntegrationTest {

    @Autowired
    private JobLauncher jobLauncher;

    @Autowired
    @Qualifier("pagingJob")
    private Job pagingJob;

    @Autowired
    @Qualifier("oracleDataSource")
    private DataSource dataSource;

    @Autowired
    private BatchMetricsService metricsService;

    @Test
    void testPagingJobWithH2() throws Exception {
        // Verify test data exists
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM sample_data", Integer.class);
        assertEquals(20, count, "Test data should have 20 records");

        // Run the paging job
        JobParameters jobParameters = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .addLong("pageSize", 5L)
                .addLong("maxRows", 15L)
                .toJobParameters();

        JobExecution jobExecution = jobLauncher.run(pagingJob, jobParameters);

        // Verify job completed successfully
        assertEquals("COMPLETED", jobExecution.getExitStatus().getExitCode(),
                "Job should complete successfully");

        // Verify metrics were collected
        BatchMetricsService.JobMetrics metrics = metricsService.getMetrics("pagingJob");
        assertNotNull(metrics, "Metrics should be collected");
        assertEquals(15, metrics.getProcessedCount(), "Should process 15 records");
        assertEquals(3, metrics.getPageMetrics().size(), "Should have 3 pages (15 records / 5 per page)");
        assertTrue(metrics.getTotalDuration() > 0, "Should have positive duration");

        // Verify page metrics
        assertFalse(metrics.getPageMetrics().isEmpty(), "Should have page metrics");
        for (BatchMetricsService.PageMetric page : metrics.getPageMetrics()) {
            assertEquals(5, page.getRecordCount(), "Each page should have 5 records");
            assertTrue(page.getDuration() >= 0, "Page duration should be non-negative");
        }

        // Verify row processing metrics
        assertFalse(metrics.getRowProcessingTimes().isEmpty(), "Should have row processing times");
        assertEquals(15, metrics.getRowProcessingTimes().size(), "Should have timing for each processed row");
    }

    @Test
    void testPagingJobWithDifferentPageSize() throws Exception {
        // Test with larger page size
        JobParameters jobParameters = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .addLong("pageSize", 10L)
                .addLong("maxRows", 20L)
                .toJobParameters();

        JobExecution jobExecution = jobLauncher.run(pagingJob, jobParameters);

        assertEquals("COMPLETED", jobExecution.getExitStatus().getExitCode());

        BatchMetricsService.JobMetrics metrics = metricsService.getMetrics("pagingJob");
        assertNotNull(metrics);
        assertEquals(20, metrics.getProcessedCount(), "Should process all 20 records");
        assertEquals(2, metrics.getPageMetrics().size(), "Should have 2 pages (20 records / 10 per page)");
    }

    @Test
    void testPagingJobMetricsAccuracy() throws Exception {
        JobParameters jobParameters = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .addLong("pageSize", 5L)
                .addLong("maxRows", 10L)
                .toJobParameters();

        long startTime = System.currentTimeMillis();
        JobExecution jobExecution = jobLauncher.run(pagingJob, jobParameters);
        long endTime = System.currentTimeMillis();

        assertEquals("COMPLETED", jobExecution.getExitStatus().getExitCode());

        BatchMetricsService.JobMetrics metrics = metricsService.getMetrics("pagingJob");

        // Verify metrics are reasonable
        assertTrue(metrics.getTotalDuration() <= (endTime - startTime),
                "Metrics duration should not exceed actual execution time");

        // Verify throughput calculation
        if (metrics.getTotalDuration() > 0) {
            double throughput = metrics.getProcessedCount() / (metrics.getTotalDuration() / 1000.0);
            assertTrue(throughput > 0, "Throughput should be positive");
        }
    }
}
