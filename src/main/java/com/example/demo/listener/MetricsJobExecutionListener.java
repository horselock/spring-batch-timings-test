package com.example.demo.listener;

import com.example.demo.metrics.BatchMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobExecutionListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class MetricsJobExecutionListener implements JobExecutionListener {

    private final BatchMetricsService metricsService;

    @Override
    public void beforeJob(JobExecution jobExecution) {
        String jobName = jobExecution.getJobInstance().getJobName();
        metricsService.startJob(jobName);
        log.info("Job '{}' starting execution", jobName);
    }

    @Override
    public void afterJob(JobExecution jobExecution) {
        String jobName = jobExecution.getJobInstance().getJobName();
        log.info("Job '{}' completed with status: {}", jobName, jobExecution.getStatus());
        metricsService.endJob(jobName);
    }
}
