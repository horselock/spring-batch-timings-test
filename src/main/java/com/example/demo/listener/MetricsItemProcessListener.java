package com.example.demo.listener;

import com.example.demo.metrics.BatchMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.ItemProcessListener;
import org.springframework.stereotype.Component;

import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class MetricsItemProcessListener implements ItemProcessListener<Map<String, Object>, Map<String, Object>> {

    private final BatchMetricsService metricsService;
    private final ThreadLocal<Long> startTime = new ThreadLocal<>();

    @Override
    public void beforeProcess(Map<String, Object> item) {
        startTime.set(System.nanoTime());
    }

    @Override
    public void afterProcess(Map<String, Object> item, Map<String, Object> result) {
        Long start = startTime.get();
        if (start != null) {
            long duration = System.nanoTime() - start;
            // We need job name - get it from step context
            try {
                org.springframework.batch.core.StepExecution stepExecution =
                    org.springframework.batch.core.scope.context.StepSynchronizationManager.getContext().getStepExecution();
                String jobName = stepExecution.getJobExecution().getJobInstance().getJobName();
                metricsService.recordRowProcessingTime(jobName, duration);
                metricsService.recordItemProcessed(jobName);
            } catch (Exception e) {
                log.trace("Could not get job context for metrics", e);
            }
            startTime.remove();
        }
    }

    @Override
    public void onProcessError(Map<String, Object> item, Exception e) {
        startTime.remove();
        log.error("Error processing item with {} columns", item != null ? item.size() : 0, e);
    }
}
