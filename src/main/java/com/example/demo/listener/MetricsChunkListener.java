package com.example.demo.listener;

import com.example.demo.metrics.BatchMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.ChunkListener;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class MetricsChunkListener implements ChunkListener {

    private final BatchMetricsService metricsService;
    private int chunkNumber = 0;
    private int itemsInChunk = 0;
    private long previousWriteCount = 0;

    @Override
    public void beforeChunk(ChunkContext context) {
        chunkNumber++;
        itemsInChunk = 0;

        String jobName = context.getStepContext().getJobName();
        metricsService.startChunk(jobName, chunkNumber);
        log.debug(">>> Starting chunk #{}", chunkNumber);
    }

    @Override
    public void afterChunk(ChunkContext context) {
        String jobName = context.getStepContext().getJobName();

        // Calculate items in this chunk by comparing write counts
        long currentWriteCount = context.getStepContext().getStepExecution().getWriteCount();
        itemsInChunk = (int) (currentWriteCount - previousWriteCount);
        previousWriteCount = currentWriteCount;

        metricsService.endChunk(jobName, chunkNumber, itemsInChunk);
        log.debug("<<< Completed chunk #{}", chunkNumber);
    }

    @Override
    public void afterChunkError(ChunkContext context) {
        log.error("Error in chunk #{}", chunkNumber);
    }

    public void reset() {
        chunkNumber = 0;
        itemsInChunk = 0;
        previousWriteCount = 0;
    }
}
