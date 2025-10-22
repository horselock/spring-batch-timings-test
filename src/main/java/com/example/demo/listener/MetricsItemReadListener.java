package com.example.demo.listener;

import com.example.demo.metrics.BatchMetricsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.ItemReadListener;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@Component
@RequiredArgsConstructor
public class MetricsItemReadListener implements ItemReadListener<Map<String, Object>> {

    private final BatchMetricsService metricsService;
    private final AtomicInteger readCount = new AtomicInteger(0);

    @Override
    public void beforeRead() {
        // Called before each read
    }

    @Override
    public void afterRead(Map<String, Object> item) {
        int count = readCount.incrementAndGet();
        log.trace("Read item #{} with {} columns", count, item.size());
    }

    @Override
    public void onReadError(Exception ex) {
        log.error("Error reading item", ex);
    }

    public void reset() {
        readCount.set(0);
    }
}
