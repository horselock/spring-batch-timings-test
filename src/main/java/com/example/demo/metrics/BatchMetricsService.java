package com.example.demo.metrics;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

@Slf4j
@Service
public class BatchMetricsService {

    private final ConcurrentHashMap<String, JobMetrics> jobMetricsMap = new ConcurrentHashMap<>();

    public void startJob(String jobName) {
        JobMetrics metrics = new JobMetrics(jobName);
        jobMetricsMap.put(jobName, metrics);
        log.info("=== STARTED JOB: {} at {} ===", jobName, metrics.getStartTime());
    }

    public void recordPageStart(String jobName, int pageNumber) {
        JobMetrics metrics = jobMetricsMap.get(jobName);
        if (metrics != null) {
            metrics.startPage(pageNumber);
        }
    }

    public void recordPageEnd(String jobName, int pageNumber, int recordsInPage) {
        JobMetrics metrics = jobMetricsMap.get(jobName);
        if (metrics != null) {
            long duration = metrics.endPage(pageNumber, recordsInPage);
            log.info(">>> PAGE {} completed: {} records in {}ms", pageNumber, recordsInPage, duration);
        }
    }

    public void recordItemProcessed(String jobName) {
        JobMetrics metrics = jobMetricsMap.get(jobName);
        if (metrics != null) {
            metrics.incrementProcessedCount();
        }
    }

    public void recordRowProcessingTime(String jobName, long durationNanos) {
        JobMetrics metrics = jobMetricsMap.get(jobName);
        if (metrics != null) {
            metrics.addRowProcessingTime(durationNanos);
        }
    }

    public void startChunk(String jobName, int chunkNumber) {
        JobMetrics metrics = jobMetricsMap.get(jobName);
        if (metrics != null) {
            metrics.startChunk(chunkNumber);
        }
    }

    public void endChunk(String jobName, int chunkNumber, int itemsInChunk) {
        JobMetrics metrics = jobMetricsMap.get(jobName);
        if (metrics != null) {
            long duration = metrics.endChunk(chunkNumber, itemsInChunk);
            log.debug("--- CHUNK {} completed: {} items in {}ms ---", chunkNumber, itemsInChunk, duration);
        }
    }

    public void endJob(String jobName) {
        JobMetrics metrics = jobMetricsMap.get(jobName);
        if (metrics != null) {
            metrics.endJob();
            printReport(metrics);
        }
    }

    public void printReport(JobMetrics metrics) {
        log.info("\n" + "=".repeat(80));
        log.info("BATCH JOB METRICS REPORT: {}", metrics.getJobName());
        log.info("=".repeat(80));
        log.info("Start Time:          {}", metrics.getStartTime());
        log.info("End Time:            {}", metrics.getEndTime());
        log.info("Total Duration:      {}ms ({} seconds)",
                 metrics.getTotalDuration(), metrics.getTotalDuration() / 1000.0);
        log.info("Total Records:       {}", metrics.getProcessedCount());
        log.info("Total Pages:         {}", metrics.getPageMetrics().size());
        log.info("Total Chunks:        {}", metrics.getChunkMetrics().size());

        // Check alignment
        int pageCount = metrics.getPageMetrics().size();
        int chunkCount = metrics.getChunkMetrics().size();
        if (pageCount > 0 && chunkCount > 0) {
            if (pageCount == chunkCount) {
                log.info("Alignment:           ✓ Pages match chunks (optimal)");
            } else {
                log.info("Alignment:           ⚠ Pages ({}) != Chunks ({}) - consider adjusting pageSize/chunkSize",
                        pageCount, chunkCount);
            }
        }

        // Row processing percentiles
        if (!metrics.getRowProcessingTimes().isEmpty()) {
            log.info("\n--- ROW PROCESSING TIME PERCENTILES ---");
            List<Long> sortedTimes = new ArrayList<>(metrics.getRowProcessingTimes());
            Collections.sort(sortedTimes);

            double p50 = calculatePercentile(sortedTimes, 50);
            double p90 = calculatePercentile(sortedTimes, 90);
            double p99 = calculatePercentile(sortedTimes, 99);
            double p9999 = calculatePercentile(sortedTimes, 99.99);

            log.info(String.format("P50  (median):    %.3fms", p50 / 1_000_000.0));
            log.info(String.format("P90:              %.3fms", p90 / 1_000_000.0));
            log.info(String.format("P99:              %.3fms", p99 / 1_000_000.0));
            log.info(String.format("P99.99:           %.3fms", p9999 / 1_000_000.0));
            log.info(String.format("Min:              %.3fms", sortedTimes.get(0) / 1_000_000.0));
            log.info(String.format("Max:              %.3fms", sortedTimes.get(sortedTimes.size() - 1) / 1_000_000.0));
        }

        // Page metrics with percentiles
        if (!metrics.getPageMetrics().isEmpty()) {
            log.info("\n--- PAGE METRICS ---");
            List<Long> pageDurations = new ArrayList<>();
            for (PageMetric page : metrics.getPageMetrics()) {
                log.debug("Page {}: {} records, {}ms",
                         page.getPageNumber(), page.getRecordCount(), page.getDuration());
                pageDurations.add(page.getDuration());
            }

            Collections.sort(pageDurations);
            double pageP50 = calculatePercentile(pageDurations, 50);
            double pageP90 = calculatePercentile(pageDurations, 90);
            double pageP99 = calculatePercentile(pageDurations, 99);
            double pageP9999 = calculatePercentile(pageDurations, 99.99);

            log.info(String.format("Page Duration P50:    %.2fms", pageP50));
            log.info(String.format("Page Duration P90:    %.2fms", pageP90));
            log.info(String.format("Page Duration P99:    %.2fms", pageP99));
            log.info(String.format("Page Duration P99.99: %.2fms", pageP9999));

            if (metrics.getProcessedCount() > 0) {
                double throughput = metrics.getProcessedCount() / (metrics.getTotalDuration() / 1000.0);
                log.info(String.format("\nThroughput: %.2f records/second", throughput));
            }
        }

        // Chunk metrics with percentiles (filter out empty chunks)
        if (!metrics.getChunkMetrics().isEmpty()) {
            log.info("\n--- CHUNK METRICS ---");
            List<Long> chunkDurations = new ArrayList<>();
            int nonEmptyChunks = 0;
            for (ChunkMetric chunk : metrics.getChunkMetrics()) {
                if (chunk.getItemCount() > 0) {
                    log.debug("Chunk {}: {} items, {}ms",
                             chunk.getChunkNumber(), chunk.getItemCount(), chunk.getDuration());
                    chunkDurations.add(chunk.getDuration());
                    nonEmptyChunks++;
                }
            }

            if (!chunkDurations.isEmpty()) {
                Collections.sort(chunkDurations);
                double chunkP50 = calculatePercentile(chunkDurations, 50);
                double chunkP90 = calculatePercentile(chunkDurations, 90);
                double chunkP99 = calculatePercentile(chunkDurations, 99);
                double chunkP9999 = calculatePercentile(chunkDurations, 99.99);

                log.info(String.format("Non-empty Chunks:     %d", nonEmptyChunks));
                log.info(String.format("Chunk Duration P50:    %.2fms", chunkP50));
                log.info(String.format("Chunk Duration P90:    %.2fms", chunkP90));
                log.info(String.format("Chunk Duration P99:    %.2fms", chunkP99));
                log.info(String.format("Chunk Duration P99.99: %.2fms", chunkP9999));
            }
        }

        log.info("=".repeat(80) + "\n");
    }

    private double calculatePercentile(List<Long> sortedValues, double percentile) {
        if (sortedValues.isEmpty()) return 0.0;
        if (sortedValues.size() == 1) return sortedValues.get(0);

        // Nearest rank method - returns actual observed value, no interpolation
        int index = (int) Math.ceil((percentile / 100.0) * sortedValues.size()) - 1;
        index = Math.max(0, Math.min(index, sortedValues.size() - 1));
        return sortedValues.get(index);
    }

    public JobMetrics getMetrics(String jobName) {
        return jobMetricsMap.get(jobName);
    }

    public static class JobMetrics {
        private final String jobName;
        private final LocalDateTime startTime;
        private LocalDateTime endTime;
        private final AtomicInteger processedCount = new AtomicInteger(0);
        private final List<PageMetric> pageMetrics = new ArrayList<>();
        private final ConcurrentHashMap<Integer, Long> pageStartTimes = new ConcurrentHashMap<>();
        private final List<ChunkMetric> chunkMetrics = new ArrayList<>();
        private final ConcurrentHashMap<Integer, Long> chunkStartTimes = new ConcurrentHashMap<>();
        private final List<Long> rowProcessingTimes = new CopyOnWriteArrayList<>();

        public JobMetrics(String jobName) {
            this.jobName = jobName;
            this.startTime = LocalDateTime.now();
        }

        public void startPage(int pageNumber) {
            pageStartTimes.put(pageNumber, System.currentTimeMillis());
        }

        public long endPage(int pageNumber, int recordCount) {
            Long startTime = pageStartTimes.remove(pageNumber);
            if (startTime != null) {
                long duration = System.currentTimeMillis() - startTime;
                pageMetrics.add(new PageMetric(pageNumber, recordCount, duration));
                return duration;
            }
            return 0;
        }

        public void startChunk(int chunkNumber) {
            chunkStartTimes.put(chunkNumber, System.currentTimeMillis());
        }

        public long endChunk(int chunkNumber, int itemCount) {
            Long startTime = chunkStartTimes.remove(chunkNumber);
            if (startTime != null) {
                long duration = System.currentTimeMillis() - startTime;
                chunkMetrics.add(new ChunkMetric(chunkNumber, itemCount, duration));
                return duration;
            }
            return 0;
        }

        public void incrementProcessedCount() {
            processedCount.incrementAndGet();
        }

        public void addRowProcessingTime(long durationNanos) {
            rowProcessingTimes.add(durationNanos);
        }

        public void endJob() {
            this.endTime = LocalDateTime.now();
        }

        public long getTotalDuration() {
            if (endTime != null) {
                return Duration.between(startTime, endTime).toMillis();
            }
            return Duration.between(startTime, LocalDateTime.now()).toMillis();
        }

        // Getters
        public String getJobName() { return jobName; }
        public LocalDateTime getStartTime() { return startTime; }
        public LocalDateTime getEndTime() { return endTime; }
        public int getProcessedCount() { return processedCount.get(); }
        public List<PageMetric> getPageMetrics() { return pageMetrics; }
        public List<ChunkMetric> getChunkMetrics() { return chunkMetrics; }
        public List<Long> getRowProcessingTimes() { return rowProcessingTimes; }
    }

    public static class PageMetric {
        private final int pageNumber;
        private final int recordCount;
        private final long duration;

        public PageMetric(int pageNumber, int recordCount, long duration) {
            this.pageNumber = pageNumber;
            this.recordCount = recordCount;
            this.duration = duration;
        }

        public int getPageNumber() { return pageNumber; }
        public int getRecordCount() { return recordCount; }
        public long getDuration() { return duration; }
    }

    public static class ChunkMetric {
        private final int chunkNumber;
        private final int itemCount;
        private final long duration;

        public ChunkMetric(int chunkNumber, int itemCount, long duration) {
            this.chunkNumber = chunkNumber;
            this.itemCount = itemCount;
            this.duration = duration;
        }

        public int getChunkNumber() { return chunkNumber; }
        public int getItemCount() { return itemCount; }
        public long getDuration() { return duration; }
    }
}
