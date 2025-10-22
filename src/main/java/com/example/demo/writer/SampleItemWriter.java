package com.example.demo.writer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemWriter;
import org.springframework.stereotype.Component;

import java.util.Map;

@Slf4j
@Component
@RequiredArgsConstructor
public class SampleItemWriter implements ItemWriter<Map<String, Object>> {

    private int chunkCounter = 0;

    @Override
    public void write(Chunk<? extends Map<String, Object>> chunk) throws Exception {
        chunkCounter++;
        log.debug("Writing chunk #{} with {} items", chunkCounter, chunk.size());

        for (Map<String, Object> record : chunk) {
            // Access columns: record.get("COLUMN_NAME")
            log.trace("Writing record with {} columns", record.size());
        }

        log.debug("Chunk #{} written successfully", chunkCounter);
    }
}
