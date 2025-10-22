package com.example.demo.reader;

import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.batch.item.ItemReader;
import org.springframework.batch.item.ItemStream;
import org.springframework.batch.item.ItemStreamException;

import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
public class LimitedItemReader<T> implements ItemReader<T>, ItemStream {

    private final ItemReader<T> delegate;
    private final int maxItems;
    private final AtomicInteger readCount = new AtomicInteger(0);

    public LimitedItemReader(ItemReader<T> delegate, int maxItems) {
        this.delegate = delegate;
        this.maxItems = maxItems;
        log.info("LimitedItemReader initialized with max items: {}", maxItems);
    }

    @Override
    public T read() throws Exception {
        // Atomically reserve a slot before reading to avoid race conditions in multithreaded scenarios
        if (maxItems > 0) {
            int currentCount = readCount.getAndIncrement();
            if (currentCount >= maxItems) {
                log.debug("Reached max items limit: {}", maxItems);
                return null; // Signal end of data
            }
        }

        T item = delegate.read();

        // If we reserved a slot but got no item, release the slot
        if (item == null && maxItems > 0) {
            readCount.decrementAndGet();
        }

        return item;
    }

    @Override
    public void open(ExecutionContext executionContext) throws ItemStreamException {
        log.info("LimitedItemReader.open() called, delegate is ItemStream: {}", (delegate instanceof ItemStream));
        if (delegate instanceof ItemStream) {
            log.info("Calling delegate.open()");
            ((ItemStream) delegate).open(executionContext);
        }
    }

    @Override
    public void update(ExecutionContext executionContext) throws ItemStreamException {
        if (delegate instanceof ItemStream) {
            ((ItemStream) delegate).update(executionContext);
        }
    }

    @Override
    public void close() throws ItemStreamException {
        if (delegate instanceof ItemStream) {
            ((ItemStream) delegate).close();
        }
    }
}
