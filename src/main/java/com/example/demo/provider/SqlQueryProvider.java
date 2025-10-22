package com.example.demo.provider;

import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;
import org.springframework.util.FileCopyUtils;

import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

@Slf4j
@Component
public class SqlQueryProvider {

    public String loadQuery(String resourcePath) {
        try {
            ClassPathResource resource = new ClassPathResource(resourcePath);
            String sql = FileCopyUtils.copyToString(
                new InputStreamReader(resource.getInputStream(), StandardCharsets.UTF_8)
            ).trim();

            log.debug("Loaded SQL from {}: {}", resourcePath, sql);
            return sql;
        } catch (IOException e) {
            log.error("Failed to load SQL from: {}", resourcePath, e);
            throw new RuntimeException("Failed to load SQL query from " + resourcePath, e);
        }
    }

    public String getSampleDataSelect() {
        return loadQuery("sql/sample-data-select.sql");
    }

    public String getSampleDataFrom() {
        return loadQuery("sql/sample-data-from.sql");
    }

    public String getSampleDataCursorQuery() {
        return loadQuery("sql/sample-data-cursor.sql");
    }
}
