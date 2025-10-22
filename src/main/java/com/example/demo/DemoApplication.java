package com.example.demo;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobParameters;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@Slf4j
@SpringBootApplication
public class DemoApplication {

	public static void main(String[] args) {
		SpringApplication.run(DemoApplication.class, args);
	}

	@Bean
	public CommandLineRunner runBatchJob(
			JobLauncher jobLauncher,
			@Qualifier("pagingJob") Job pagingJob,
			@Qualifier("cursorJob") Job cursorJob,
			@Qualifier("multiThreadPagingJob") Job multiThreadPagingJob) {

		return args -> {
			if (args.length == 0) {
				log.error("\n" + "=".repeat(80));
				log.error("ERROR: No job specified!");
				log.error("=".repeat(80));
				log.error("Usage: java -jar demo.jar [job-name] [options]");
				log.error("\nAvailable jobs:");
				log.error("  paging           - JdbcPagingItemReader (Oracle-style pagination)");
				log.error("  cursor           - JdbcCursorItemReader (cursor-based)");
				log.error("  multithread      - Multithreaded JdbcPagingItemReader");
				log.error("\nOptions (all optional):");
				log.error("  pageSize=N          - Page size for paging readers (default: 10)");
				log.error("  fetchSize=N         - Fetch size for cursor reader (default: 10)");
				log.error("  maxRows=N           - Maximum records to process (default: unlimited)");
				log.error("  threadPoolSize=N    - Thread pool size for multithread (default: 4)");
				log.error("\nNote: Chunk size is set in application.properties (batch.chunk.size)");
				log.error("\nExamples:");
				log.error("  mvn spring-boot:run -Dspring-boot.run.arguments=\"paging pageSize=20\"");
				log.error("  mvn spring-boot:run -Dspring-boot.run.arguments=\"cursor fetchSize=15 maxRows=25\"");
				log.error("  mvn spring-boot:run -Dspring-boot.run.arguments=\"multithread pageSize=25 threadPoolSize=8\"");
				log.error("  mvn spring-boot:run -Dspring-boot.run.arguments=\"paging maxRows=20\"");
				log.error("=".repeat(80) + "\n");
				return;
			}

			String jobType = args[0].toLowerCase();
			JobParametersBuilder paramsBuilder = new JobParametersBuilder();
			paramsBuilder.addLong("timestamp", System.currentTimeMillis());

			// Parse additional arguments
			for (int i = 1; i < args.length; i++) {
				String[] keyValue = args[i].split("=");
				if (keyValue.length == 2) {
					String key = keyValue[0];
					String value = keyValue[1];

					if (key.equals("pageSize") || key.equals("fetchSize") ||
					    key.equals("maxRows") || key.equals("threadPoolSize")) {
						paramsBuilder.addLong(key, Long.parseLong(value));
						log.info("Setting {}: {}", key, value);
					}
				}
			}

			JobParameters jobParameters = paramsBuilder.toJobParameters();
			Job jobToRun = null;

			switch (jobType) {
				case "paging":
					jobToRun = pagingJob;
					log.info("Running JdbcPagingItemReader job...");
					break;
				case "cursor":
					jobToRun = cursorJob;
					log.info("Running JdbcCursorItemReader job...");
					break;
				case "multithread":
					jobToRun = multiThreadPagingJob;
					log.info("Running Multithreaded JdbcPagingItemReader job...");
					break;
				default:
					log.error("Unknown job type: {}", jobType);
					log.error("Valid options: paging, cursor, multithread");
					return;
			}

			jobLauncher.run(jobToRun, jobParameters);
		};
	}
}
