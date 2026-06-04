package ru.miphi.core;

import lombok.Builder;
import lombok.Value;
import ru.miphi.policy.AbortPolicy;
import ru.miphi.policy.RejectedTaskHandler;

import java.util.concurrent.TimeUnit;

@Value
@Builder
public class ThreadPoolConfig {

    private static final int DEFAULT_CORE_POOL_SIZE = 2;
    private static final int DEFAULT_MAX_POOL_SIZE = 4;
    private static final long DEFAULT_KEEP_ALIVE_TIME = 5L;
    private static final int DEFAULT_QUEUE_SIZE = 4;
    private static final int DEFAULT_MIN_SPARE_THREADS = 1;

    int corePoolSize;
    int maxPoolSize;
    long keepAliveTime;
    TimeUnit timeUnit;
    int queueSize;
    int minSpareThreads;
    String threadNamePrefix;
    RejectedTaskHandler rejectedTaskHandler;

    public static ThreadPoolConfig defaultConfig() {
        return ThreadPoolConfig.builder()
                .corePoolSize(DEFAULT_CORE_POOL_SIZE)
                .maxPoolSize(DEFAULT_MAX_POOL_SIZE)
                .keepAliveTime(DEFAULT_KEEP_ALIVE_TIME)
                .timeUnit(TimeUnit.SECONDS)
                .queueSize(DEFAULT_QUEUE_SIZE)
                .minSpareThreads(DEFAULT_MIN_SPARE_THREADS)
                .threadNamePrefix("MyPool-worker")
                .rejectedTaskHandler(new AbortPolicy())
                .build();
    }

    public void validate() {
        if (corePoolSize <= 0) {
            throw new IllegalArgumentException("corePoolSize must be positive");
        }
        if (maxPoolSize < corePoolSize) {
            throw new IllegalArgumentException("maxPoolSize must be greater than or equal to corePoolSize");
        }
        if (keepAliveTime <= 0) {
            throw new IllegalArgumentException("keepAliveTime must be positive");
        }
        if (queueSize <= 0) {
            throw new IllegalArgumentException("queueSize must be positive");
        }
        if (minSpareThreads < 0) {
            throw new IllegalArgumentException("minSpareThreads must not be negative");
        }
        if (minSpareThreads > maxPoolSize) {
            throw new IllegalArgumentException("minSpareThreads must not be greater than maxPoolSize");
        }
    }

}
