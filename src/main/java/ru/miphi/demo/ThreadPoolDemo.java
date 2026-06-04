package ru.miphi.demo;

import lombok.extern.slf4j.Slf4j;
import ru.miphi.core.CustomThreadPool;
import ru.miphi.core.ThreadPoolConfig;
import ru.miphi.exception.TaskRejectedException;
import ru.miphi.policy.AbortPolicy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

@Slf4j
public class ThreadPoolDemo {

    private static final int CORE_POOL_SIZE = 2;
    private static final int MAX_POOL_SIZE = 4;
    private static final long KEEP_ALIVE_TIME = 3L;
    private static final int QUEUE_SIZE = 2;
    private static final int MIN_SPARE_THREADS = 1;
    private static final int TOTAL_TASKS = 14;
    private static final long TASK_DURATION_MILLIS = 1_500L;
    private static final long WAIT_AFTER_SHUTDOWN_MILLIS = 5_000L;

    public static void main(String[] args) throws Exception {
        CustomThreadPool pool = new CustomThreadPool(ThreadPoolConfig.builder()
                .corePoolSize(CORE_POOL_SIZE)
                .maxPoolSize(MAX_POOL_SIZE)
                .keepAliveTime(KEEP_ALIVE_TIME)
                .timeUnit(TimeUnit.SECONDS)
                .queueSize(QUEUE_SIZE)
                .minSpareThreads(MIN_SPARE_THREADS)
                .threadNamePrefix("MyPool-worker")
                .rejectedTaskHandler(new AbortPolicy())
                .build());

        List<Future<String>> futures = new ArrayList<>();

        for (int i = 1; i <= TOTAL_TASKS; i++) {
            int taskNumber = i;
            try {
                Future<String> future = pool.submit(() -> {
                    log.info("[Demo] Task #{} started", taskNumber);
                    Thread.sleep(TASK_DURATION_MILLIS);
                    log.info("[Demo] Task #{} finished", taskNumber);
                    return "task-" + taskNumber + " completed";
                });
                futures.add(future);
            } catch (TaskRejectedException exception) {
                log.warn("[Demo] Task #{} rejected: {}", taskNumber, exception.getMessage());
            }
        }

        for (Future<String> future : futures) {
            log.info("[Demo] Result: {}", future.get());
        }

        log.info("[Demo] Statistics before shutdown: {}", pool.statistics());
        pool.shutdown();
        Thread.sleep(WAIT_AFTER_SHUTDOWN_MILLIS);
        log.info("[Demo] Statistics after shutdown: {}", pool.statistics());
    }

}
