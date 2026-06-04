package ru.miphi;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import ru.miphi.core.CustomThreadPool;
import ru.miphi.core.ThreadPoolConfig;
import ru.miphi.exception.TaskRejectedException;
import ru.miphi.policy.AbortPolicy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CustomThreadPoolTest {

    private static final int EXECUTION_TEST_CORE_POOL_SIZE = 2;
    private static final int EXECUTION_TEST_MAX_POOL_SIZE = 3;
    private static final long EXECUTION_TEST_KEEP_ALIVE_TIME = 1L;
    private static final int EXECUTION_TEST_QUEUE_SIZE = 4;
    private static final int EXECUTION_TEST_MIN_SPARE_THREADS = 1;
    private static final int EXECUTION_TEST_TASK_COUNT = 6;
    private static final int EXECUTION_TEST_MULTIPLIER = 2;
    private static final int EXPECTED_SUM = 30;

    private static final int REJECT_TEST_CORE_POOL_SIZE = 1;
    private static final int REJECT_TEST_MAX_POOL_SIZE = 1;
    private static final long REJECT_TEST_KEEP_ALIVE_TIME = 1L;
    private static final int REJECT_TEST_QUEUE_SIZE = 1;
    private static final int REJECT_TEST_MIN_SPARE_THREADS = 0;
    private static final int FIRST_TASK_STARTED_TIMEOUT_SECONDS = 1;
    private static final int COMPLETED_TASKS_TIMEOUT_SECONDS = 2;
    private static final int EXPECTED_EXECUTED_TASKS = 2;

    private static final int SHUTDOWN_NOW_TEST_CORE_POOL_SIZE = 1;
    private static final int SHUTDOWN_NOW_TEST_MAX_POOL_SIZE = 1;
    private static final long SHUTDOWN_NOW_TEST_KEEP_ALIVE_TIME = 1L;
    private static final int SHUTDOWN_NOW_TEST_QUEUE_SIZE = 2;
    private static final int SHUTDOWN_NOW_TEST_MIN_SPARE_THREADS = 0;
    private static final int SHUTDOWN_NOW_STARTED_TIMEOUT_SECONDS = 1;
    private static final int SHUTDOWN_NOW_FINISHED_TIMEOUT_SECONDS = 2;
    private static final int EXPECTED_EXECUTED_TASKS_AFTER_SHUTDOWN_NOW = 1;

    @Test
    @DisplayName("Должен выполнять отправленные задачи и возвращать их результаты")
    void shouldExecuteSubmittedTasks() throws Exception {
        CustomThreadPool pool = new CustomThreadPool(ThreadPoolConfig.builder()
                .corePoolSize(EXECUTION_TEST_CORE_POOL_SIZE)
                .maxPoolSize(EXECUTION_TEST_MAX_POOL_SIZE)
                .keepAliveTime(EXECUTION_TEST_KEEP_ALIVE_TIME)
                .timeUnit(TimeUnit.SECONDS)
                .queueSize(EXECUTION_TEST_QUEUE_SIZE)
                .minSpareThreads(EXECUTION_TEST_MIN_SPARE_THREADS)
                .threadNamePrefix("test-worker")
                .rejectedTaskHandler(new AbortPolicy())
                .build());

        List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < EXECUTION_TEST_TASK_COUNT; i++) {
            int value = i;
            futures.add(pool.submit(() -> value * EXECUTION_TEST_MULTIPLIER));
        }

        int sum = 0;
        for (Future<Integer> future : futures) {
            sum += future.get();
        }

        pool.shutdown();

        assertEquals(EXPECTED_SUM, sum);
    }

    @Test
    @DisplayName("Должен отклонять задачу, если пул и очередь перегружены")
    void shouldRejectTaskWhenPoolIsOverloaded() throws Exception {
        CustomThreadPool pool = new CustomThreadPool(ThreadPoolConfig.builder()
                .corePoolSize(REJECT_TEST_CORE_POOL_SIZE)
                .maxPoolSize(REJECT_TEST_MAX_POOL_SIZE)
                .keepAliveTime(REJECT_TEST_KEEP_ALIVE_TIME)
                .timeUnit(TimeUnit.SECONDS)
                .queueSize(REJECT_TEST_QUEUE_SIZE)
                .minSpareThreads(REJECT_TEST_MIN_SPARE_THREADS)
                .threadNamePrefix("reject-worker")
                .rejectedTaskHandler(new AbortPolicy())
                .build());

        CountDownLatch firstTaskStarted = new CountDownLatch(1);
        CountDownLatch allowFirstTaskToFinish = new CountDownLatch(1);
        CountDownLatch completedTasks = new CountDownLatch(EXPECTED_EXECUTED_TASKS);
        AtomicInteger executedTasks = new AtomicInteger();

        pool.execute(() -> {
            try {
                firstTaskStarted.countDown();
                allowFirstTaskToFinish.await();
                executedTasks.incrementAndGet();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            } finally {
                completedTasks.countDown();
            }
        });

        assertTrue(firstTaskStarted.await(FIRST_TASK_STARTED_TIMEOUT_SECONDS, TimeUnit.SECONDS));

        pool.execute(() -> {
            executedTasks.incrementAndGet();
            completedTasks.countDown();
        });

        assertThrows(TaskRejectedException.class, () -> pool.execute(executedTasks::incrementAndGet));

        allowFirstTaskToFinish.countDown();

        assertTrue(completedTasks.await(COMPLETED_TASKS_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        pool.shutdown();

        assertEquals(EXPECTED_EXECUTED_TASKS, executedTasks.get());
    }

    @Test
    @DisplayName("Должен отклонять новые задачи после shutdown")
    void shouldRejectNewTasksAfterShutdown() {
        CustomThreadPool pool = new CustomThreadPool(ThreadPoolConfig.defaultConfig());

        pool.shutdown();

        assertThrows(TaskRejectedException.class, () -> pool.execute(() -> { }));
    }

    @Test
    @DisplayName("Должен прерывать выполняемую задачу, очищать очередь и отклонять новые задачи после shutdownNow")
    void shouldInterruptRunningTaskClearQueueAndRejectNewTasksAfterShutdownNow() throws Exception {
        CustomThreadPool pool = new CustomThreadPool(ThreadPoolConfig.builder()
                .corePoolSize(SHUTDOWN_NOW_TEST_CORE_POOL_SIZE)
                .maxPoolSize(SHUTDOWN_NOW_TEST_MAX_POOL_SIZE)
                .keepAliveTime(SHUTDOWN_NOW_TEST_KEEP_ALIVE_TIME)
                .timeUnit(TimeUnit.SECONDS)
                .queueSize(SHUTDOWN_NOW_TEST_QUEUE_SIZE)
                .minSpareThreads(SHUTDOWN_NOW_TEST_MIN_SPARE_THREADS)
                .threadNamePrefix("shutdown-now-worker")
                .rejectedTaskHandler(new AbortPolicy())
                .build());

        CountDownLatch firstTaskStarted = new CountDownLatch(1);
        CountDownLatch firstTaskFinished = new CountDownLatch(1);
        CountDownLatch allowFirstTaskToFinish = new CountDownLatch(1);
        AtomicInteger executedTasks = new AtomicInteger();
        AtomicBoolean firstTaskInterrupted = new AtomicBoolean(false);

        pool.execute(() -> {
            firstTaskStarted.countDown();
            try {
                allowFirstTaskToFinish.await();
            } catch (InterruptedException exception) {
                firstTaskInterrupted.set(true);
                Thread.currentThread().interrupt();
            } finally {
                executedTasks.incrementAndGet();
                firstTaskFinished.countDown();
            }
        });

        assertTrue(firstTaskStarted.await(SHUTDOWN_NOW_STARTED_TIMEOUT_SECONDS, TimeUnit.SECONDS));

        pool.execute(executedTasks::incrementAndGet);

        pool.shutdownNow();

        assertTrue(firstTaskFinished.await(SHUTDOWN_NOW_FINISHED_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertTrue(firstTaskInterrupted.get());
        assertEquals(EXPECTED_EXECUTED_TASKS_AFTER_SHUTDOWN_NOW, executedTasks.get());
        assertThrows(TaskRejectedException.class, () -> pool.execute(() -> { }));
    }

}
