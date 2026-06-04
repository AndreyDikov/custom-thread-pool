package ru.bogdan.coursework.threadpool;

import org.junit.jupiter.api.Test;
import ru.bogdan.coursework.threadpool.core.CustomThreadPool;
import ru.bogdan.coursework.threadpool.core.ThreadPoolConfig;
import ru.bogdan.coursework.threadpool.exception.TaskRejectedException;
import ru.bogdan.coursework.threadpool.policy.AbortPolicy;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CustomThreadPoolTest {

    @Test
    void shouldExecuteSubmittedTasks() throws Exception {
        CustomThreadPool pool = new CustomThreadPool(ThreadPoolConfig.builder()
                .corePoolSize(2)
                .maxPoolSize(3)
                .keepAliveTime(1)
                .timeUnit(TimeUnit.SECONDS)
                .queueSize(4)
                .minSpareThreads(1)
                .threadNamePrefix("test-worker")
                .rejectedTaskHandler(new AbortPolicy())
                .build());

        List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            int value = i;
            futures.add(pool.submit(() -> value * 2));
        }

        int sum = 0;
        for (Future<Integer> future : futures) {
            sum += future.get();
        }

        pool.shutdown();
        assertEquals(30, sum);
    }

    @Test
    void shouldRejectTaskWhenPoolIsOverloaded() throws Exception {
        CustomThreadPool pool = new CustomThreadPool(ThreadPoolConfig.builder()
                .corePoolSize(1)
                .maxPoolSize(1)
                .keepAliveTime(1)
                .timeUnit(TimeUnit.SECONDS)
                .queueSize(1)
                .minSpareThreads(0)
                .threadNamePrefix("reject-worker")
                .rejectedTaskHandler(new AbortPolicy())
                .build());

        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger executedTasks = new AtomicInteger();

        pool.execute(() -> {
            try {
                latch.await();
                executedTasks.incrementAndGet();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        });

        assertThrows(TaskRejectedException.class, () -> pool.execute(executedTasks::incrementAndGet));
        latch.countDown();
        TimeUnit.MILLISECONDS.sleep(300);
        pool.shutdown();

        assertTrue(executedTasks.get() <= 1);
    }

    @Test
    void shouldRejectNewTasksAfterShutdown() {
        CustomThreadPool pool = new CustomThreadPool(ThreadPoolConfig.defaultConfig());
        pool.shutdown();
        assertThrows(TaskRejectedException.class, () -> pool.execute(() -> { }));
    }
}
