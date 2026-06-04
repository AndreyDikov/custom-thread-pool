package ru.miphi.core;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
final class Worker implements Runnable {

    @Getter
    private final int id;

    @Getter
    private final BlockingQueue<Runnable> queue;

    private final CustomThreadPool owner;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private volatile Thread thread;

    Worker(
            int id,
            BlockingQueue<Runnable> queue,
            CustomThreadPool owner,
            long keepAliveTime,
            TimeUnit timeUnit
    ) {
        this.id = id;
        this.queue = queue;
        this.owner = owner;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
    }

    void bindThread(Thread thread) {
        this.thread = thread;
    }

    void stop() {
        running.set(false);
        Thread currentThread = thread;
        if (currentThread != null) {
            currentThread.interrupt();
        }
    }

    boolean offer(Runnable task) {
        return queue.offer(task);
    }

    int queueSize() {
        return queue.size();
    }

    @Override
    public void run() {
        log.info("[Worker] {} started", Thread.currentThread().getName());
        try {
            while (shouldContinue()) {
                Runnable task = pollTask();
                if (task == null) {
                    if (owner.canReleaseIdleWorker(this)) {
                        log.info("[Worker] {} idle timeout, stopping", Thread.currentThread().getName());
                        break;
                    }
                    continue;
                }

                owner.beforeTaskExecution();
                try {
                    log.info("[Worker] {} executes {}", Thread.currentThread().getName(), task);
                    task.run();
                } catch (RuntimeException exception) {
                    log.error("[Worker] {} task failed", Thread.currentThread().getName(), exception);
                } finally {
                    owner.afterTaskExecution();
                }
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            log.info("[Worker] {} interrupted", Thread.currentThread().getName());
        } finally {
            owner.onWorkerTerminated(this);
            log.info("[Worker] {} terminated", Thread.currentThread().getName());
        }
    }

    private Runnable pollTask() throws InterruptedException {
        owner.markIdle();
        try {
            return queue.poll(keepAliveTime, timeUnit);
        } finally {
            owner.markBusy();
        }
    }

    private boolean shouldContinue() {
        return running.get() && (owner.isRunning() || !queue.isEmpty());
    }

}
