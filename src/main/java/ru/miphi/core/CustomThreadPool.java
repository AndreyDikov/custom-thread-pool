package ru.miphi.core;

import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import ru.miphi.api.CustomExecutor;
import ru.miphi.util.NamedThreadFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

@Slf4j
public class CustomThreadPool implements CustomExecutor {

    private final ThreadPoolConfig config;
    private final ThreadFactory threadFactory;
    private final List<Worker> workers = new ArrayList<>();
    private final ReentrantLock workersLock = new ReentrantLock();
    private final AtomicInteger workerIdSequence = new AtomicInteger(1);
    private final AtomicInteger roundRobinSequence = new AtomicInteger();
    private final AtomicInteger idleWorkers = new AtomicInteger();
    private final AtomicInteger activeTasks = new AtomicInteger();
    private final AtomicReference<PoolState> state = new AtomicReference<>(PoolState.RUNNING);

    public CustomThreadPool(ThreadPoolConfig config) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.config.validate();
        this.threadFactory = new NamedThreadFactory(config.getThreadNamePrefix());
        startCoreWorkers();
    }

    @Override
    public void execute(@NotNull Runnable command) {
        Objects.requireNonNull(command, "command must not be null");
        if (!isRunning()) {
            config.getRejectedTaskHandler().reject(command, this);
            return;
        }

        Worker selectedWorker = selectWorkerRoundRobin();
        if (selectedWorker != null && selectedWorker.offer(command)) {
            log.info("[Pool] Task accepted into queue #{}: {}", selectedWorker.getId(), command);
            ensureMinSpareThreads();
            return;
        }

        if (tryCreateWorkerWithInitialTask(command)) {
            return;
        }

        Worker leastLoadedWorker = selectLeastLoadedWorker();
        if (leastLoadedWorker != null && leastLoadedWorker.offer(command)) {
            log.info("[Pool] Task accepted into least loaded queue #{}: {}", leastLoadedWorker.getId(), command);
            ensureMinSpareThreads();
            return;
        }

        config.getRejectedTaskHandler().reject(command, this);
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        Objects.requireNonNull(callable, "callable must not be null");
        FutureTask<T> futureTask = new FutureTask<>(callable);
        execute(futureTask);
        return futureTask;
    }

    @Override
    public void shutdown() {
        if (state.compareAndSet(PoolState.RUNNING, PoolState.SHUTDOWN)) {
            log.info("[Pool] Shutdown requested. New tasks will be rejected, queued tasks will be completed");
        }
    }

    @Override
    public void shutdownNow() {
        PoolState previousState = state.getAndSet(PoolState.STOPPED);
        if (previousState == PoolState.STOPPED) {
            return;
        }

        workersLock.lock();
        try {
            for (Worker worker : workers) {
                worker.getQueue().clear();
                worker.stop();
            }
        } finally {
            workersLock.unlock();
        }
        log.info("[Pool] Immediate shutdown requested. Queues cleared and workers interrupted");
    }

    public boolean isRunning() {
        return state.get() == PoolState.RUNNING;
    }

    boolean canReleaseIdleWorker(@NotNull Worker worker) {
        if (!worker.getQueue().isEmpty()) {
            return false;
        }
        workersLock.lock();
        try {
            return workers.size() > config.getCorePoolSize() && state.get() != PoolState.STOPPED;
        } finally {
            workersLock.unlock();
        }
    }

    void onWorkerTerminated(Worker worker) {
        workersLock.lock();
        try {
            workers.remove(worker);
        } finally {
            workersLock.unlock();
        }
    }

    void beforeTaskExecution() {
        activeTasks.incrementAndGet();
    }

    void afterTaskExecution() {
        activeTasks.decrementAndGet();
    }

    void markIdle() {
        idleWorkers.incrementAndGet();
    }

    void markBusy() {
        idleWorkers.updateAndGet(current -> Math.max(0, current - 1));
    }

    public String statistics() {
        workersLock.lock();
        try {
            int queuedTasks = workers.stream()
                    .mapToInt(Worker::queueSize)
                    .sum();
            return "state=" + state.get()
                    + ", workers=" + workers.size()
                    + ", idleWorkers=" + idleWorkers.get()
                    + ", activeTasks=" + activeTasks.get()
                    + ", queuedTasks=" + queuedTasks;
        } finally {
            workersLock.unlock();
        }
    }

    private void startCoreWorkers() {
        for (int i = 0; i < config.getCorePoolSize(); i++) {
            createWorker();
        }
    }

    private void ensureMinSpareThreads() {
        workersLock.lock();
        try {
            while (idleWorkers.get() < config.getMinSpareThreads() && workers.size() < config.getMaxPoolSize()) {
                createWorkerLocked(null);
            }
        } finally {
            workersLock.unlock();
        }
    }

    private boolean tryCreateWorkerWithInitialTask(Runnable task) {
        workersLock.lock();
        try {
            if (workers.size() >= config.getMaxPoolSize()) {
                return false;
            }
            createWorkerLocked(task);
            log.info("[Pool] New worker created for task: {}", task);
            return true;
        } finally {
            workersLock.unlock();
        }
    }

    private @Nullable Worker selectWorkerRoundRobin() {
        workersLock.lock();
        try {
            if (workers.isEmpty()) {
                return null;
            }
            int index = Math.floorMod(roundRobinSequence.getAndIncrement(), workers.size());
            return workers.get(index);
        } finally {
            workersLock.unlock();
        }
    }

    private Worker selectLeastLoadedWorker() {
        workersLock.lock();
        try {
            return workers.stream()
                    .min(Comparator.comparingInt(Worker::queueSize))
                    .orElse(null);
        } finally {
            workersLock.unlock();
        }
    }

    private void createWorker() {
        workersLock.lock();
        try {
            createWorkerLocked(null);
        } finally {
            workersLock.unlock();
        }
    }

    private void createWorkerLocked(Runnable initialTask) {
        if (workers.size() >= config.getMaxPoolSize()) {
            throw new IllegalStateException("Cannot create worker because maxPoolSize is reached");
        }

        ArrayBlockingQueue<Runnable> queue = new ArrayBlockingQueue<>(config.getQueueSize());
        if (initialTask != null) {
            queue.offer(initialTask);
        }

        Worker worker = new Worker(
                workerIdSequence.getAndIncrement(),
                queue,
                this,
                config.getKeepAliveTime(),
                config.getTimeUnit()
        );
        Thread thread = threadFactory.newThread(worker);
        worker.bindThread(thread);
        workers.add(worker);
        thread.start();
    }

}
