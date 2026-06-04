package ru.miphi.util;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

@Slf4j
@RequiredArgsConstructor
public class NamedThreadFactory implements ThreadFactory {

    private final String threadNamePrefix;
    private final AtomicInteger counter = new AtomicInteger(1);

    @Override
    public Thread newThread(@NotNull Runnable runnable) {
        String name = threadNamePrefix + "-" + counter.getAndIncrement();
        Thread thread = new Thread(runnable, name);
        thread.setDaemon(false);
        log.info("[ThreadFactory] Creating new thread: {}", name);
        return thread;
    }

}
