package ru.miphi.policy;

import lombok.extern.slf4j.Slf4j;
import org.jetbrains.annotations.NotNull;
import ru.miphi.core.CustomThreadPool;
import ru.miphi.exception.TaskRejectedException;

@Slf4j
public class AbortPolicy implements RejectedTaskHandler {

    @Override
    public void reject(Runnable task, @NotNull CustomThreadPool executor) {
        log.warn("[Rejected] Task {} was rejected due to overload. Pool statistics: {}", task, executor.statistics());
        throw new TaskRejectedException("Task was rejected due to overload: " + task);
    }

}
