package ru.miphi.policy;

import org.jetbrains.annotations.NotNull;
import ru.miphi.core.CustomThreadPool;

public interface RejectedTaskHandler {

    void reject(Runnable task, @NotNull CustomThreadPool executor);

}
