package com.rx.schedulers;

import com.rx.Scheduler;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Single Scheduler - uses single thread for sequential execution.
 */
public class SingleScheduler implements Scheduler {
    private final ExecutorService executor;

    public SingleScheduler() {
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r);
            t.setName("RxSingle");
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public void execute(Runnable runnable) {
        executor.execute(runnable);
    }

    @Override
    public String getName() {
        return "Single";
    }

    public void shutdown() {
        executor.shutdown();
    }
}