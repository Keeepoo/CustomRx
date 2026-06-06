package com.rx.schedulers;

import com.rx.Scheduler;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * IO Scheduler - uses cached thread pool for I/O operations.
 * Threads are reused and created as needed.
 */
public class IOScheduler implements Scheduler {
    private final ExecutorService executor;

    public IOScheduler() {
        this.executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r);
            t.setName("RxIO-" + t.getId());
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
        return "IO";
    }

    public void shutdown() {
        executor.shutdown();
    }
}