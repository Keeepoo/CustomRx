package com.rx.schedulers;

import com.rx.Scheduler;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Computation Scheduler - uses fixed thread pool for CPU-intensive work.
 * Number of threads = available processors.
 */
public class ComputationScheduler implements Scheduler {
    private final ExecutorService executor;
    private final int threadCount;

    public ComputationScheduler() {
        this.threadCount = Runtime.getRuntime().availableProcessors();
        this.executor = Executors.newFixedThreadPool(threadCount, r -> {
            Thread t = new Thread(r);
            t.setName("RxComputation-" + t.getId());
            t.setDaemon(true);
            return t;
        });
    }

    public ComputationScheduler(int threadCount) {
        this.threadCount = threadCount;
        this.executor = Executors.newFixedThreadPool(threadCount, r -> {
            Thread t = new Thread(r);
            t.setName("RxComputation-" + t.getId());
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
        return "Computation(" + threadCount + ")";
    }

    public void shutdown() {
        executor.shutdown();
    }
}
