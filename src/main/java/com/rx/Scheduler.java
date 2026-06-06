package com.rx;

/**
 * Scheduler interface for thread management.
 */
public interface Scheduler {

    /**
     * Execute a task on this scheduler.
     * @param runnable the task to execute
     */
    void execute(Runnable runnable);

    /**
     * Get the name of this scheduler (for debugging).
     * @return scheduler name
     */
    default String getName() {
        return this.getClass().getSimpleName();
    }
}
