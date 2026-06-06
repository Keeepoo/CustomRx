package com.rx;

/**
 * Observer interface for reactive streams.
 * Receives items, errors, and completion events.
 */
public interface Observer<T> {

    /**
     * Called when a new item is emitted.
     * @param item the emitted item
     */
    void onNext(T item);

    /**
     * Called when an error occurs.
     * @param t the error
     */
    void onError(Throwable t);

    /**
     * Called when the stream completes successfully.
     */
    void onComplete();
}