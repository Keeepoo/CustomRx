package com.rx;

/**
 * Disposable interface for cancelling subscriptions.
 */
public interface Disposable {

    /**
     * Dispose the subscription (cancel it).
     */
    void dispose();

    /**
     * Check if the subscription is disposed.
     * @return true if disposed
     */
    boolean isDisposed();
}