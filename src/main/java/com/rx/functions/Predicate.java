package com.rx.functions;

/**
 * Predicate interface for filtering operations.
 * @param <T> input type
 */
@FunctionalInterface
public interface Predicate<T> {
    boolean test(T t);
}