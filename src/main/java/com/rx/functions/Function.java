package com.rx.functions;

/**
 * Function interface for mapping operations.
 * @param <T> input type
 * @param <R> output type
 */
@FunctionalInterface
public interface Function<T, R> {
    R apply(T t);
}
