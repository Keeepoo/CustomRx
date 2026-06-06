package com.rx;

import com.rx.functions.Function;
import com.rx.functions.Predicate;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Observable - the core class of reactive streams.
 * Emits items that can be transformed and observed.
 */
public class Observable<T> {
    private final OnSubscribe<T> onSubscribe;

    @FunctionalInterface
    public interface OnSubscribe<T> {
        void subscribe(Observer<T> observer, Disposable disposable);
    }

    private Observable(OnSubscribe<T> onSubscribe) {
        this.onSubscribe = onSubscribe;
    }

    /**
     * Create Observable with emitter.
     */
    public static <T> Observable<T> create(Emitter<T> emitter) {
        return new Observable<>((observer, disposable) -> {
            emitter.setDisposable(disposable);
            try {
                emitter.subscribe(observer);
            } catch (Exception e) {
                observer.onError(e);
            }
        });
    }

    /**
     * Emitter interface for create() method.
     */
    public interface Emitter<T> {
        void onNext(T value);
        void onError(Throwable error);
        void onComplete();
        void setDisposable(Disposable disposable);

        default void subscribe(Observer<T> observer) {
            // Implemented by user
        }
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return new Observable<>((observer, disposable) -> {
            for (T item : items) {
                if (disposable.isDisposed()) break;
                observer.onNext(item);
            }
            if (!disposable.isDisposed()) {
                observer.onComplete();
            }
        });
    }

    public static Observable<Integer> range(int start, int end) {
        return new Observable<>((observer, disposable) -> {
            for (int i = start; i <= end; i++) {
                if (disposable.isDisposed()) break;
                observer.onNext(i);
            }
            if (!disposable.isDisposed()) {
                observer.onComplete();
            }
        });
    }

    public <R> Observable<R> map(Function<T, R> mapper) {
        return new Observable<>((observer, disposable) -> {
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (disposable.isDisposed()) return;
                    try {
                        observer.onNext(mapper.apply(item));
                    } catch (Exception e) {
                        observer.onError(e);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    observer.onError(t);
                }

                @Override
                public void onComplete() {
                    observer.onComplete();
                }
            }, disposable);
        });
    }

    public Observable<T> filter(Predicate<T> predicate) {
        return new Observable<>((observer, disposable) -> {
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (disposable.isDisposed()) return;
                    try {
                        if (predicate.test(item)) {
                            observer.onNext(item);
                        }
                    } catch (Exception e) {
                        observer.onError(e);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    observer.onError(t);
                }

                @Override
                public void onComplete() {
                    observer.onComplete();
                }
            }, disposable);
        });
    }

    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return new Observable<>((observer, disposable) -> {
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (disposable.isDisposed()) return;
                    try {
                        Observable<R> inner = mapper.apply(item);
                        inner.subscribe(new Observer<R>() {
                            @Override
                            public void onNext(R innerItem) {
                                if (!disposable.isDisposed()) {
                                    observer.onNext(innerItem);
                                }
                            }

                            @Override
                            public void onError(Throwable t) {
                                observer.onError(t);
                            }

                            @Override
                            public void onComplete() {
                                // Inner completed, continue
                            }
                        }, disposable);
                    } catch (Exception e) {
                        observer.onError(e);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    observer.onError(t);
                }

                @Override
                public void onComplete() {
                    observer.onComplete();
                }
            }, disposable);
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return new Observable<>((observer, disposable) -> {
            scheduler.execute(() -> {
                Observable.this.subscribe(observer, disposable);
            });
        });
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return new Observable<>((observer, disposable) -> {
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    scheduler.execute(() -> {
                        if (!disposable.isDisposed()) {
                            observer.onNext(item);
                        }
                    });
                }

                @Override
                public void onError(Throwable t) {
                    scheduler.execute(() -> {
                        if (!disposable.isDisposed()) {
                            observer.onError(t);
                        }
                    });
                }

                @Override
                public void onComplete() {
                    scheduler.execute(() -> {
                        if (!disposable.isDisposed()) {
                            observer.onComplete();
                        }
                    });
                }
            }, disposable);
        });
    }

    public Disposable subscribe(Observer<T> observer) {
        Disposable disposable = new Disposable() {
            private final AtomicBoolean disposed = new AtomicBoolean(false);

            @Override
            public void dispose() {
                disposed.set(true);
            }

            @Override
            public boolean isDisposed() {
                return disposed.get();
            }
        };

        subscribe(observer, disposable);
        return disposable;
    }

    private void subscribe(Observer<T> observer, Disposable disposable) {
        try {
            onSubscribe.subscribe(observer, disposable);
        } catch (Exception e) {
            observer.onError(e);
        }
    }

    public Disposable subscribe(Consumer<T> onNext) {
        return subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                onNext.accept(item);
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Error: " + t.getMessage());
            }

            @Override
            public void onComplete() {
                System.out.println("Complete");
            }
        });
    }

    @FunctionalInterface
    public interface Consumer<T> {
        void accept(T t);
    }
}