package com.rx;

import com.rx.schedulers.ComputationScheduler;
import com.rx.schedulers.IOScheduler;
import com.rx.schedulers.SingleScheduler;

public class Demo {

    public static void main(String[] args) throws Exception {
        System.out.println("=== RxJava-like Library Demo ===\n");

        demoBasicOperators();
        demoFlatMap();
        demoSchedulers();
        demoErrorHandling();
        demoRealWorldExample();
    }

    static void demoBasicOperators() {
        System.out.println("--- 1. Basic Operators (map, filter) ---");

        Observable.range(1, 10)
                .filter(x -> x % 2 == 0)
                .map(x -> x * 10)
                .subscribe(x -> System.out.println("  Result: " + x));

        System.out.println();
    }

    static void demoFlatMap() {
        System.out.println("--- 2. FlatMap Example ---");

        Observable.just("Hello World", "RxJava is cool", "FlatMap example")
                .flatMap(sentence -> {
                    String[] words = sentence.split(" ");
                    return Observable.just(words);
                })
                .subscribe(word -> System.out.println("  Word: " + word));

        System.out.println();
    }

    static void demoSchedulers() throws Exception {
        System.out.println("--- 3. Schedulers Demo ---");
        Thread.sleep(100);

        System.out.println("Main thread: " + Thread.currentThread().getName());

        Observable.just("Task on Computation")
                .subscribeOn(new ComputationScheduler())
                .map(msg -> {
                    System.out.println("  Map on: " + Thread.currentThread().getName());
                    return msg + " processed";
                })
                .subscribe(msg -> {
                    System.out.println("  Subscribe on: " + Thread.currentThread().getName());
                    System.out.println("  Result: " + msg);
                });

        Thread.sleep(500);

        Observable.range(1, 5)
                .map(x -> {
                    System.out.println("  Map (IO thread): " + Thread.currentThread().getName());
                    return x * 2;
                })
                .observeOn(new SingleScheduler())
                .subscribe(x -> {
                    System.out.println("  Observe (Single thread): " + Thread.currentThread().getName());
                    System.out.println("  Value: " + x);
                });

        Thread.sleep(500);
        System.out.println();
    }

    static void demoErrorHandling() {
        System.out.println("--- 4. Error Handling ---");

        Observable.just(1, 2, 3, 0, 4, 5)
                .map(x -> {
                    if (x == 0) {
                        throw new RuntimeException("Division by zero!");
                    }
                    return 100 / x;
                })
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        System.out.println("  Value: " + item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("  Error caught: " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("  Complete");
                    }
                });

        System.out.println();
    }

    static void demoRealWorldExample() throws Exception {
        System.out.println("--- 5. Real-world Example: User Data Processing ---");

        Integer[] userIds = {101, 102, 103, 104, 105};

        Observable.just(userIds)
                .flatMap(ids -> {
                    return Observable.just(ids);
                })
                .filter(id -> id % 2 == 0)
                .subscribeOn(new IOScheduler())
                .map(id -> {
                    System.out.println("  Fetching user " + id + " on " + Thread.currentThread().getName());
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return "User{" + id + ", name='User" + id + "'}";
                })
                .observeOn(new ComputationScheduler())
                .subscribe(user -> {
                    System.out.println("  Processed: " + user + " on " + Thread.currentThread().getName());
                });

        Thread.sleep(2000);
        System.out.println("\n=== Demo Complete ===");
    }
}