package org.example;

import io.reactivex.rxjava3.core.Completable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.core.Maybe;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Observer;
import io.reactivex.rxjava3.core.Single;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.observables.ConnectableObservable;
import io.reactivex.rxjava3.schedulers.Schedulers;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {
    private static final double USD_TO_UAH = 41.5;

    enum Status {
        DELIVERED, PENDING, CANCELLED
    }

    record Order(String id, Status status, double amount) {
    }

    record Product(String name, double priceUsd) {
    }

    record FoodOrder(String orderId, List<String> items) {
    }

    record ServiceCall(String serviceName, int delayMs) {
    }

    public static void main(String[] args) throws Exception {
        Locale.setDefault(Locale.US);

        task11Orders();
        task12Cities();
        task21ObservableObserver();
        task22ColdVsHotObservable();
        task31MapFilter();
        task32FlatMapConcatMap();
        task41Single();
        task42MaybeCompletable();
        task51Schedulers();
        task52ParallelCalls();
        task61Debounce();
        task62Backpressure();
        task71ErrorRecovery();
        task72RetryBackoff();
    }

    private static void task11Orders() {
        title("1.1 Orders: for-loop and Streams");

        List<Order> orders = Arrays.asList(
                new Order("O-001", Status.DELIVERED, 1500.00),
                new Order("O-002", Status.PENDING, 300.00),
                new Order("O-003", Status.CANCELLED, 75.00),
                new Order("O-004", Status.DELIVERED, 2200.00),
                new Order("O-005", Status.PENDING, 450.00),
                new Order("O-006", Status.DELIVERED, 980.00)
        );

        double totalDelivered = 0;
        int count = 0;
        for (Order order : orders) {
            if (order.status() == Status.DELIVERED) {
                totalDelivered += order.amount();
                count++;
            }
        }

        long streamCount = orders.stream()
                .filter(order -> order.status() == Status.DELIVERED)
                .count();
        double streamTotal = orders.stream()
                .filter(order -> order.status() == Status.DELIVERED)
                .mapToDouble(Order::amount)
                .sum();

        System.out.println("For-loop count: " + count);
        System.out.println("For-loop total: " + totalDelivered);
        System.out.println("Streams count: " + streamCount);
        System.out.println("Streams total: " + streamTotal);
    }

    private static void task12Cities() {
        title("1.2 Cities: for-loop, Streams, Observable");

        List<String> cities = Arrays.asList(
                "Kyiv", "Lviv", "Odesa", "Kharkiv", "Dnipro",
                "Ivano-Frankivsk", "Vinnytsia", "Ternopil", "Chernihiv",
                "Poltava", "Rivne", "Cherkasy", "Uzhhorod", "Zaporizhzhia"
        );

        System.out.println("For-loop:");
        for (String city : cities) {
            if (city.length() > 5) {
                System.out.println(city.toUpperCase());
            }
        }

        System.out.println("Streams:");
        cities.stream()
                .filter(city -> city.length() > 5)
                .map(String::toUpperCase)
                .forEach(System.out::println);

        System.out.println("Observable:");
        Observable.fromIterable(cities)
                .filter(city -> city.length() > 5)
                .map(String::toUpperCase)
                .blockingSubscribe(System.out::println);
    }

    private static void task21ObservableObserver() {
        title("2.1 Observable and Observer");

        Observable<String> atmMessages = Observable.just(
                "Welcome",
                "Enter PIN-code",
                "Balance: 500 UAH",
                "Processing...",
                "Done! Take your card"
        );

        atmMessages.subscribe(new Observer<>() {
            @Override
            public void onSubscribe(Disposable d) {
                System.out.println("[ATM] Subscribed");
            }

            @Override
            public void onNext(String value) {
                System.out.println(">> " + value);
            }

            @Override
            public void onError(Throwable e) {
                System.out.println("[ATM] Error: " + e.getMessage());
            }

            @Override
            public void onComplete() {
                System.out.println("[ATM] Completed");
            }
        });
    }

    private static void task22ColdVsHotObservable() throws InterruptedException {
        title("2.2 Cold vs hot Observable");

        Observable<String> coldScores = Observable.just("Round 1: 2:1", "Round 2: 3:0")
                .concatMap(score -> Observable.just(score).delay(500, TimeUnit.MILLISECONDS));

        System.out.println("Cold observable, subscriber A:");
        coldScores.blockingSubscribe(score -> System.out.println("A: " + score));
        System.out.println("Cold observable, subscriber B:");
        coldScores.blockingSubscribe(score -> System.out.println("B: " + score));

        System.out.println("Hot observable:");
        ConnectableObservable<Long> hotTicks = Observable.interval(300, TimeUnit.MILLISECONDS)
                .take(6)
                .publish();
        hotTicks.subscribe(value -> System.out.println("Hot A: " + value));
        hotTicks.connect();
        Thread.sleep(700);
        hotTicks.subscribe(value -> System.out.println("Hot B: " + value));
        Thread.sleep(1_500);
    }

    private static void task31MapFilter() {
        title("3.1 map() and filter()");

        List<Product> products = Arrays.asList(
                new Product("Mouse Sony", 49.99),
                new Product("Keyboard Logitech", 129.00),
                new Product("Monitor LG 27\"", 399.00),
                new Product("USB cable Anker", 35.00),
                new Product("Headphones Logitech", 149.00),
                new Product("Phone stand", 18.00),
                new Product("SSD Samsung 1TB", 110.00)
        );

        Observable.fromIterable(products)
                .filter(product -> product.priceUsd() > 100)
                .map(product -> String.format("%s -- %.2f UAH (in stock)",
                        product.name(), product.priceUsd() * USD_TO_UAH))
                .blockingSubscribe(System.out::println);
    }

    private static void task32FlatMapConcatMap() {
        title("3.2 flatMap() and concatMap()");

        List<FoodOrder> orders = Arrays.asList(
                new FoodOrder("ZAM-01", Arrays.asList("Pizza", "Water 0.5")),
                new FoodOrder("ZAM-02", Arrays.asList("Burger", "Fries", "Cola")),
                new FoodOrder("ZAM-03", Arrays.asList("Sushi set 20", "Sauce"))
        );

        System.out.println("A. flatMap order items:");
        Observable.fromIterable(orders)
                .flatMap(order -> Observable.fromIterable(order.items()))
                .blockingSubscribe(item -> System.out.println(">> " + item));

        System.out.println("B. flatMap with delay:");
        Observable.fromIterable(orders)
                .flatMap(order -> Observable.fromIterable(order.items())
                        .delay(500, TimeUnit.MILLISECONDS)
                        .map(item -> order.orderId() + ": " + item))
                .blockingSubscribe(item -> System.out.println("flatMap >> " + item));

        System.out.println("B. concatMap with delay:");
        Observable.fromIterable(orders)
                .concatMap(order -> Observable.fromIterable(order.items())
                        .delay(500, TimeUnit.MILLISECONDS)
                        .map(item -> order.orderId() + ": " + item))
                .blockingSubscribe(item -> System.out.println("concatMap >> " + item));
    }

    private static void task41Single() {
        title("4.1 Single");

        getUserById(42).subscribe(
                user -> System.out.println("(+) Success: " + user),
                error -> System.out.println("(-) Error: " + error.getMessage())
        );
        getUserById(-1).subscribe(
                user -> System.out.println("(+) Success: " + user),
                error -> System.out.println("(-) Error: " + error.getMessage())
        );
    }

    private static Single<String> getUserById(int id) {
        if (id > 0) {
            return Single.just("User #" + id + ": active");
        }
        return Single.error(new IllegalArgumentException("ID must be positive"));
    }

    private static void task42MaybeCompletable() {
        title("4.2 Maybe and Completable");

        findInCache("user:1")
                .defaultIfEmpty("No data")
                .subscribe(
                        value -> System.out.println("[Cache (+)] " + value),
                        error -> System.out.println("[Cache (!)] " + error.getMessage())
                );
        findInCache("user:2")
                .defaultIfEmpty("No data")
                .subscribe(
                        value -> System.out.println("[Cache (-)] " + value),
                        error -> System.out.println("[Cache (!)] " + error.getMessage())
                );
        findInCache("user:error")
                .defaultIfEmpty("No data")
                .subscribe(
                        value -> System.out.println("[Cache (+)] " + value),
                        error -> System.out.println("[Cache (!)] " + error.getMessage())
                );

        validateInput()
                .andThen(saveToDatabase())
                .andThen(generateToken())
                .blockingSubscribe(
                        token -> {
                            System.out.println("[Auth] Token: " + token);
                            System.out.println("[Auth] Completed");
                        },
                        error -> System.out.println("[Auth] Error: " + error.getMessage())
                );
    }

    private static Maybe<String> findInCache(String key) {
        return switch (key) {
            case "user:1" -> Maybe.just("{'name':'Olena','age':28}");
            case "user:2" -> Maybe.empty();
            case "user:error" -> Maybe.error(new RuntimeException("Redis error"));
            default -> Maybe.empty();
        };
    }

    private static Completable validateInput() {
        return Completable.fromAction(() -> System.out.println("[Validation] Checking input..."));
    }

    private static Completable saveToDatabase() {
        return Completable.fromAction(() -> System.out.println("[DB] Saving user..."));
    }

    private static Single<String> generateToken() {
        return Single.fromCallable(() -> "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.demo");
    }

    private static void task51Schedulers() {
        title("5.1 subscribeOn() and observeOn()");

        Observable<String> images = Observable.just("photo_1.jpg", "photo_2.jpg", "photo_3.jpg");

        images
                .flatMap(image -> Observable.fromCallable(() -> downloadImage(image))
                        .subscribeOn(Schedulers.io()))
                .observeOn(Schedulers.computation())
                .map(Main::compressImage)
                .observeOn(Schedulers.trampoline())
                .blockingSubscribe(Main::displayImage);
    }

    private static String downloadImage(String image) throws InterruptedException {
        log("download", image);
        Thread.sleep(1_000);
        return image;
    }

    private static String compressImage(String image) throws InterruptedException {
        log("compress", image);
        Thread.sleep(500);
        return "compressed_" + image;
    }

    private static void displayImage(String image) {
        log("display", image);
    }

    private static void task52ParallelCalls() {
        title("5.2 Sequential vs parallel service calls");

        List<ServiceCall> services = Arrays.asList(
                new ServiceCall("UserService", 800),
                new ServiceCall("OrderService", 1200),
                new ServiceCall("RecommendationService", 600)
        );

        long sequentialStart = System.nanoTime();
        Observable.fromIterable(services)
                .concatMap(service -> callService(service).toObservable())
                .blockingSubscribe(response -> System.out.println("Sequential: " + response));
        printDuration("Sequential duration", sequentialStart);

        long parallelStart = System.nanoTime();
        Observable.fromIterable(services)
                .flatMap(service -> callService(service)
                        .subscribeOn(Schedulers.io())
                        .toObservable())
                .blockingSubscribe(response -> System.out.println("Parallel: " + response));
        printDuration("Parallel duration", parallelStart);
    }

    private static Single<String> callService(ServiceCall service) {
        return Single.fromCallable(() -> {
            Thread.sleep(service.delayMs());
            return "[" + Thread.currentThread().getName() + "] (+) "
                    + service.serviceName() + " responded in " + service.delayMs() + " ms";
        });
    }

    private static void task61Debounce() {
        title("6.1 debounce()");

        Observable<String> keystrokes = Observable.create(emitter -> {
            String[] inputs = {"k", "ky", "kyi", "kyiv", "kyiv ", "kyiv c", "kyiv cafe"};
            long[] delays = {50, 80, 120, 100, 400, 60, 350};

            for (int i = 0; i < inputs.length; i++) {
                Thread.sleep(delays[i]);
                emitter.onNext(inputs[i]);
            }
            emitter.onComplete();
        });

        keystrokes
                .debounce(300, TimeUnit.MILLISECONDS)
                .blockingSubscribe(query -> System.out.println("[Search] API: \"" + query + "\""));
    }

    private static void task62Backpressure() {
        title("6.2 buffer() and Flowable backpressure");

        Observable<String> events = Observable.fromArray(
                "LOGIN:user1", "CLICK:btn_buy", "VIEW:product_42",
                "LOGIN:user2", "LOGOUT:user1", "CLICK:btn_cart",
                "VIEW:product_7", "LOGIN:user3", "CLICK:btn_pay",
                "LOGOUT:user2", "LOGIN:user4", "VIEW:product_1"
        );

        AtomicInteger batchNumber = new AtomicInteger();
        AtomicInteger totalEvents = new AtomicInteger();
        events
                .buffer(5)
                .blockingSubscribe(batch -> {
                    totalEvents.addAndGet(batch.size());
                    System.out.println("[DB] Batch INSERT #" + batchNumber.incrementAndGet() + ": " + batch);
                });
        System.out.println("(+) Total events: " + totalEvents.get());

        AtomicInteger received = new AtomicInteger();
        Flowable<Integer> fastProducer = Flowable.create(emitter -> {
            for (int i = 1; i <= 1_000; i++) {
                if (emitter.isCancelled()) {
                    return;
                }
                emitter.onNext(i);
            }
            emitter.onComplete();
        }, io.reactivex.rxjava3.core.BackpressureStrategy.DROP);

        fastProducer
                .observeOn(Schedulers.computation(), false, 10)
                .blockingSubscribe(item -> {
                    received.incrementAndGet();
                    Thread.sleep(2);
                });

        int dropped = 1_000 - received.get();
        System.out.println("[Flowable] Received: " + received.get());
        System.out.println("[Flowable] Dropped: " + dropped);
        System.out.println("(!) DROP: slow consumer could not process all items");
    }

    private static void task71ErrorRecovery() {
        title("7.1 onErrorReturn() and onErrorResumeNext()");

        System.out.println("A. onErrorReturn:");
        currencyService()
                .onErrorReturn(error -> "Fallback rate: USD -> UAH: 41.00")
                .blockingSubscribe(System.out::println);

        System.out.println("B. onErrorResumeNext:");
        currencyService()
                .onErrorResumeNext(error -> Observable.just(
                        "JPY -> UAH: 0.27",
                        "PLN -> UAH: 10.30"
                ))
                .blockingSubscribe(System.out::println);
    }

    private static Observable<String> currencyService() {
        return Observable.create(emitter -> {
            emitter.onNext("USD -> UAH: 41.50");
            emitter.onNext("EUR -> UAH: 44.20");
            emitter.onError(new RuntimeException("Currency service unavailable"));
            emitter.onNext("GBP -> UAH: 52.10");
        });
    }

    private static void task72RetryBackoff() {
        title("7.2 retryWhen() with exponential backoff");

        AtomicInteger attemptCount = new AtomicInteger();
        Observable<String> unstableApiCall = Observable.create(emitter -> {
            int attempt = attemptCount.incrementAndGet();
            System.out.println("[HTTP] Attempt #" + attempt);

            if (attempt < 4) {
                emitter.onError(new IOException("Connection timeout"));
            } else {
                emitter.onNext("(+) API response: {status: 'ok', data: [...]}");
                emitter.onComplete();
            }
        });

        unstableApiCall
                .retryWhen(errors -> errors
                        .zipWith(Observable.range(1, 4), (error, retry) -> retry)
                        .flatMap(retry -> {
                            if (retry >= 4) {
                                return Observable.error(new IOException("Retries exhausted"));
                            }
                            long delaySeconds = (long) Math.pow(2, retry - 1);
                            System.out.println("Wait " + delaySeconds + " second(s)...");
                            return Observable.timer(delaySeconds, TimeUnit.SECONDS);
                        }))
                .blockingSubscribe(
                        System.out::println,
                        error -> System.out.println("Failed: " + error.getMessage())
                );
    }

    private static void title(String text) {
        System.out.println();
        System.out.println("=== " + text + " ===");
    }

    private static void log(String operation, String value) {
        System.out.println("[" + Thread.currentThread().getName() + "] " + operation + ": " + value);
    }

    private static void printDuration(String label, long startNanos) {
        long elapsedMillis = Duration.ofNanos(System.nanoTime() - startNanos).toMillis();
        System.out.println(label + ": ~" + elapsedMillis + " ms");
    }
}
