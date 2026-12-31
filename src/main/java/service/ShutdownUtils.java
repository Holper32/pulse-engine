package service;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

public final class ShutdownUtils {
    private ShutdownUtils() {
    }

    public static void shutdownGracefully(ExecutorService executor, long timeout, TimeUnit unit) {
        Objects.requireNonNull(executor, "Исполнитель не может быть null");
        Objects.requireNonNull(unit, "Единица времени не может быть null");

        executor.shutdown();
        try {
            if (!executor.awaitTermination(timeout, unit)){
                executor.shutdownNow();
                if (!executor.awaitTermination(timeout, unit)){
                    System.err.println("Не удалось завершить выполнение задач в течение " + timeout + " " + unit + " с помощью shutdownNow()");
                }
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}