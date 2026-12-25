package pipeline;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class EnrichmentPipeline implements AutoCloseable {

    public record RawOrder(String id, long userId, String ticker) {
    }

    public record EnrichedOrder(
            String id,
            String tier,
            BigDecimal fee,
            BigDecimal rate,
            boolean degraded
    ) {
    }

    private record ClientProfile(String tier, BigDecimal fee) {
    }

    private static final long TIMEOUT_MS = 400;

    private final ThreadPoolExecutor executor;

    public EnrichmentPipeline() {
        AtomicInteger threadCounter = new AtomicInteger(1);
        ThreadFactory threadFactory = runnable ->
                new Thread(runnable, "enrichment-" + threadCounter.getAndIncrement());

        this.executor = new ThreadPoolExecutor(
                4,
                8,
                60L,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(100),
                threadFactory,
                new ThreadPoolExecutor.CallerRunsPolicy()
        );
    }

    public CompletableFuture<EnrichedOrder> enrich(RawOrder order) {
        Objects.requireNonNull(order, "Заказ не может быть null");
        CompletableFuture<String> tierFuture =
                CompletableFuture.supplyAsync(() -> fetchTier(order.userId()), executor);

        CompletableFuture<ClientProfile> profileFuture =
                tierFuture.thenCompose(tier ->
                        CompletableFuture.supplyAsync(() -> fetchFee(tier), executor)
                                .thenApply(fee -> new ClientProfile(tier, fee)));

        CompletableFuture<BigDecimal> rateFuture =
                CompletableFuture.supplyAsync(() -> fetchRate(order.ticker), executor);
        return rateFuture
                .thenCombine(profileFuture, (rate, profile) ->
                        new EnrichedOrder(
                                order.id,
                                profile.tier,
                                profile.fee,
                                rate,
                                false
                        ))
                .orTimeout(TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .exceptionally(ex -> new EnrichedOrder(
                        order.id(),
                        "UNKNOWN",
                        BigDecimal.ZERO,
                        BigDecimal.ZERO,
                        true
                ));
    }

    private String fetchTier(long userId) {
        simulateIo(100);
        return userId % 2 == 0 ? "PRO" : "STANDARD";
    }

    private BigDecimal fetchFee(String tier) {
        simulateIo(100);
        return "PRO".equals(tier) ? new BigDecimal("0.01") : new BigDecimal("0.02");
    }

    private BigDecimal fetchRate(String ticker) {
        simulateIo(150);
        return "USD".equals(ticker) ? new BigDecimal("92.50") : new BigDecimal("100.00");
    }

    private void simulateIo(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Задача обогащения прервана", e);
        }
    }

    @Override
    public void close() {
        executor.close();
    }
}
