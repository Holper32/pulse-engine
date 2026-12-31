package simulate;

import buffer.BoundedRingBuffer;
import model.Account;
import model.RawOrder;
import pipeline.EnrichmentPipeline;
import pipeline.IngestionGateway;
import service.LedgerService;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class SimulationEngine implements AutoCloseable {

    private static final int GENERATORS_COUNT = 32;
    private static final int ROUNDS = 5;
    private static final int OPS_PER_ROUND = 20_000;
    private static final int OPS_PER_GENERATOR_PER_ROUND = OPS_PER_ROUND / GENERATORS_COUNT; // ровно 625
    private static final int CONSUMERS_COUNT = 4;

    private final BoundedRingBuffer<RawOrder> buffer;
    private final IngestionGateway<RawOrder> gateway;
    private final EnrichmentPipeline enrichment;
    private final LedgerService ledgerService;
    private final List<Account> accounts;
    private final long initialEmission;

    private final AtomicBoolean inputClosed = new AtomicBoolean(false);
    private final CountDownLatch consumersDone = new CountDownLatch(CONSUMERS_COUNT);

    public SimulationEngine(List<Account> accounts) {
        if (accounts == null || accounts.size() < 2) {
            throw new IllegalArgumentException("Нужно минимум 2 счёта");
        }
        this.buffer = new BoundedRingBuffer<>(200);
        this.gateway = new IngestionGateway<>(buffer);
        this.enrichment = new EnrichmentPipeline();
        this.ledgerService = new LedgerService();
        this.accounts = List.copyOf(accounts);
        this.initialEmission = calculateTotalBalance();
    }

    public void runSimulation() throws Exception {
        System.out.println("=== ЗАПУСК СИМУЛЯЦИИ ===");
        System.out.println("Начальная эмиссия: " + initialEmission);

        startConsumers();

        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch finishGate = new CountDownLatch(GENERATORS_COUNT);

        AtomicInteger roundCounter = new AtomicInteger(1);
        CyclicBarrier roundBarrier = new CyclicBarrier(GENERATORS_COUNT, () -> {
            int round = roundCounter.getAndIncrement();
            long totalBalance = calculateTotalBalance();
            boolean ok = totalBalance == initialEmission;
            System.out.printf("[CYCLIC BARRIER] Раунд %d (%d опер.): баланс = %d, эмиссия = %d (%s)%n",
                    round, round * OPS_PER_ROUND, totalBalance, initialEmission, ok ? "OK" : "ОШИБКА");
            if (!ok) {
                IllegalStateException err = new IllegalStateException(
                        "Нарушен инвариант на раунде " + round + ": баланс=" + totalBalance + ", эмиссия=" + initialEmission
                );
                failure.compareAndSet(null, err);
                throw err;
            }
        });

        List<Thread> auditors = new ArrayList<>();
        Phaser auditorPhaser = startAuditors(auditors);

        List<Thread> generators = new ArrayList<>();
        int accountsCount = accounts.size();
        for (int i = 0; i < GENERATORS_COUNT; i++) {
            int genId = i;
            Thread generator = new Thread(() -> {
                try {
                    startGate.await();
                    for (int round = 0; round < ROUNDS; round++) {
                        for (int op = 0; op < OPS_PER_GENERATOR_PER_ROUND; op++) {
                            long opId = genId * 100_000L + round * 1_000L + op;
                            RawOrder order = new RawOrder("ord-" + opId, genId, "USD");
                            gateway.ingest(order, "trace-" + opId);

                            Account from = accounts.get((genId + op) % accountsCount);
                            Account to = accounts.get((genId + op + 1) % accountsCount);
                            ledgerService.transfer(from, to, 10L);
                        }
                        roundBarrier.await();
                    }
                } catch (BrokenBarrierException e) {
                    failure.compareAndSet(null, e);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failure.compareAndSet(null, e);
                } finally {
                    finishGate.countDown();
                }
            }, "generator-" + genId);
            generators.add(generator);
            generator.start();
        }

        try {
            startGate.countDown();

            auditorPhaser.arriveAndAwaitAdvance();
            auditorPhaser.arriveAndAwaitAdvance();

            auditorPhaser.register();
            Thread newAuditor = new Thread(() -> {
                try {
                    System.out.println("[New-Auditor] Подключился на Фазу 3");
                    auditorPhaser.arriveAndAwaitAdvance();
                } finally {
                    auditorPhaser.arriveAndDeregister();
                }
            }, "auditor-new");
            auditors.add(newAuditor);
            newAuditor.start();

            auditorPhaser.arriveAndAwaitAdvance();
            auditorPhaser.arriveAndDeregister();

            finishGate.await();
            for (Thread auditor : auditors) {
                auditor.join();
            }

            if (failure.get() != null) {
                throw new IllegalStateException("Симуляция упала с ошибкой", failure.get());
            }

            System.out.printf("Успешных переводов: %d, отклонённых: %d, оборот: %d%n",
                    ledgerService.getSuccessfulTransfers(),
                    ledgerService.getRejectedTransfers(),
                    ledgerService.getTotalTurnover());
        } finally {
            gracefulShutdown();
        }
    }

    private void startConsumers() {
        for (int i = 0; i < CONSUMERS_COUNT; i++) {
            Thread consumer = new Thread(() -> {
                try {
                    while (true) {
                        boolean closed = inputClosed.get();
                        RawOrder order = buffer.poll(100, TimeUnit.MILLISECONDS);
                        if (order != null) {
                            enrichment.enrich(order);
                        } else if (closed) {
                            break;
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    consumersDone.countDown();
                }
            }, "consumer-" + i);
            consumer.start();
        }
    }

    private Phaser startAuditors(List<Thread> auditors) {
        Phaser phaser = new Phaser(1); // Main
        for (int i = 0; i < 4; i++) {
            phaser.register();
            int id = i;
            Thread auditor = new Thread(() -> {
                boolean deregistered = false;
                try {
                    System.out.printf("[Auditor-%d] Фаза 1%n", id);
                    phaser.arriveAndAwaitAdvance();

                    System.out.printf("[Auditor-%d] Фаза 2%n", id);
                    if (id < 2) {
                        System.out.printf("[Auditor-%d] Досрочно выходит после Фазы 2%n", id);
                        phaser.arriveAndDeregister();
                        deregistered = true;
                        return;
                    }
                    phaser.arriveAndAwaitAdvance();

                    System.out.printf("[Auditor-%d] Фаза 3%n", id);
                    phaser.arriveAndAwaitAdvance();
                } finally {
                    if (!deregistered) {
                        phaser.arriveAndDeregister();
                    }
                }
            }, "auditor-" + id);
            auditors.add(auditor);
            auditor.start();
        }
        return phaser;
    }

    private long calculateTotalBalance() {
        long sum = 0;
        for (Account account : accounts) {
            sum += account.getBalance();
        }
        return sum;
    }

    private void gracefulShutdown() {
        System.out.println("\n=== GRACEFUL SHUTDOWN ===");
        gateway.shutdown(5, TimeUnit.SECONDS);
        inputClosed.set(true);
        try {
            consumersDone.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        enrichment.shutdown(5, TimeUnit.SECONDS);
        System.out.println("Остановка завершена, в буфере осталось: " + buffer.size());
    }

    @Override
    public void close() {
        gracefulShutdown();
    }
}
