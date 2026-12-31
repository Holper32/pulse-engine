package pipeline;

import buffer.BoundedRingBuffer;
import service.ShutdownUtils;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

public class IngestionGateway<T> implements AutoCloseable {
    private static final ThreadLocal<String> TRACE_ID = new ThreadLocal<>();

    private final BoundedRingBuffer<T> buffer;
    private final Semaphore rateLimiter = new Semaphore(10);
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public IngestionGateway(BoundedRingBuffer<T> buffer) {
        this.buffer = buffer;
    }

    public void ingest(T event, String traceId) {
        Objects.requireNonNull(event, "Событие не может быть null");
        Objects.requireNonNull(traceId, "Trace ID не может быть null");
        executor.execute(() -> {
            TRACE_ID.set(traceId);
            try {
                rateLimiter.acquire();
                try {
                    Thread.sleep(50);
                    System.out.println("[" + TRACE_ID.get() + "] принято: " + event);
                } finally {
                    rateLimiter.release();
                }
                buffer.put(event);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                TRACE_ID.remove();
            }
        });
    }

    @Override
    public void close() {
        executor.close();
    }
    public void shutdown(long timeout, TimeUnit unit) {
        ShutdownUtils.shutdownGracefully(executor, timeout, unit);
    }
}
