package service;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicStampedReference;
import java.util.concurrent.locks.StampedLock;

public class MarketDataCache {

    public record Quote(BigDecimal bid, BigDecimal ask) {}

    private static final VarHandle HANDLE;
    static {
        try {
            HANDLE = MethodHandles.lookup().findVarHandle(MarketDataCache.class, "active", boolean.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final Map<String, Quote> quotes = new HashMap<>(128);
    private final StampedLock stampedLock = new StampedLock();
    private final AtomicStampedReference<Quote> latestSnapshot =
            new AtomicStampedReference<>(null, 0);

    @SuppressWarnings("FieldMayBeFinal")
    private boolean active = true;

    public Optional<Quote> getQuote(String ticker) {
        Objects.requireNonNull(ticker, "Тикер не может быть null");
        if (!isActive()) {
            return Optional.empty();
        }
        long stamp = stampedLock.tryOptimisticRead();
        Quote quote = (stamp != 0L) ? quotes.get(ticker) : null;
        if (!stampedLock.validate(stamp)) {
            stamp = stampedLock.readLock();
            try {
                quote = quotes.get(ticker);
            } finally {
                stampedLock.unlockRead(stamp);
            }
        }
        return Optional.ofNullable(quote);
    }

    public boolean updateIfChanged(String ticker, BigDecimal bid, BigDecimal ask) {
        Objects.requireNonNull(ticker, "Тикер не может быть null");
        Objects.requireNonNull(bid, "Цена bid не может быть null");
        Objects.requireNonNull(ask, "Цена ask не может быть null");
        if (bid.compareTo(BigDecimal.ZERO) < 0 || ask.compareTo(BigDecimal.ZERO) < 0) {
            throw new IllegalArgumentException("Цены не могут быть отрицательными");
        }
        if (bid.compareTo(ask) > 0) {
            throw new IllegalArgumentException("Цена bid не может быть больше ask");
        }
        if (!isActive()) {
            return false;
        }

        long stamp = stampedLock.readLock();
        try {
            while (true) {
                Quote current = quotes.get(ticker);
                if (current != null
                        && current.bid().compareTo(bid) == 0
                        && current.ask().compareTo(ask) == 0) {
                    return false;
                }
                long writeStamp = stampedLock.tryConvertToWriteLock(stamp);
                if (writeStamp != 0L) {
                    stamp = writeStamp;
                    Quote newQuote = new Quote(bid, ask);
                    quotes.put(ticker, newQuote);
                    int[] version = new int[1];
                    Quote prev;
                    do {
                        prev = latestSnapshot.get(version);
                    } while (!latestSnapshot.compareAndSet(prev, newQuote, version[0], version[0] + 1));
                    return true;
                }
                stampedLock.unlockRead(stamp);
                stamp = stampedLock.writeLock();
            }
        } finally {
            stampedLock.unlock(stamp);
        }
    }

    public Quote getLatestSnapshot(int[] stampHolder) {
        return latestSnapshot.get(stampHolder);
    }

    public boolean isActive() {
        return (boolean) HANDLE.getAcquire(this);
    }

    public void setActive(boolean value) {
        HANDLE.setRelease(this, value);
    }
}
