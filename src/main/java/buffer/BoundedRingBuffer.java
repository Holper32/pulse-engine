package buffer;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class BoundedRingBuffer<T> {
    private final Object[] buffer;
    private int head;
    private int tail;
    private int count;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final Condition notFull = lock.newCondition();

    public BoundedRingBuffer(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("размер должен быть больше 0");
        }
        this.buffer = new Object[capacity];
    }

    public void put(T item) throws InterruptedException {
        Objects.requireNonNull(item);
        lock.lockInterruptibly();
        try {
            while (count==buffer.length){
                notFull.await();
            }
            buffer[tail]=item;
            tail=(tail+1)%buffer.length;
            count++;
            notEmpty.signal();
        }finally {
            lock.unlock();
        }
    }

    public T take() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (count==0){
                notEmpty.await();
            }
            @SuppressWarnings("unchecked")
            T item = (T) buffer[head];
            buffer[head] = null;
            head = (head + 1) % buffer.length;
            count--;
            notFull.signal();
            return item;
        }finally {
            lock.unlock();
        }
    }

    public boolean offer(T item, long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(item);
        Objects.requireNonNull(unit);
        lock.lockInterruptibly();
        long nanos = unit.toNanos(timeout);
        try {
            while (count==buffer.length){
                if (nanos<=0){
                    return false;
                }
                nanos=notFull.awaitNanos(nanos);
            }
            buffer[tail]=item;
            tail=(tail+1)%buffer.length;
            count++;
            notEmpty.signal();
            return true;
        }finally {
            lock.unlock();
        }
    }

    public T poll(long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(unit);
        long nanos = unit.toNanos(timeout);
        lock.lockInterruptibly();
        try {
            while (count == 0) {
                if (nanos <= 0L) {
                    return null;
                }
                nanos = notEmpty.awaitNanos(nanos);
            }
            @SuppressWarnings("unchecked")
            T item = (T) buffer[head];
            buffer[head] = null;
            head = (head + 1) % buffer.length;
            count--;
            notFull.signal();
            return item;
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return count;
        }finally {
            lock.unlock();
        }
    }
}
