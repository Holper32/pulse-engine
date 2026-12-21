package model;

import java.util.concurrent.locks.ReentrantLock;

public class Account {

    public long getId() {
        return id;
    }

    private final long id;
    private long balance;
    private final ReentrantLock reentrantLock=new ReentrantLock();

    public Account(long id, long balance) {
        this.id = id;
        this.balance = balance;
    }

    public void lock(){
        reentrantLock.lock();
    }
    public void unlock(){
        reentrantLock.unlock();
    }
    public void debit(long amount){
        reentrantLock.lock();
        try {
            this.balance=balance+amount;
        }finally {
            reentrantLock.unlock();
        }
    }
    public void credit(long amount){
        reentrantLock.lock();
        try {
            this.balance=balance-amount;
        }finally {
            reentrantLock.unlock();
        }
    }
    public long getBalance() {
        reentrantLock.lock();
        try {
            return balance;
        }finally {
            reentrantLock.unlock();
        }
    }

}
