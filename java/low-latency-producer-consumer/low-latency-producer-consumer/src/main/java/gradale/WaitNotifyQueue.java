package gradale;

public class WaitNotifyQueue {
    private long data;
    private boolean available = false;

    public synchronized void produce(long value) throws InterruptedException {
        while (available) wait();
        data = value;
        available = true;
        notifyAll();
    }

    public synchronized long consume() throws InterruptedException {
        while (!available) wait();
        available = false;
        notifyAll();
        return data;
    }
}
