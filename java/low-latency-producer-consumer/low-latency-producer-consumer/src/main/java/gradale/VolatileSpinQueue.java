package gradale;

public class VolatileSpinQueue {
    private long data;
    private volatile boolean flag = false; // memory barrier

    public void produce(long value) {
        while (flag) {} // Busy-spin: waait for free
        data = value;
        flag = true; // Store-Store Barrier: data are visible after write
    }

    public long consume() {
        while (!flag) {} // Busy-spin: checking cache
        long result = data;
        flag = false; // Load-Load Barrier
        return result;
    }
}
