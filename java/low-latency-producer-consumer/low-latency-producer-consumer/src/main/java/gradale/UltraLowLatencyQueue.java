package gradale;

import sun.misc.Unsafe;
import java.lang.reflect.Field;

public class UltraLowLatencyQueue {
    private static final Unsafe UNSAFE;
    private static final long CURSOR_OFFSET;
    private static final int BUFFER_SIZE = 1024; // Must be power of 2
    private static final int MASK = BUFFER_SIZE - 1;

    static {
        try {
            Field f = Unsafe.class.getDeclaredField("theUnsafe");
            f.setAccessible(true);
            UNSAFE = (Unsafe) f.get(null);
            CURSOR_OFFSET = UNSAFE.objectFieldOffset(
                    UltraLowLatencyQueue.class.getDeclaredField("cursor"));
        } catch (Exception e) { throw new RuntimeException(e); }
    }

    // --- PADDING to prevent False Sharing (L1/L2 cache lines are 64 bytes) ---
    protected long p1, p2, p3, p4, p5, p6, p7;

    // The shared counter (Barrier)
    private volatile long cursor = -1;

    // --- PADDING after the volatile field ---
    protected long p8, p9, p10, p11, p12, p13, p14;

    private final long[] buffer = new long[BUFFER_SIZE];

    /**
     * Producer side: Writes data and updates the barrier
     */
    public void produce(long value) {
        long current = cursor;
        long next = current + 1;

        // In a real system, we'd check if (next - consumerSequence < BUFFER_SIZE)
        // to prevent overwriting unread data.

        // Write data to the buffer (Plain write)
        buffer[(int) (next & MASK)] = value;

        // Store-Store Barrier: Use putOrderedLong (lazySet)
        // It ensures the data above is visible BEFORE the cursor update.
        // It's cheaper than a full volatile write (no 'lock' prefix on x86).
        UNSAFE.putOrderedLong(this, CURSOR_OFFSET, next);
    }

    /**
     * Consumer side: Busy-spins on the barrier to get data
     */
    public long consume(long lastReadSequence) {
        long nextToRead = lastReadSequence + 1;

        // Busy-spin (Polling): No Thread.sleep or wait/notify
        // Consumes 100% CPU for sub-microsecond latency.
        while (cursor < nextToRead) {
            // Optional: Thread.onSpinWait() for Java 9+
            // to hint CPU about the spin loop.
            Thread.onSpinWait();
        }

        // Load-Load Barrier: The volatile read of 'cursor' ensures
        // that we see the data written by the producer.
        return buffer[(int) (nextToRead & MASK)];
    }
}
