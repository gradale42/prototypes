package gradale;

import org.junit.jupiter.api.Test;
import java.util.concurrent.*;
import static org.assertj.core.api.Assertions.assertThat;

public class QueueSmokeTest {

    @Test
    void testUltraLowLatencyQueue() throws Exception {
        UltraLowLatencyQueue queue = new UltraLowLatencyQueue();
        long expectedValue = 123456789L;

        Thread consumer = new Thread(() -> {
            long val = queue.consume(-1); // Wait for first element
            assertThat(val).isEqualTo(expectedValue);
        });
        consumer.start();

        Thread.sleep(100); // Ensure consumer is spinning
        queue.produce(expectedValue);

        consumer.join(1000);
        assertThat(consumer.isAlive()).isFalse();
    }

    @Test
    void testWaitNotifySequence() throws Exception {
        WaitNotifyQueue queue = new WaitNotifyQueue();
        int iterations = 100;

        ExecutorService executor = Executors.newFixedThreadPool(2);
        Future<Long> consumerFuture = executor.submit(() -> {
            long sum = 0;
            for (int i = 0; i < iterations; i++) sum += queue.consume();
            return sum;
        });

        for (int i = 0; i < iterations; i++) queue.produce(1);

        assertThat(consumerFuture.get(2, TimeUnit.SECONDS)).isEqualTo((long) iterations);
        executor.shutdown();
    }
}
