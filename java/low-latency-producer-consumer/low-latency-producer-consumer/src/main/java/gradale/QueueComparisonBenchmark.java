package gradale;

import org.openjdk.jmh.annotations.*;
import java.util.concurrent.TimeUnit;

@State(Scope.Group)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(1)
public class QueueComparisonBenchmark {

    private WaitNotifyQueue wnQueue;
    private VolatileSpinQueue vsQueue;
    private VarHandleQueue vhQueue;
    private UltraLowLatencyQueue ullQueue;

    @Setup
    public void setup() {
        wnQueue = new WaitNotifyQueue();
        vsQueue = new VolatileSpinQueue();
        vhQueue = new VarHandleQueue();
        ullQueue = new UltraLowLatencyQueue();
    }

    @Benchmark
    @Group("WaitNotify")
    public void produceWN() throws InterruptedException { wnQueue.produce(42); }
    @Benchmark
    @Group("WaitNotify")
    public long consumeWN() throws InterruptedException { return wnQueue.consume(); }

    @Benchmark
    @Group("VolatileSpin")
    public void produceVS() { vsQueue.produce(42); }
    @Benchmark
    @Group("VolatileSpin")
    public long consumeVS() { return vsQueue.consume(); }

    @Benchmark
    @Group("VarHandle")
    public void produceVH() { vhQueue.produce(42); }
    @Benchmark
    @Group("VarHandle")
    public long consumeVH() { return vhQueue.consume(); }

    @Benchmark
    @Group("Ultra")
    public void produceUltra() { ullQueue.produce(42); }
    @Benchmark
    @Group("Ultra")
    public long consumeUltra() {
        // Note: Ultra requires tracking sequence
        return ullQueue.consume(ullCursor++);
    }

    private long ullCursor = -1;
}
