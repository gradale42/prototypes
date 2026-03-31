# TODO: Producer-Consumer Refinements

## 1. Safety & Robustness (Edge Cases)
- [ ] **Overflow Protection**: Add a `tryProduce` method to `UltraLowLatencyQueue` that returns `false` instead of overwriting unread data if the Consumer falls behind (Backpressure).
- [ ] **Graceful Shutdown**: Implement a `poison pill` pattern or a `volatile boolean running` flag to allow threads to exit the `BusySpin` loops cleanly without using `Thread.interrupt()`.

## 2. Low-Level Optimizations
- [ ] **CPU Hinting**: Integrate `Thread.onSpinWait()` (Java 9+) into all `while` loops in `VolatileSpinQueue` and `VarHandleQueue` to reduce power consumption and improve exit latency on modern Intel/AMD CPUs.
- [ ] **Dynamic Batching**: Optimize the Consumer in `UltraLowLatencyQueue` to read multiple available events (Batching) if the `cursor` has moved significantly past the current `lastReadSequence`.

## 3. Advanced Benchmarking
- [ ] **Jitter Analysis (P99.99)**: Update JMH parameters to use `-prof gc` and `-prof perfnorm` to track cache misses and branch mispredictions during the Producer-Consumer handoff.
- [ ] **Coordinated Omission Check**: Implement a benchmark that accounts for "Coordinated Omission" to ensure we are measuring the true service time, not just the "happy path."

## 4. Hardware Alignment
- [ ] **Hyper-threading Check**: Add a startup check using `Affinity` to ensure the Producer and Consumer are not sharing the same Physical Core (SMT/Hyper-threading), which causes execution unit contention.
