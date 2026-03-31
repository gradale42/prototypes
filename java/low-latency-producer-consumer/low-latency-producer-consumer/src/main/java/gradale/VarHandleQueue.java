package gradale;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

public class VarHandleQueue {
    private long data;
    private volatile int state = 0; // 0 - empty, 1 - full

    private static final VarHandle STATE_HANDLE;
    static {
        try {
            STATE_HANDLE = MethodHandles.lookup()
                    .findVarHandle(VarHandleQueue.class, "state", int.class);
        } catch (Exception e) { throw new RuntimeException(e); }
    }

    public void produce(long value) {
        while ((int) STATE_HANDLE.getAcquire(this) != 0) {}
        data = value;
        STATE_HANDLE.setRelease(this, 1); // light write barrier
    }

    public long consume() {
        while ((int) STATE_HANDLE.getAcquire(this) != 1) {}
        long result = data;
        STATE_HANDLE.setRelease(this, 0);
        return result;
    }
}
