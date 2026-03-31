use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

// Priority task wrapper
struct PriorityJob {
    priority: u32,
    job: Box<dyn FnOnce() + Send + 'static>,
}

// Implement PartialEq based on priority only (since jobs can't be compared)
impl PartialEq for PriorityJob {
    fn eq(&self, other: &Self) -> bool {
        self.priority == other.priority
    }
}

impl Eq for PriorityJob {}

// Implement Ord for BinaryHeap (higher priority value = higher priority)
impl Ord for PriorityJob {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.priority.cmp(&other.priority)
    }
}

impl PartialOrd for PriorityJob {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

// Priority queue backed by BinaryHeap instead of standard channel
struct PriorityQueue {
    queue: Mutex<BinaryHeap<Reverse<PriorityJob>>>,
    condvar: Condvar,
    shutdown: Mutex<bool>,
    capacity: usize,
}

impl PriorityQueue {
    fn new(capacity: usize) -> Self {
        PriorityQueue {
            queue: Mutex::new(BinaryHeap::new()),
            condvar: Condvar::new(),
            shutdown: Mutex::new(false),
            capacity,
        }
    }

    // Add a task to the queue (blocking if full)
    fn push(&self, job: Box<dyn FnOnce() + Send + 'static>, priority: u32) {
        let mut queue = self.queue.lock().unwrap();

        // Wait if queue is full
        while queue.len() >= self.capacity {
            queue = self.condvar.wait(queue).unwrap();
        }

        queue.push(Reverse(PriorityJob { priority, job }));
        // Wake up a sleeping worker
        self.condvar.notify_one();
    }

    // Try to add a task (non-blocking, returns job if queue is full)
    fn try_push(&self, job: Box<dyn FnOnce() + Send + 'static>, priority: u32) -> Result<(), Box<dyn FnOnce() + Send + 'static>> {
        let mut queue = self.queue.lock().unwrap();

        if queue.len() >= self.capacity {
            Err(job)
        } else {
            queue.push(Reverse(PriorityJob { priority, job }));
            self.condvar.notify_one();
            Ok(())
        }
    }

    // Pop the highest priority task (blocking), returns None on shutdown
    fn pop(&self) -> Option<Box<dyn FnOnce() + Send + 'static>> {
        let mut queue = self.queue.lock().unwrap();

        // Wait until there is a task available or shutdown is signaled
        loop {
            // Check if we have tasks
            if !queue.is_empty() {
                let job = queue.pop().map(|Reverse(job)| job.job);
                // Notify waiting push operations that space is available
                self.condvar.notify_one();
                return job;
            }

            // Check if shutdown is signaled
            let shutdown = self.shutdown.lock().unwrap();
            if *shutdown {
                return None;
            }
            drop(shutdown);

            // Wait for notification
            queue = self.condvar.wait(queue).unwrap();
        }
    }

    // Check if queue is empty without blocking
    fn is_empty(&self) -> bool {
        self.queue.lock().unwrap().is_empty()
    }

    // Signal shutdown
    fn signal_shutdown(&self) {
        let mut shutdown = self.shutdown.lock().unwrap();
        *shutdown = true;
        // Notify all waiting workers and push operations
        self.condvar.notify_all();
    }
}

struct ThreadPool {
    workers: Vec<Worker>,
    queue: Arc<PriorityQueue>,
    active_workers: Arc<AtomicUsize>,
}

impl ThreadPool {
    fn new(size: usize, capacity: usize) -> Self {
        let queue = Arc::new(PriorityQueue::new(capacity));
        let workers = Vec::new();
        let active_workers = Arc::new(AtomicUsize::new(0));

        let mut pool = ThreadPool {
            workers,
            queue: Arc::clone(&queue),
            active_workers: Arc::clone(&active_workers),
        };

        for id in 0..size {
            pool.spawn_worker(id);
        }
        pool
    }

    fn spawn_worker(&mut self, id: usize) {
        let queue = Arc::clone(&self.queue);
        let active = Arc::clone(&self.active_workers);

        let handle = thread::spawn(move || {
            loop {
                // Pop returns None when shutdown is signaled and queue is empty
                if let Some(job) = queue.pop() {
                    println!("Worker {} got a job with priority", id);

                    // Increment active counter
                    active.fetch_add(1, Ordering::SeqCst);

                    // Isolate execution with catch_unwind to handle panics
                    let _ = catch_unwind(AssertUnwindSafe(|| job()));

                    // Decrement active counter
                    active.fetch_sub(1, Ordering::SeqCst);
                } else {
                    // pop() returned None, means shutdown is signaled
                    println!("Worker {} shutting down", id);
                    break;
                }
            }
        });

        self.workers.push(Worker { id, thread: Some(handle) });
    }

    fn add_worker(&mut self) {
        let new_id = self.workers.len();
        self.spawn_worker(new_id);
    }

    fn execute<F>(&self, f: F, priority: u32)
    where
        F: FnOnce() + Send + 'static,
    {
        self.queue.push(Box::new(f), priority);
    }

    // Non-blocking execute - returns the closure if queue is full
    fn try_execute<F>(&self, f: F, priority: u32) -> Result<(), Box<dyn FnOnce() + Send + 'static>>
    where
        F: FnOnce() + Send + 'static,
    {
        self.queue.try_push(Box::new(f), priority)
    }

    pub fn active_count(&self) -> usize {
        self.active_workers.load(Ordering::SeqCst)
    }

    pub fn worker_count(&self) -> usize {
        self.workers.len()
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        println!("Initiating graceful shutdown of thread pool");

        // Signal shutdown in the queue
        self.queue.signal_shutdown();

        println!("Shutting down all workers");

        for worker in &mut self.workers {
            println!("Shutting down worker {}", worker.id);

            if let Some(thread) = worker.thread.take() {
                thread.join().unwrap();
            }
        }
    }
}

struct Worker {
    id: usize,
    thread: Option<thread::JoinHandle<()>>,
}


#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::sync::{mpsc, Mutex};
    use std::time::Duration;
    use super::*;

    #[test]
    fn test_priority_scheduling() {
        let pool = ThreadPool::new(1, 10); // 1 worker, queue capacity 10
        let execution_order = Arc::new(Mutex::new(Vec::new()));

        // Submit tasks with different priorities (higher number = higher priority)
        for (task_id, priority) in &[(1, 5), (2, 10), (3, 1), (4, 8)] {
            let order = Arc::clone(&execution_order);
            let task_id = *task_id;
            pool.execute(move || {
                thread::sleep(Duration::from_millis(50)); // Simulate work
                order.lock().unwrap().push(task_id);
                println!("Task {} executed", task_id);
            }, *priority);
        }

        // Wait for all tasks to complete
        thread::sleep(Duration::from_millis(500));

        // Check execution order - higher priority tasks should execute first
        let order = execution_order.lock().unwrap();
        println!("Execution order: {:?}", *order);

        // Task 2 (priority 10) should come first
        assert_eq!(order[0], 2, "Highest priority task (2) should execute first");
        // Task 4 (priority 8) should come second
        assert_eq!(order[1], 4, "Second priority task (4) should execute second");
    }

    #[test]
    fn test_basic_priority_execution() {
        let pool = ThreadPool::new(2, 10);
        let (result_tx, result_rx) = mpsc::channel();

        // Send 5 tasks with different priorities
        for i in 0..5 {
            let tx = result_tx.clone();
            let priority = (5 - i) as u32;
            pool.execute(move || {
                tx.send(i).unwrap();
            }, priority);
        }

        // Drop tx to allow recv to finish
        drop(result_tx);

        // Collect results
        let mut results = Vec::new();
        while let Ok(task_id) = result_rx.recv() {
            results.push(task_id);
        }

        assert_eq!(results.len(), 5, "All tasks should be executed");
    }

    #[test]
    fn test_monitoring_with_priority_queue() {
        let pool = ThreadPool::new(2, 10);

        // Initially no active workers
        assert_eq!(pool.active_count(), 0);

        // Submit tasks with priorities
        for i in 0..4 {
            pool.execute(move || {
                thread::sleep(Duration::from_millis(200));
                println!("Task {} completed", i);
            }, i as u32);
        }

        // Wait a bit and check that workers are active
        thread::sleep(Duration::from_millis(100));
        let active = pool.active_count();
        assert!(active >= 1, "At least one worker should be active");

        // Wait for tasks to finish
        thread::sleep(Duration::from_millis(500));
        assert_eq!(pool.active_count(), 0, "No workers should be active after task completion");
    }

    #[test]
    fn test_panic_resilience_with_priority() {
        let pool = ThreadPool::new(2, 10);
        let (result_tx, result_rx) = mpsc::channel();

        // Send a task with high priority that panics
        pool.execute(|| {
            panic!("Intentional panic in high priority task");
        }, 100);

        // Send a normal task with lower priority that should still execute
        let tx = result_tx.clone();
        pool.execute(move || {
            tx.send("Normal task completed".to_string()).unwrap();
        }, 10);

        // Check that the normal task still completes despite the panic
        match result_rx.recv_timeout(Duration::from_millis(1000)) {
            Ok(msg) => {
                assert_eq!(msg, "Normal task completed");
                println!("Task completed successfully despite earlier panic");
            },
            Err(_) => panic!("Normal task did not complete"),
        }
    }

    #[test]
    fn test_drop_shutdown_with_priority_queue() {
        let completion_flag = Arc::new(AtomicBool::new(false));
        let flag_clone = Arc::clone(&completion_flag);

        {
            let pool = ThreadPool::new(2, 10);

            // Execute a task
            pool.execute(move || {
                thread::sleep(Duration::from_millis(100));
                flag_clone.store(true, AtomicOrdering::Relaxed);
            }, 50);

            // Wait a bit
            thread::sleep(Duration::from_millis(50));
            // Pool drops here
        }

        // Verify task completed before shutdown
        thread::sleep(Duration::from_millis(200));
        assert!(completion_flag.load(AtomicOrdering::Relaxed),
                "Task should complete before shutdown");
    }

    #[test]
    fn test_high_priority_executes_first() {
        let pool = ThreadPool::new(1, 10);
        let execution_order = Arc::new(Mutex::new(Vec::new()));

        // Submit low priority task first
        let order = Arc::clone(&execution_order);
        pool.execute(move || {
            order.lock().unwrap().push("low");
        }, 1);

        // Submit high priority task second
        let order = Arc::clone(&execution_order);
        pool.execute(move || {
            order.lock().unwrap().push("high");
        }, 100);

        // Wait for execution
        thread::sleep(Duration::from_millis(300));

        let order = execution_order.lock().unwrap();
        // High priority task should execute first despite being submitted second
        assert_eq!(order[0], "high", "High priority task should execute first");
        assert_eq!(order[1], "low", "Low priority task should execute second");
    }

    #[test]
    fn test_try_execute_with_full_queue() {
        let pool = ThreadPool::new(1, 1); // 1 worker, queue capacity 1
        let task_count = Arc::new(AtomicUsize::new(0));
        let count_clone = Arc::clone(&task_count);

        // Fill the queue with a long-running task
        pool.execute(move || {
            thread::sleep(Duration::from_millis(500)); // Long task
            count_clone.fetch_add(1, Ordering::SeqCst);
        }, 10);

        // Try to execute another task - should succeed since queue has space
        let count_clone2 = Arc::clone(&task_count);
        match pool.try_execute(move || {
            count_clone2.fetch_add(1, Ordering::SeqCst);
        }, 5) {
            Ok(()) => println!("Task added successfully"),
            Err(_) => panic!("Queue should have space"),
        }

        // Try to execute third task - queue should be full now
        match pool.try_execute(move || {
            // This should not execute
        }, 1) {
            Ok(()) => panic!("Queue should be full"),
            Err(_) => println!("Queue is full, task rejected (backpressure applied)"),
        }

        // Wait for tasks to complete
        thread::sleep(Duration::from_millis(600));
        assert_eq!(task_count.load(Ordering::SeqCst), 2, "Both tasks should have executed");
    }
}
