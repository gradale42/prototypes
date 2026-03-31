use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

#[allow(dead_code)]
enum Message {
    Task(Box<dyn FnOnce() + Send + 'static>),
    Quit,
}

// RAII guard to ensure the active counter is decremented even if the task panics
struct ActiveGuard {
    counter: Arc<AtomicUsize>,
}

impl ActiveGuard {
    fn new(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        ActiveGuard { counter }
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

struct ThreadPool {
    workers: Vec<Worker>,
    sender: mpsc::SyncSender<Message>, // Synchronous channel with bounded queue for backpressure
    receiver: Arc<Mutex<mpsc::Receiver<Message>>>,
    active_workers: Arc<AtomicUsize>, // Counter of busy workers
}

#[allow(dead_code)]
impl ThreadPool {
    fn new(size: usize, bound: usize) -> Self {
        // Create a bounded channel with task queue limit for backpressure
        let (tx, rx) = mpsc::sync_channel(bound);
        let rx = Arc::new(Mutex::new(rx));
        let workers = Vec::new();
        let active_workers = Arc::new(AtomicUsize::new(0));

        let mut pool = ThreadPool { workers, sender: tx, receiver: rx, active_workers: Arc::clone(&active_workers) };
        for id in 0..size {
            pool.spawn_worker(id);
        }
        pool
    }

    fn spawn_worker(&mut self, id: usize) {
        let rx = Arc::clone(&self.receiver);
        let active = Arc::clone(&self.active_workers);

        let handle = thread::spawn(move || loop {
            // Handle poisoned mutex by using into_inner
            let msg = match rx.lock() {
                Ok(lock) => lock.recv(),
                Err(poisoned) => poisoned.into_inner().recv(),
            };

            match msg {
                Ok(Message::Task(job)) => {
                    println!("Worker {} got a job", id);

                    // Create RAII guard - automatically increments counter
                    let _guard = ActiveGuard::new(Arc::clone(&active));

                    // Isolate execution with catch_unwind to handle panics
                    // Counter will be decremented even if panic occurs
                    let _ = catch_unwind(AssertUnwindSafe(|| job()));

                    // Guard is dropped here, counter is decremented
                }
                Ok(Message::Quit) | Err(_) => {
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

    fn remove_worker(&mut self) {
        if self.workers.pop().is_some() {
            let _ = self.sender.send(Message::Quit);
            println!("Sent Quit signal to one worker.");
        }
    }

    fn execute<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let job = Message::Task(Box::new(f));
        // This will block if the queue is full, creating backpressure
        let _ = self.sender.send(job);
    }

    // Non-blocking send that returns Err if queue is full
    fn try_execute<F>(&self, f: F) -> Result<(), Box<dyn FnOnce() + Send + 'static>>
    where
        F: FnOnce() + Send + 'static,
    {
        let job = Message::Task(Box::new(f));
        match self.sender.try_send(job) {
            Ok(()) => Ok(()),
            Err(mpsc::TrySendError::Full(Message::Task(boxed_f))) => Err(boxed_f),
            Err(mpsc::TrySendError::Full(_)) => panic!("Unexpected message type in full queue"),
            Err(mpsc::TrySendError::Disconnected(_)) => panic!("Channel disconnected"),
        }
    }

    // Method to check and replace dead workers
    fn check_and_replace_workers(&mut self) {
        let mut failed_ids = Vec::new();

        // 1. Find panicked threads
        for (i, worker) in self.workers.iter().enumerate() {
            if let Some(ref handle) = worker.thread {
                if handle.is_finished() {
                    failed_ids.push(i);
                }
            }
        }

        // 2. Replace them with new ones
        for i in failed_ids {
            println!("Worker {} crashed! Spawning replacement...", i);
            let rx = Arc::clone(&self.receiver);
            let active = Arc::clone(&self.active_workers);
            let new_handle = thread::spawn(move || {
                loop {
                    // Handle poisoned mutex:
                    let lock = match rx.lock() {
                        Ok(guard) => guard,
                        Err(poisoned) => poisoned.into_inner(), // Ignore poisoning
                    };

                    match lock.recv() {
                        Ok(Message::Task(job)) => {
                            // Use RAII guard for accurate monitoring
                            let _guard = ActiveGuard::new(Arc::clone(&active));
                            let _ = catch_unwind(AssertUnwindSafe(|| job()));
                        }
                        _ => break,
                    }
                }
            });
            self.workers[i].thread = Some(new_handle);
        }
    }

    pub fn active_count(&self) -> usize {
        self.active_workers.load(Ordering::SeqCst)
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        println!("Sending quit messages to all workers.");

        for _ in &self.workers {
            let _ = self.sender.send(Message::Quit);
        }

        println!("Shutting down all workers.");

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

#[allow(dead_code)]
impl Worker {
    fn new(id: usize, receiver: Arc<Mutex<mpsc::Receiver<Message>>>) -> Self {
        let thread = thread::spawn(move || loop {
            let message = receiver.lock().unwrap().recv().ok();
            match message {
                Some(Message::Task(job)) => {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        job();
                    }));

                    if let Err(_) = result {
                        println!("Task caused panic, but worker survived!");
                    }
                }
                Some(Message::Quit) | None => {
                    println!("Worker {} shutting down.", id);
                    break;
                }
            }
        });

        Worker { id, thread: Some(thread) }
    }
}


#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::time::Duration;
    use super::*;

    #[test]
    fn test_managed_worker_pool_with_backpressure() {
        let mut pool = ThreadPool::new(2, 5); // 2 workers, queue size 5
        let (result_tx, result_rx) = mpsc::channel();

        // 1. Test dynamic scaling: add a worker on the fly
        pool.add_worker();

        for i in 0..5 {
            let tx = result_tx.clone();
            pool.execute(move || {
                thread::sleep(Duration::from_millis(500)); // Simulate work
                let _ = tx.send(format!("Task {} done", i));
            });
        }

        // 2. Test receiving results
        for _ in 0..5 {
            match result_rx.recv_timeout(Duration::from_millis(600)) {
                Ok(res) => println!("{}", res),
                Err(mpsc::RecvTimeoutError::Timeout) => println!("Result timed out!"),
                Err(_) => break,
            }
        }

        // 3. Shrink the pool
        pool.remove_worker();
    }

    #[test]
    fn test_backpressure_blocking() {
        let pool = ThreadPool::new(1, 2); // 1 worker, small queue of 2
        let task_count = Arc::new(AtomicUsize::new(0));
        let count_clone = Arc::clone(&task_count);

        // Send tasks that take a while
        // After filling the queue, execute() should block
        for i in 0..5 {
            let count = Arc::clone(&count_clone);
            pool.execute(move || {
                count.fetch_add(1, AtomicOrdering::SeqCst);
                thread::sleep(Duration::from_millis(200)); // Slow task
                println!("Task {} completed", i);
            });
        }

        // All 5 tasks have been queued/executed
        // The first tasks should be finishing by now
        thread::sleep(Duration::from_millis(300));

        let completed = task_count.load(AtomicOrdering::SeqCst);
        assert!(completed > 0, "At least some tasks should have completed");
    }

    #[test]
    fn test_try_execute_non_blocking() {
        let pool = ThreadPool::new(1, 1); // 1 worker, queue size 1
        let task_sent = Arc::new(AtomicUsize::new(0));

        // Send first task that will block the queue
        let count1 = Arc::clone(&task_sent);
        pool.execute(move || {
            count1.fetch_add(1, AtomicOrdering::SeqCst);
            thread::sleep(Duration::from_millis(500)); // Long task
        });

        // Try to send second task - should fill the queue
        let count2 = Arc::clone(&task_sent);
        pool.execute(move || {
            count2.fetch_add(1, AtomicOrdering::SeqCst);
        });

        // Try to send third task - queue is full, should fail if using try_execute
        let count3 = Arc::clone(&task_sent);
        match pool.try_execute(move || {
            count3.fetch_add(1, AtomicOrdering::SeqCst);
        }) {
            Ok(()) => println!("Task sent successfully"),
            Err(_) => println!("Queue is full, task rejected (backpressure applied)"),
        }

        // Wait for first task to complete
        thread::sleep(Duration::from_millis(600));
    }

    #[test]
    fn test_drop_shutdown_with_backpressure() {
        use std::sync::atomic::AtomicBool;
        use std::sync::Arc;

        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let flag_clone = Arc::clone(&shutdown_flag);

        {
            let pool = ThreadPool::new(2, 10);

            // Execute a task that sets the flag when done
            pool.execute(move || {
                thread::sleep(Duration::from_millis(100));
                flag_clone.store(true, AtomicOrdering::Relaxed);
            });

            // Wait a bit to ensure task starts
            thread::sleep(Duration::from_millis(50));

            // Pool goes out of scope here, drop should trigger shutdown
        }

        // After drop, check that the task completed (shutdown didn't interrupt prematurely)
        thread::sleep(Duration::from_millis(200));
        assert!(shutdown_flag.load(AtomicOrdering::Relaxed), "Task should have completed before shutdown");
    }

    #[test]
    fn test_monitoring_with_backpressure() {
        let pool = ThreadPool::new(2, 5);

        // Initially no active workers
        assert_eq!(pool.active_count(), 0);

        // Execute multiple tasks that take time
        for _ in 0..4 {
            pool.execute(|| {
                thread::sleep(Duration::from_millis(300));
            });
        }

        // Wait a bit and check that workers are active
        thread::sleep(Duration::from_millis(50));
        let active = pool.active_count();
        assert!(active >= 1, "At least one worker should be active");

        // Wait for tasks to finish
        thread::sleep(Duration::from_millis(650));
        assert_eq!(pool.active_count(), 0, "No workers should be active after task completion");
    }
}

