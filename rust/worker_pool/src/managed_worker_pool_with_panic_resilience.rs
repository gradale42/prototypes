use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

#[allow(dead_code)]
enum Message {
    Task(Box<dyn FnOnce() + Send + 'static>),
    Quit,
}

struct ThreadPool {
    workers: Vec<Worker>,
    sender: mpsc::Sender<Message>,
    receiver: Arc<Mutex<mpsc::Receiver<Message>>>,
}

#[allow(dead_code)]
impl ThreadPool {
    fn new(size: usize) -> Self {
        let (tx, rx) = mpsc::channel();
        let rx = Arc::new(Mutex::new(rx));
        let mut workers = Vec::new();

        let mut pool = ThreadPool { workers, sender: tx, receiver: rx };
        for id in 0..size {
            pool.spawn_worker(id);
        }
        pool
    }

    fn spawn_worker(&mut self, id: usize) {
        let rx = Arc::clone(&self.receiver);
        let handle = thread::spawn(move || loop {
            // Handle poisoned mutex by using into_inner
            let msg = match rx.lock() {
                Ok(lock) => lock.recv(),
                Err(poisoned) => poisoned.into_inner().recv(),
            };

            match msg {
                Ok(Message::Task(job)) => {
                    println!("Worker {} got a job", id);
                    // Isolate execution with catch_unwind to handle panics
                    let _ = catch_unwind(AssertUnwindSafe(|| job()));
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
            self.sender.send(Message::Quit).unwrap();
            println!("Sent Quit signal to one worker.");
        }
    }

    fn execute<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let job = Message::Task(Box::new(f));
        self.sender.send(job).unwrap();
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
            let new_handle = thread::spawn(move || {
                loop {
                    // Handle poisoned mutex:
                    let lock = match rx.lock() {
                        Ok(guard) => guard,
                        Err(poisoned) => poisoned.into_inner(), // Ignore poisoning
                    };

                    match lock.recv() {
                        Ok(Message::Task(job)) => {
                            let _ = catch_unwind(AssertUnwindSafe(|| job()));
                        }
                        _ => break,
                    }
                }
            });
            self.workers[i].thread = Some(new_handle);
        }
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        println!("Sending quit messages to all workers.");

        for _ in &self.workers {
            self.sender.send(Message::Quit).unwrap();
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
    use std::time::Duration;
    use super::*;

    #[test]
    fn test_managed_worker_pool() {
        let mut pool = ThreadPool::new(2);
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

        // 2. Test timeout when receiving results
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
    fn test_drop_shutdown() {
        use std::time::Duration;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        let shutdown_flag = Arc::new(AtomicBool::new(false));
        let flag_clone = Arc::clone(&shutdown_flag);

        {
            let mut pool = ThreadPool::new(2);

            // Execute a task that sets the flag when done
            pool.execute(move || {
                thread::sleep(Duration::from_millis(100));
                flag_clone.store(true, Ordering::Relaxed);
            });

            // Wait a bit to ensure task starts
            thread::sleep(Duration::from_millis(50));

            // Pool goes out of scope here, drop should trigger shutdown
        }

        // After drop, check that the task completed (shutdown didn't interrupt prematurely)
        thread::sleep(Duration::from_millis(200));
        assert!(shutdown_flag.load(Ordering::Relaxed), "Task should have completed before shutdown");
    }

    #[test]
    fn test_panic_resilience() {
        let mut pool = ThreadPool::new(2);
        let (result_tx, result_rx) = mpsc::channel();

        // Send a task that panics
        pool.execute(|| {
            panic!("Test panic");
        });

        // Send a normal task after
        let tx = result_tx.clone();
        pool.execute(move || {
            let _ = tx.send("Normal task done".to_string());
        });

        // Check that the normal task still completes
        match result_rx.recv_timeout(Duration::from_millis(1000)) {
            Ok(msg) => assert_eq!(msg, "Normal task done"),
            Err(_) => panic!("Normal task did not complete"),
        }

        // Check and replace workers if needed
        pool.check_and_replace_workers();
    }
}
