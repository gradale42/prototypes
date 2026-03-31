use std::sync::{mpsc, Arc, Mutex};
use std::thread;

pub fn simple_worker_pool(tasks: Vec<i64>, num_workers: usize) -> Vec<i64> {
    let (task_tx, task_rx) = mpsc::channel();
    let (result_tx, result_rx) = mpsc::channel();

    // Wrap the task receiver for safe access from different threads
    let shared_rx = Arc::new(Mutex::new(task_rx));

    // Spawn workers
    let mut handles = vec![];
    for _ in 0..num_workers {
        let rx = Arc::clone(&shared_rx);
        let tx = result_tx.clone();

        handles.push(thread::spawn(move || {
            loop {
                // Try to get a task. If the channel is empty/closed — exit the loop.
                let task = {
                    let lock = rx.lock().expect("Failed to receive task from channel");
                    lock.recv().map_err(|_| "Failed to receive task from channel")
                };

                match task {
                    Ok(val) => {
                        // Task processing logic here (for example, squaring)
                        tx.send(val * val).expect("Failed to process task from channel");
                    }
                    Err(_) => break, // Channel closed, worker shuts down
                }
            }
        }));
    }

    // Send tasks to the channel
    for task in tasks {
        task_tx.send(task).expect("Failed to send task to channel");
    }
    // Drop the main sender so workers know there are no more tasks
    drop(task_tx);

    // Wait for all threads to complete (optional, as we've already received all results)
    for handle in handles {
        handle.join().unwrap();
    }
    drop(result_tx);

    result_rx.iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_worker_pool() {
        let tasks: Vec<i64> = (1..=20).collect();
        let results = simple_worker_pool(tasks, 4);

        let expected: Vec<i64> = (1..=20).map(|x| x * x).collect();
        assert_eq!(results, expected);
        assert_eq!(results.len(), 20);
    }
}
