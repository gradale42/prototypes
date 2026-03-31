use std::sync::{mpsc, Arc, Mutex};
use std::thread;

type Job = Box<dyn FnOnce() + Send + 'static>;

pub fn generic_worker_pool(num_workers: usize) -> (mpsc::Sender<Job>, Vec<thread::JoinHandle<()>>) {
    let (tx, rx) = mpsc::channel::<Job>();
    let rx = Arc::new(Mutex::new(rx));
    let mut handles = vec![];

    for _ in 0..num_workers {
        let rx = Arc::clone(&rx);
        let handle = thread::spawn(move || {
            loop {
                let job = {
                    let lock = rx.lock().unwrap();
                    lock.recv()
                };

                match job {
                    Ok(job) => {
                        job();
                    },
                    Err(_) => break, // Channel closed, worker shuts down
                }
            }
        });
        handles.push(handle);
    }

    (tx, handles)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generic_worker_pool() {
        let (task_tx, handles) = generic_worker_pool(4);
        let (result_tx, result_rx) = mpsc::channel();

        for i in 1..=10 {
            let tx = result_tx.clone();
            task_tx.send(Box::new(move || {
                let result = i * 10;
                tx.send(format!("Task {}: result {}", i, result)).unwrap();
            })).unwrap();
        }
        drop(task_tx);

        for h in handles {
            h.join().unwrap();
        }
        drop(result_tx);

        while let Ok(msg) = result_rx.recv() {
            println!("Received: {}", msg);
        }

    }
}