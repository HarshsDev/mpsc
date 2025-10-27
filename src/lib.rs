use std::{collections::VecDeque, sync::{Arc, Condvar, Mutex}};

pub struct inner<T> {
    queue: VecDeque<T>,
    senders: usize,
}

struct shared<T> {
    shared: Mutex<inner<T>>,
    available: Condvar,
}

pub struct senders<T> {
    data: Arc<shared<T>>,
}

impl<T> Clone for senders<T> {
    fn clone(&self) -> Self {
        let mut lock = self.data.shared.lock().unwrap();
        lock.senders +=1;
        drop(lock);
        senders { data: Arc::clone(&self.data) }
    }
}

impl<T> Drop for senders<T> {
    fn drop(&mut self) {
        let mut lock = self.data.shared.lock().unwrap();
        lock.senders-=1;
        let was_last = lock.senders == 0;
        drop(lock);
        if was_last {
            self.data.available.notify_one();
        }
    }  
}

impl<T> senders<T> {
    pub fn send(&mut self,t:T) {
        let mut lock = self.data.shared.lock().unwrap();
        lock.queue.push_back(t);
        drop(lock);
        self.data.available.notify_one();
    }
}

pub struct receiver<T> {
    data: Arc<shared<T>>,
    buffer: VecDeque<T>
} 

impl<T> receiver<T> {
    fn recv(&mut self) -> Option<T> {
        if let Some(t) = self.buffer.pop_front() {
            return Some(t);
        }
        let mut lock= self.data.shared.lock().unwrap();
        loop {
            match lock.queue.pop_front() {
                Some(t) => {
                    std::mem::swap(& mut self.buffer, &mut lock.queue);
                    return Some(t);
                },
                None if lock.senders == 0 => return None,
                None =>{
                    lock = self.data.available.wait(lock).unwrap();
                }
            }
        }     
    }
}

impl<T> Iterator for receiver<T> {
    type Item = T;
    fn next(&mut self) -> Option<Self::Item> {
        self.recv()
    }
}

pub fn channel<T>() -> (senders<T>, receiver<T>) {
    let inner = inner {
        queue: VecDeque::default(),
        senders: 1
    };
    let shared = shared{
        shared: Mutex::new(inner),
        available: Condvar::new(),
    };

    let shared = Arc::new(shared);
    (
        senders{
            data: shared.clone()
        },
        receiver{
            data: shared.clone(),
            buffer: VecDeque::default(),
        }
    )

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    pub fn ping_pong() {
        let (mut tx,mut rx) = channel::<i32>();
        tx.send(34);
        assert_eq!(34, rx.recv().unwrap());
    }

    #[test]
    pub fn drop_test(){
        let (tx, mut rx) = channel::<()>();
        drop(tx);
        assert_eq!(None, rx.recv());
    }

    #[test]
    pub fn send(){
        let (mut tx, mut rx) = channel::<i32>();
        drop(rx);
        tx.send(45);
    }
}