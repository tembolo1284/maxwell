use std::cell::Cell;
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

// A fixed logical limit is important even when VecDeque rounds its allocation up.
struct State<T> {
    queue: VecDeque<T>,
    closed: bool,
}

struct Ring<T> {
    state: Mutex<State<T>>,
    limit: usize,
    readable: Condvar,
    writable: Condvar,
}

// Endpoints move to one worker. No clones or sharing by reference.
enum Port<T, C> {
    Channel(C),
    Ring(Arc<Ring<T>>, PhantomData<Cell<()>>),
}

impl<T, C> Drop for Port<T, C> {
    fn drop(&mut self) {
        if let Self::Ring(r, _) = self {
            r.state.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
            r.readable.notify_one();
            r.writable.notify_one();
        }
    }
}

pub(super) struct Tx<T>(Port<T, mpsc::SyncSender<T>>);
pub(super) struct Rx<T>(Port<T, mpsc::Receiver<T>>);

pub(super) fn pair<T>(limit: usize, ring: bool) -> (Tx<T>, Rx<T>) {
    assert!(limit > 0);
    if !ring {
        let (tx, rx) = mpsc::sync_channel(limit);
        return (Tx(Port::Channel(tx)), Rx(Port::Channel(rx)));
    }
    let r = Arc::new(Ring {
        state: Mutex::new(State {
            queue: VecDeque::with_capacity(limit),
            closed: false,
        }),
        limit,
        readable: Condvar::new(),
        writable: Condvar::new(),
    });
    (
        Tx(Port::Ring(r.clone(), PhantomData)),
        Rx(Port::Ring(r, PhantomData)),
    )
}

pub(super) trait SendGroup<T> {
    fn send(&self, v: T) -> Result<(), mpsc::SendError<T>>;
}

impl<T> SendGroup<T> for super::SyncSender<T> {
    fn send(&self, v: T) -> Result<(), mpsc::SendError<T>> {
        mpsc::SyncSender::send(self, v)
    }
}

impl<T> Tx<T> {
    pub(super) fn ring_slots(&self) -> usize {
        match &self.0 {
            Port::Channel(_) => 0,
            Port::Ring(r, _) => r.limit,
        }
    }
}

impl<T> SendGroup<T> for Tx<T> {
    fn send(&self, v: T) -> Result<(), mpsc::SendError<T>> {
        let r = match &self.0 {
            Port::Channel(tx) => return tx.send(v),
            Port::Ring(r, _) => r,
        };
        let mut s = r
            .writable
            .wait_while(r.state.lock().unwrap(), |s| {
                !s.closed && s.queue.len() == r.limit
            })
            .unwrap();
        if s.closed {
            return Err(mpsc::SendError(v));
        }
        let wake = s.queue.is_empty();
        s.queue.push_back(v);
        drop(s);
        if wake {
            r.readable.notify_one();
        }
        Ok(())
    }
}

impl<T> Ring<T> {
    fn take(&self, mut s: std::sync::MutexGuard<'_, State<T>>) -> Result<T, mpsc::TryRecvError> {
        let wake = s.queue.len() == self.limit;
        let result = s.queue.pop_front().ok_or(if s.closed {
            mpsc::TryRecvError::Disconnected
        } else {
            mpsc::TryRecvError::Empty
        });
        drop(s);
        if wake {
            self.writable.notify_one();
        }
        result
    }
}

impl<T> Rx<T> {
    pub(super) fn recv_timeout(&self, timeout: Duration) -> Result<T, mpsc::RecvTimeoutError> {
        let r = match &self.0 {
            Port::Channel(rx) => return rx.recv_timeout(timeout),
            Port::Ring(r, _) => r,
        };
        let mut s = r.state.lock().unwrap();
        if s.queue.is_empty() && !s.closed {
            s = r
                .readable
                .wait_timeout_while(s, timeout, |s| !s.closed && s.queue.is_empty())
                .unwrap()
                .0;
        }
        r.take(s).map_err(|e| match e {
            mpsc::TryRecvError::Empty => mpsc::RecvTimeoutError::Timeout,
            mpsc::TryRecvError::Disconnected => mpsc::RecvTimeoutError::Disconnected,
        })
    }

    pub(super) fn expect_closed(&self, timeout: Duration) {
        assert!(matches!(
            self.recv_timeout(timeout),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
    }

    pub(super) fn try_recv(&self) -> Result<T, mpsc::TryRecvError> {
        match &self.0 {
            Port::Channel(rx) => rx.try_recv(),
            Port::Ring(r, _) => match r.state.try_lock() {
                Ok(s) => r.take(s),
                Err(std::sync::TryLockError::WouldBlock) => Err(mpsc::TryRecvError::Empty),
                Err(std::sync::TryLockError::Poisoned(_)) => panic!("poisoned dispatch ring"),
            },
        }
    }
}

#[test]
fn timeout_drain_and_disconnect() {
    for ring in [false, true] {
        let (tx, rx) = pair(2, ring);
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Empty));
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(1)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        tx.send(7).unwrap();
        tx.send(9).unwrap();
        drop(tx);
        assert_eq!(rx.try_recv(), Ok(7));
        assert_eq!(rx.recv_timeout(Duration::ZERO), Ok(9));
        assert_eq!(
            rx.recv_timeout(Duration::ZERO),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
    }
}

#[test]
fn full_queue_preserves_unsent_value_on_close() {
    for ring in [false, true] {
        let (tx, rx) = pair(1, ring);
        tx.send(1).unwrap();
        let (done, answer) = mpsc::sync_channel(1);
        let worker = std::thread::spawn(move || done.send(tx.send(2)).unwrap());
        let first = answer.recv_timeout(Duration::from_millis(10));
        drop(rx);
        assert_eq!(first, Err(mpsc::RecvTimeoutError::Timeout));
        assert_eq!(
            answer.recv_timeout(Duration::from_secs(5)),
            Ok(Err(mpsc::SendError(2)))
        );
        worker.join().unwrap();
    }
}

#[test]
fn wrap_with_non_copy_values() {
    for limit in [1, 2, 3] {
        let (tx, rx) = pair(limit, true);
        let worker = std::thread::spawn(move || {
            for i in 0..4097 {
                tx.send(Box::new(i)).unwrap();
            }
        });
        for i in 0..4097 {
            assert_eq!(*rx.recv_timeout(Duration::from_secs(5)).unwrap(), i);
        }
        worker.join().unwrap();
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    }
}
