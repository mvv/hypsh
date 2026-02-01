use std::mem::{self, MaybeUninit, forget};
use std::pin::Pin;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use owned_alloc::OwnedAlloc;

use crate::once_waker::OnceWaker;

const SENDER_ALIVE: usize = 0x01;
const RECEIVER_ALIVE: usize = 0x02;
const SENDING: usize = 0x04;
const RECEIVING: usize = 0x08;
const RECEIVED: usize = 0x10;

struct Inner<T> {
  state: AtomicUsize,
  value: MaybeUninit<T>,
  send_waker: Option<OnceWaker>,
  recv_waker: Option<OnceWaker>,
}

enum SendingState {
  Initial,
  Pending { waker: OnceWaker },
  Terminal,
}

struct SendingFuture<T> {
  ptr: *mut Inner<T>,
  state: SendingState,
}

unsafe impl<T: Send> Send for SendingFuture<T> {}

impl<T> Drop for SendingFuture<T> {
  fn drop(&mut self) {
    let ptr = self.ptr;
    let inner = unsafe { &mut *ptr };
    let prev_state = inner.state.fetch_and(!SENDER_ALIVE, Ordering::AcqRel);
    if prev_state & RECEIVED == 0 && mem::needs_drop::<T>() {
      match self.state {
        SendingState::Terminal => (),
        _ => unsafe { inner.value.assume_init_drop() },
      }
    }
    if prev_state & RECEIVER_ALIVE != 0 {
      if prev_state & RECEIVING != 0
        && let Some(waker) = &inner.recv_waker
      {
        waker.wake();
      }
      return;
    }
    let alloc = unsafe { OwnedAlloc::from_raw(NonNull::new_unchecked(ptr)) };
    drop(alloc);
  }
}

impl<T> Future for SendingFuture<T> {
  type Output = Result<(), T>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
    let ptr = self.ptr;
    let inner = unsafe { &mut *ptr };
    let prev_state = match &self.state {
      SendingState::Initial => {
        let waker = OnceWaker::new(cx.waker().clone());
        inner.send_waker = Some(waker.clone());
        self.state = SendingState::Pending { waker };
        inner.state.fetch_or(SENDING, Ordering::AcqRel)
      }
      SendingState::Pending { waker } => {
        if !waker.update(cx.waker()) {
          cx.waker().wake_by_ref();
        }
        inner.state.load(Ordering::Acquire)
      }
      SendingState::Terminal { .. } => {
        panic!("SendingFuture polled after completion")
      }
    };
    if prev_state & RECEIVED != 0 {
      self.state = SendingState::Terminal;
      return Poll::Ready(Ok(()));
    }
    if prev_state & RECEIVER_ALIVE == 0 {
      self.state = SendingState::Terminal;
      let value = unsafe { inner.value.assume_init_read() };
      return Poll::Ready(Err(value));
    }
    if prev_state & RECEIVING != 0 {
      if let Some(waker) = &inner.recv_waker {
        waker.wake();
      }
    }
    Poll::Pending
  }
}

pub struct Sender<T> {
  ptr: *mut Inner<T>,
}

unsafe impl<T: Send> Send for Sender<T> {}

impl<T: Send> Sender<T> {
  pub async fn send(self, value: T) -> Result<(), T> {
    let Sender { ptr } = self;
    forget(self);
    let inner = unsafe { &mut *ptr };
    inner.value = MaybeUninit::new(value);
    SendingFuture {
      ptr,
      state: SendingState::Initial,
    }
    .await
  }
}

impl<T> Drop for Sender<T> {
  fn drop(&mut self) {
    let ptr = self.ptr;
    let inner = unsafe { &mut *ptr };
    let prev_state = inner.state.fetch_and(!SENDER_ALIVE, Ordering::AcqRel);
    if prev_state & RECEIVER_ALIVE != 0 {
      if prev_state & RECEIVING != 0
        && let Some(waker) = &inner.recv_waker
      {
        waker.wake();
      }
      return;
    }
    let alloc = unsafe { OwnedAlloc::from_raw(NonNull::new_unchecked(ptr)) };
    drop(alloc);
  }
}

enum ReceiverState {
  Initial,
  Pending { waker: OnceWaker },
  Terminal,
}

pub struct Receiver<T> {
  ptr: *mut Inner<T>,
  state: ReceiverState,
}

unsafe impl<T: Send> Send for Receiver<T> {}

impl<T> Drop for Receiver<T> {
  fn drop(&mut self) {
    let ptr = self.ptr;
    let inner = unsafe { &mut *ptr };
    let prev_state = inner.state.fetch_and(!RECEIVER_ALIVE, Ordering::AcqRel);
    if prev_state & SENDER_ALIVE != 0 {
      if prev_state & SENDING != 0
        && let Some(waker) = &inner.send_waker
      {
        waker.wake();
      }
      return;
    }
    let alloc = unsafe { OwnedAlloc::from_raw(NonNull::new_unchecked(ptr)) };
    drop(alloc);
  }
}

impl<T> Future for Receiver<T> {
  type Output = Option<T>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
    let ptr = self.ptr;
    let inner = unsafe { &mut *ptr };
    let prev_state = match &self.state {
      ReceiverState::Initial => {
        let waker = OnceWaker::new(cx.waker().clone());
        inner.recv_waker = Some(waker.clone());
        self.state = ReceiverState::Pending { waker };
        inner.state.fetch_or(RECEIVING, Ordering::AcqRel)
      }
      ReceiverState::Pending { waker } => {
        if !waker.update(cx.waker()) {
          cx.waker().wake_by_ref();
        }
        inner.state.load(Ordering::Acquire)
      }
      ReceiverState::Terminal => {
        panic!("Receiver polled after completion")
      }
    };
    if prev_state & SENDER_ALIVE == 0 {
      self.state = ReceiverState::Terminal;
      return Poll::Ready(None);
    }
    if prev_state & SENDING == 0 {
      return Poll::Pending;
    }
    let prev_state = inner.state.fetch_or(RECEIVED, Ordering::AcqRel);
    if prev_state & SENDER_ALIVE == 0 {
      self.state = ReceiverState::Terminal;
      return Poll::Ready(None);
    }
    let value = unsafe { inner.value.assume_init_read() };
    Poll::Ready(Some(value))
  }
}

pub fn split<T>() -> (Sender<T>, Receiver<T>) {
  let inner = Inner {
    state: AtomicUsize::new(SENDER_ALIVE | RECEIVER_ALIVE),
    value: MaybeUninit::<T>::uninit(),
    recv_waker: None,
    send_waker: None,
  };
  let ptr = OwnedAlloc::new(inner).into_raw().as_ptr();
  let tx = Sender { ptr };
  let rx = Receiver {
    ptr,
    state: ReceiverState::Initial,
  };
  return (tx, rx);
}

#[cfg(test)]
mod tests {
  use super::*;

  #[tokio::test]
  async fn move_success() {
    let (tx, rx) = split::<String>();
    let join = tokio::spawn(async move { tx.send("sent".to_owned()).await });
    let result = rx.await;
    let join_result = join.await;
    assert_eq!(result, Some("sent".to_owned()));
    assert!(join_result.is_ok());
  }

  #[tokio::test]
  async fn dropped_rx() {
    let (tx, rx) = split::<String>();
    let join = tokio::spawn(async move { tx.send("not_sent".to_owned()).await });
    drop(rx);
    let result = join.await;
    assert!(result.is_ok());
    let result = result.unwrap();
    assert_eq!(result, Err("not_sent".to_owned()));
  }

  #[tokio::test]
  async fn dropped_tx() {
    let (tx, rx) = split::<String>();
    let join = tokio::spawn(async move { drop(tx) });
    let result = rx.await;
    let join_result = join.await;
    assert_eq!(result, None);
    assert!(join_result.is_ok());
  }
}
