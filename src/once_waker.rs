use std::cell::UnsafeCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Waker;

const UPDATING: usize = 0x1;
const WAKING: usize = 0x2;

struct InnerWaker {
  state: AtomicUsize,
  cell: UnsafeCell<Waker>,
}

unsafe impl Sync for InnerWaker {}
unsafe impl Send for InnerWaker {}

impl InnerWaker {
  fn new(waker: Waker) -> InnerWaker {
    return InnerWaker {
      state: AtomicUsize::new(0),
      cell: UnsafeCell::new(waker),
    };
  }

  fn update(&self, waker: &Waker) -> bool {
    let prev_state = self.state.fetch_or(UPDATING, Ordering::AcqRel);
    if prev_state & WAKING != 0 {
      return false;
    }
    if prev_state & UPDATING != 0 {
      panic!("Concurrent updates");
    }
    let prev_waker_ptr = self.cell.get();
    let waker_clone = waker.clone();
    let prev_waker = unsafe { std::mem::replace(&mut *prev_waker_ptr, waker_clone) };
    let new_state = self.state.fetch_and(!UPDATING, Ordering::AcqRel);
    drop(prev_waker);
    return new_state & WAKING == 0;
  }

  fn wake(&self) -> () {
    let prev_state = self.state.fetch_or(WAKING, Ordering::AcqRel);
    if prev_state != 0 {
      return;
    }
    let waker_ptr = self.cell.get();
    let waker_ref = unsafe { &*waker_ptr };
    waker_ref.wake_by_ref();
  }
}

pub struct OnceWaker {
  inner: Arc<InnerWaker>,
}

impl Clone for OnceWaker {
  fn clone(&self) -> Self {
    return OnceWaker {
      inner: self.inner.clone(),
    };
  }
}

impl OnceWaker {
  pub fn new(waker: Waker) -> Self {
    return OnceWaker {
      inner: Arc::new(InnerWaker::new(waker)),
    };
  }

  pub fn update(&self, waker: &Waker) -> bool {
    return self.inner.update(waker);
  }

  pub fn wake(&self) -> () {
    return self.inner.wake();
  }
}
