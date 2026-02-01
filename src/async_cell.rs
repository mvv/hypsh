use std::cell::UnsafeCell;
use std::cmp::{Eq, PartialEq};
use std::mem::MaybeUninit;
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use lockfree::map::Map;
use lockfree::stack::Stack;
use owned_alloc::OwnedAlloc;
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::once_waker::OnceWaker;

type WakerMap = Map<usize, OnceWaker>;

pub struct Ref<'a, T> {
  cell: &'a InnerCell<T>,
  value: &'a T,
}

impl<'a, T> Drop for Ref<'a, T> {
  fn drop(&mut self) {
    Ref::drop_cell(self.cell);
  }
}

impl<'a, T> AsRef<T> for Ref<'a, T> {
  fn as_ref(&self) -> &T {
    return self.value;
  }
}

impl<'a, T> Ref<'a, T> {
  async fn invalidated_cell(cell: &InnerCell<T>) -> () {
    let guard = cell.rw_lock.read().await;
    match *guard {
      State::Empty => {
        unreachable!("Empty cell during invalidation check");
      }
      State::Full => {
        RegisterInv::new(cell, guard).await;
      }
      State::Clearing => {
        return;
      }
    }
  }

  #[allow(dead_code)]
  pub async fn invalidated(&self) -> () {
    Self::invalidated_cell(self.cell).await;
  }

  fn drop_cell(cell: &InnerCell<T>) {
    if cell.num_borrows.fetch_sub(2, Ordering::AcqRel) == 3 {
      cell.pending_clears.pop().expect("clearing Waker").wake();
    }
  }
}

pub struct OwningRef<T> {
  cell: Arc<InnerCell<T>>,
}

impl<T> OwningRef<T> {
  pub async fn invalidated(&self) -> () {
    Ref::invalidated_cell(&*self.cell).await;
  }
}

impl<T> Drop for OwningRef<T> {
  fn drop(&mut self) {
    Ref::drop_cell(&*self.cell);
  }
}

impl<T> AsRef<T> for OwningRef<T> {
  fn as_ref(&self) -> &T {
    return self.cell.ref_value();
  }
}

#[derive(PartialEq, Eq)]
enum State {
  Empty,
  Full,
  Clearing,
}

struct InnerCell<T> {
  rw_lock: RwLock<State>,
  value: UnsafeCell<MaybeUninit<T>>,
  num_borrows: AtomicUsize,
  next_pending_key: AtomicUsize,
  pending_borrows: AtomicPtr<WakerMap>,
  pending_clears: Stack<OnceWaker>,
  pending_cleareds: AtomicPtr<WakerMap>,
  pending_invs: AtomicPtr<WakerMap>,
}

unsafe impl<T: Sync + Send> Sync for InnerCell<T> {}
unsafe impl<T: Sync + Send> Send for InnerCell<T> {}

impl<T> Drop for InnerCell<T> {
  fn drop(&mut self) {
    match self.rw_lock.get_mut() {
      State::Empty => {}
      State::Full => {
        if std::mem::needs_drop::<T>() {
          drop(self.read_value());
        }
      }
      State::Clearing => {
        unreachable!("Dropping AsyncCell in Clearing state");
      }
    }
    let pending_borrows = self.pending_borrows.load(Ordering::Acquire);
    let pending_cleareds = self.pending_cleareds.load(Ordering::Acquire);
    let pending_invs = self.pending_invs.load(Ordering::Acquire);
    drop(unsafe { pending_borrows.read() });
    drop(unsafe { pending_cleareds.read() });
    drop(unsafe { pending_invs.read() });
  }
}

impl<T> InnerCell<T> {
  fn empty_waker_map() -> *mut WakerMap {
    return OwnedAlloc::new(Map::new()).into_raw().as_ptr();
  }

  #[allow(dead_code)]
  fn full(initial: T) -> InnerCell<T> {
    return InnerCell {
      rw_lock: RwLock::new(State::Full),
      value: UnsafeCell::new(MaybeUninit::new(initial)),
      num_borrows: AtomicUsize::new(0),
      next_pending_key: AtomicUsize::new(0),
      pending_borrows: AtomicPtr::new(Self::empty_waker_map()),
      pending_clears: Stack::new(),
      pending_cleareds: AtomicPtr::new(Self::empty_waker_map()),
      pending_invs: AtomicPtr::new(Self::empty_waker_map()),
    };
  }

  pub fn empty() -> InnerCell<T> {
    return InnerCell {
      rw_lock: RwLock::new(State::Empty),
      value: UnsafeCell::new(MaybeUninit::uninit()),
      num_borrows: AtomicUsize::new(0),
      next_pending_key: AtomicUsize::new(0),
      pending_borrows: AtomicPtr::new(Self::empty_waker_map()),
      pending_clears: Stack::new(),
      pending_cleareds: AtomicPtr::new(Self::empty_waker_map()),
      pending_invs: AtomicPtr::new(Self::empty_waker_map()),
    };
  }

  fn read_value(&self) -> T {
    return unsafe { (&*self.value.get()).assume_init_read() };
  }

  fn ref_value(&self) -> &T {
    return unsafe { (&*self.value.get()).assume_init_ref() };
  }

  fn set_value(&self, value: T) -> () {
    unsafe {
      (&mut *self.value.get()).write(value);
    }
  }

  fn ref_pending_borrows(&self) -> &WakerMap {
    return unsafe { &*self.pending_borrows.load(Ordering::Acquire) };
  }

  fn take_pending_borrows(&self) -> WakerMap {
    let old_ptr = self.pending_borrows.swap(Self::empty_waker_map(), Ordering::AcqRel);
    return unsafe { old_ptr.read() };
  }

  fn ref_pending_cleareds(&self) -> &WakerMap {
    return unsafe { &*self.pending_cleareds.load(Ordering::Acquire) };
  }

  fn take_pending_cleareds(&self) -> WakerMap {
    let old_ptr = self.pending_cleareds.swap(Self::empty_waker_map(), Ordering::AcqRel);
    return unsafe { old_ptr.read() };
  }

  fn ref_pending_invs(&self) -> &WakerMap {
    return unsafe { &*self.pending_invs.load(Ordering::Acquire) };
  }

  fn take_pending_invs(&self) -> WakerMap {
    let old_ptr = self.pending_invs.swap(Self::empty_waker_map(), Ordering::AcqRel);
    return unsafe { old_ptr.read() };
  }
}

pub struct AsyncCell<T> {
  inner: Arc<InnerCell<T>>,
}

impl<T> Clone for AsyncCell<T> {
  fn clone(&self) -> Self {
    return AsyncCell {
      inner: self.inner.clone(),
    };
  }
}

impl<T> AsyncCell<T> {
  #[allow(dead_code)]
  pub fn full(initial: T) -> AsyncCell<T> {
    return AsyncCell {
      inner: Arc::new(InnerCell::full(initial)),
    };
  }

  pub fn empty() -> AsyncCell<T> {
    return AsyncCell {
      inner: Arc::new(InnerCell::empty()),
    };
  }

  fn transmute_to_static_guard<'a>(guard: RwLockWriteGuard<'a, State>) -> RwLockWriteGuard<'static, State> {
    return unsafe { std::mem::transmute(guard) };
  }

  fn transmute_from_static_guard<'a>(
    guard: RwLockWriteGuard<'static, State>,
    _: &'a Arc<InnerCell<T>>,
  ) -> RwLockWriteGuard<'a, State> {
    return unsafe { std::mem::transmute(guard) };
  }

  pub async fn clear(&self) -> Option<T>
  where
    T: 'static + Sync + Send,
  {
    let cell = self.inner.as_ref();
    let mut guard = cell.rw_lock.write().await;
    match *guard {
      State::Empty => {
        return Option::None;
      }
      State::Full => {
        *guard = State::Clearing;
        let pending_invs = cell.take_pending_invs();
        let value = cell.read_value();
        let inner_clone = self.inner.clone();
        let guard = Self::transmute_to_static_guard(guard);
        // Guard against cancellations, we need to transition from Clearing to Empty in all curcumstances.
        let _ = tokio::spawn(async move {
          let cell = inner_clone.as_ref();
          let guard = Self::transmute_from_static_guard(guard, &inner_clone);
          let no_borrows = RegisterClear::new(cell, guard, pending_invs).await;
          if no_borrows {
            return;
          }
          let mut guard = cell.rw_lock.write().await;
          if *guard != State::Clearing {
            unreachable!("State is not Clearing");
          }
          if cell.num_borrows.fetch_sub(1, Ordering::AcqRel) != 1 {
            unreachable!("Clearing task woken up with num_borrows != 1");
          }
          *guard = State::Empty;
          let pending_cleareds = cell.take_pending_cleareds();
          drop(guard);
          pending_cleareds.into_iter().for_each(|(_, waker)| waker.wake());
        })
        .await;
        return Option::Some(value);
      }
      State::Clearing => {
        RegisterCleared::new(cell, guard.downgrade()).await;
        return Option::None;
      }
    }
  }

  #[allow(dead_code)]
  pub async fn cleared(&self) -> () {
    let cell = self.inner.as_ref();
    let guard = cell.rw_lock.read().await;
    match *guard {
      State::Empty => {}
      State::Full | State::Clearing => RegisterCleared::new(cell, guard).await,
    }
  }

  pub async fn set_if_empty(&self, value: T) -> Option<T> {
    let cell = self.inner.as_ref();
    let mut guard = cell.rw_lock.write().await;
    match *guard {
      State::Empty => {
        *guard = State::Full;
        let pending_borrows = cell.take_pending_borrows();
        cell.set_value(value);
        drop(guard);
        pending_borrows.into_iter().for_each(|(_, waker)| waker.wake());
        return Option::None;
      }
      State::Full | State::Clearing => {
        return Option::Some(value);
      }
    }
  }

  async fn borrow_with<R, F: FnOnce() -> R>(cell: &InnerCell<T>, f: F) -> R {
    loop {
      let guard = cell.rw_lock.read().await;
      match *guard {
        State::Empty | State::Clearing => {
          RegisterBorrow::new(cell, guard).await;
        }
        State::Full => {
          cell.num_borrows.fetch_add(2, Ordering::AcqRel);
          return f();
        }
      }
    }
  }

  #[allow(dead_code)]
  pub async fn borrow(&self) -> Ref<'_, T> {
    let cell = &*self.inner;
    return AsyncCell::borrow_with(cell, || Ref {
      cell,
      value: cell.ref_value(),
    })
    .await;
  }

  pub async fn borrow_owning(&self) -> OwningRef<T> {
    let cell = &*self.inner;
    let inner_clone = self.inner.clone();
    return AsyncCell::borrow_with(cell, move || OwningRef { cell: inner_clone }).await;
  }
}

enum RegisterBorrow<'a, T> {
  Initial {
    cell: &'a InnerCell<T>,
    _guard: RwLockReadGuard<'a, State>,
  },
  Pending {
    cell: &'a InnerCell<T>,
    pending_key: usize,
    waker: OnceWaker,
  },
  Terminal,
}

impl<'a, T> RegisterBorrow<'a, T> {
  fn new(cell: &'a InnerCell<T>, guard: RwLockReadGuard<'a, State>) -> RegisterBorrow<'a, T> {
    return RegisterBorrow::Initial { cell, _guard: guard };
  }
}

impl<'a, T> Drop for RegisterBorrow<'a, T> {
  fn drop(&mut self) {
    if let RegisterBorrow::Pending {
      cell,
      pending_key,
      waker: _,
    } = *self
    {
      cell.ref_pending_borrows().remove(&pending_key);
    }
  }
}

impl<'a, T> Future for RegisterBorrow<'a, T> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let next_self: RegisterBorrow<'_, T>;
    let result: Poll<()>;
    match self.deref_mut() {
      RegisterBorrow::Initial { cell, .. } => {
        let pending_key = cell.next_pending_key.fetch_add(1, Ordering::AcqRel);
        let waker = OnceWaker::new(cx.waker().clone());
        let waker_clone = waker.clone();
        cell.ref_pending_borrows().insert(pending_key, waker);
        next_self = RegisterBorrow::Pending {
          cell,
          pending_key,
          waker: waker_clone,
        };
        result = Poll::Pending;
      }
      RegisterBorrow::Pending { waker, .. } => {
        if waker.update(cx.waker()) {
          return Poll::Pending;
        }
        next_self = RegisterBorrow::Terminal;
        result = Poll::Ready(());
      }
      RegisterBorrow::Terminal => {
        panic!("RegisterBorrow future polled after completion");
      }
    }
    self.set(next_self);
    return result;
  }
}

enum RegisterClear<'a, T> {
  Initial {
    cell: &'a InnerCell<T>,
    guard: RwLockWriteGuard<'a, State>,
    pending_invs: Option<WakerMap>,
  },
  Pending {
    waker: OnceWaker,
  },
  Terminal,
}

impl<'a, T> RegisterClear<'a, T> {
  fn new(cell: &'a InnerCell<T>, guard: RwLockWriteGuard<'a, State>, pending_invs: WakerMap) -> RegisterClear<'a, T> {
    return RegisterClear::Initial {
      cell,
      guard,
      pending_invs: Option::Some(pending_invs),
    };
  }
}

impl<'a, T> Future for RegisterClear<'a, T> {
  type Output = bool;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let next_self: RegisterClear<'_, T>;
    let result: Poll<bool>;
    let mut pending_invs_to_wake: Option<WakerMap> = Option::None;
    let mut pending_cleareds_to_wake: Option<WakerMap> = Option::None;
    match self.deref_mut() {
      RegisterClear::Initial {
        cell,
        guard,
        pending_invs,
      } => {
        pending_invs_to_wake = std::mem::replace(pending_invs, Option::None);
        let waker = OnceWaker::new(cx.waker().clone());
        let waker_clone = waker.clone();
        cell.pending_clears.push(waker_clone);
        if cell.num_borrows.fetch_add(1, Ordering::AcqRel) == 0 {
          cell.num_borrows.store(0, Ordering::Release);
          cell.pending_clears.pop();
          **guard = State::Empty;
          pending_cleareds_to_wake = Option::Some(cell.take_pending_cleareds());
          next_self = RegisterClear::Terminal;
          result = Poll::Ready(true);
        } else {
          next_self = RegisterClear::Pending { waker };
          result = Poll::Pending;
        }
      }
      RegisterClear::Pending { waker } => {
        if waker.update(cx.waker()) {
          return Poll::Pending;
        }
        next_self = RegisterClear::Terminal;
        result = Poll::Ready(false);
      }
      RegisterClear::Terminal => {
        panic!("RegisterBorrow future polled after completion");
      }
    }
    self.set(next_self);
    if let Option::Some(pending_invs) = pending_invs_to_wake {
      pending_invs.into_iter().for_each(|(_, waker)| waker.wake());
    }
    if let Option::Some(pending_cleareds) = pending_cleareds_to_wake {
      pending_cleareds.into_iter().for_each(|(_, waker)| waker.wake());
    }
    return result;
  }
}

enum RegisterCleared<'a, T> {
  Initial {
    cell: &'a InnerCell<T>,
    _guard: RwLockReadGuard<'a, State>,
  },
  Pending {
    cell: &'a InnerCell<T>,
    pending_key: usize,
    waker: OnceWaker,
  },
  Terminal,
}

impl<'a, T> RegisterCleared<'a, T> {
  fn new(cell: &'a InnerCell<T>, guard: RwLockReadGuard<'a, State>) -> RegisterCleared<'a, T> {
    return RegisterCleared::Initial { cell, _guard: guard };
  }
}

impl<'a, T> Drop for RegisterCleared<'a, T> {
  fn drop(&mut self) {
    if let RegisterCleared::Pending {
      cell,
      pending_key,
      waker: _,
    } = *self
    {
      cell.ref_pending_cleareds().remove(&pending_key);
    }
  }
}

impl<'a, T> Future for RegisterCleared<'a, T> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let next_self: RegisterCleared<'_, T>;
    let result: Poll<()>;
    match self.deref_mut() {
      RegisterCleared::Initial { cell, .. } => {
        let pending_key = cell.next_pending_key.fetch_add(1, Ordering::AcqRel);
        let waker = OnceWaker::new(cx.waker().clone());
        let waker_clone = waker.clone();
        cell.ref_pending_cleareds().insert(pending_key, waker_clone);
        next_self = RegisterCleared::Pending {
          cell,
          pending_key,
          waker,
        };
        result = Poll::Pending;
      }
      RegisterCleared::Pending { waker, .. } => {
        if waker.update(cx.waker()) {
          return Poll::Pending;
        }
        next_self = RegisterCleared::Terminal;
        result = Poll::Ready(());
      }
      RegisterCleared::Terminal => {
        unreachable!("Polling finished RegisterCleared future");
      }
    }
    self.set(next_self);
    return result;
  }
}

enum RegisterInv<'a, T> {
  Initial {
    cell: &'a InnerCell<T>,
    _guard: RwLockReadGuard<'a, State>,
  },
  Pending {
    cell: &'a InnerCell<T>,
    pending_key: usize,
    waker: OnceWaker,
  },
  Terminal,
}

impl<'a, T> RegisterInv<'a, T> {
  fn new(cell: &'a InnerCell<T>, guard: RwLockReadGuard<'a, State>) -> RegisterInv<'a, T> {
    return RegisterInv::Initial { cell, _guard: guard };
  }
}

impl<'a, T> Drop for RegisterInv<'a, T> {
  fn drop(&mut self) {
    if let RegisterInv::Pending {
      cell,
      pending_key,
      waker: _,
    } = *self
    {
      cell.ref_pending_invs().remove(&pending_key);
    }
  }
}

impl<'a, T> Future for RegisterInv<'a, T> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let next_self: RegisterInv<'_, T>;
    let result: Poll<()>;
    match self.deref_mut() {
      RegisterInv::Initial { cell, .. } => {
        let pending_key = cell.next_pending_key.fetch_add(1, Ordering::AcqRel);
        let waker = OnceWaker::new(cx.waker().clone());
        let waker_clone = waker.clone();
        cell.ref_pending_invs().insert(pending_key, waker_clone);
        next_self = RegisterInv::Pending {
          cell,
          pending_key,
          waker,
        };
        result = Poll::Pending;
      }
      RegisterInv::Pending { waker, .. } => {
        if waker.update(cx.waker()) {
          return Poll::Pending;
        }
        next_self = RegisterInv::Terminal;
        result = Poll::Ready(());
      }
      RegisterInv::Terminal => {
        panic!("Polling finished RegisterInv future");
      }
    }
    self.set(next_self);
    return result;
  }
}

#[cfg(test)]
mod tests {
  use ouroboros::self_referencing;
  use tokio::sync::{Semaphore, SemaphorePermit};
  use tokio::task::JoinHandle;

  use super::*;

  #[self_referencing]
  struct SemWithPermit {
    sem: Arc<Semaphore>,
    #[borrows(sem)]
    #[covariant]
    permit: SemaphorePermit<'this>,
  }

  #[tokio::test]
  async fn set_for_many() {
    let cell = AsyncCell::<String>::empty();
    const NUM_BORROWERS: u16 = 3;
    let until_borrowed = Arc::new(Semaphore::new(NUM_BORROWERS.into()));
    let until_set2 = Arc::new(Semaphore::new(0));
    let mut borrowers_joins = Vec::<JoinHandle<String>>::new();
    for _ in 0..NUM_BORROWERS {
      let sem_with_permit = SemWithPermitAsyncBuilder {
        sem: until_borrowed.clone(),
        permit_builder: |sem| Box::pin(async { sem.acquire().await.unwrap() }),
      }
      .build()
      .await;
      let until_set2 = until_set2.clone();
      let cell = cell.clone();
      let join = tokio::spawn(async move {
        let r = cell.borrow().await;
        drop(sem_with_permit);
        drop(until_set2.acquire().await);
        r.as_ref().clone()
      });
      borrowers_joins.push(join);
    }
    let result = cell.set_if_empty("orig".to_owned()).await;
    assert!(result.is_none());
    let result = until_borrowed.acquire_many(NUM_BORROWERS.into()).await;
    assert!(result.is_ok());
    let result = cell.set_if_empty("override".to_owned()).await;
    assert_eq!(result, Some("override".to_owned()));
    until_set2.add_permits(NUM_BORROWERS.into());
    let result = cell.clear().await;
    assert_eq!(result, Some("orig".to_owned()));
    for join in borrowers_joins.into_iter() {
      let result = join.await;
      assert!(result.is_ok());
      let result = result.unwrap();
      assert_eq!(result, "orig".to_owned());
    }
  }
}
