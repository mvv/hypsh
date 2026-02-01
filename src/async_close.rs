use std::future::poll_fn;
use std::io;
use std::ops::DerefMut;
use std::pin::Pin;
use std::task::{Context, Poll};

pub trait AsyncClose {
  fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
}

impl<P> AsyncClose for Pin<P>
where
  P: DerefMut,
  P::Target: AsyncClose,
{
  fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    self.as_deref_mut().poll_close(cx)
  }
}

fn close_inner<C: AsyncClose + Unpin + ?Sized>(c: &mut C, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
  let mut c = Pin::new(c);
  return c.as_mut().poll_close(cx);
}

pub async fn close<C: AsyncClose + Unpin + ?Sized>(c: &mut C) -> io::Result<()> {
  return poll_fn(|cx| close_inner(c, cx)).await;
}
