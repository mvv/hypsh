use std::time::Duration;
use std::{io, net::SocketAddr};

use tokio::io::{AsyncRead, AsyncWrite};

use crate::async_close::AsyncClose;
use crate::inet_addr::InetAddr;

pub trait Connector {
  type Connection: AsyncRead + AsyncWrite + AsyncClose + Send + 'static;
  fn connect(
    &self,
    dst: &InetAddr,
    src: &SocketAddr,
    timeout: Duration,
  ) -> impl Future<Output = io::Result<Self::Connection>> + Send;
}
