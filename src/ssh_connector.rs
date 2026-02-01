use std::io;
use std::net::ToSocketAddrs;
use std::ops::DerefMut;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Poll, ready};
use std::time::Duration;

use backon::{ExponentialBuilder, RetryableWithContext};
use log;
use ouroboros::self_referencing;
use russh::client::{self, Handle, Handler};
use russh::keys::PrivateKeyWithHashAlg;
use russh::keys::ssh_key::{PrivateKey, PublicKey};
use russh::{ChannelReadHalf, ChannelWriteHalf};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::SetOnce;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout_at};

use crate::async_cell::{AsyncCell, OwningRef};
use crate::async_close::AsyncClose;
use crate::async_move;
use crate::connector;
use crate::inet_addr::InetAddr;

#[derive(Clone)]
pub struct Config {
  pub user: String,
  pub client_key: PrivateKey,
  pub server_addr: InetAddr,
  pub server_key: Option<PublicKey>,
  pub backoff_min_delay: Duration,
  pub backoff_max_delay: Duration,
  pub backoff_factor: f32,
  pub keepalive_interval: Duration,
  pub keepalive_threshold: u16,
}

struct ClientHandler {
  server_key: Option<PublicKey>,
  disconnected: Arc<SetOnce<client::DisconnectReason<russh::Error>>>,
}

impl Handler for ClientHandler {
  type Error = russh::Error;

  fn check_server_key(
    &mut self,
    server_public_key: &PublicKey,
  ) -> impl Future<Output = Result<bool, Self::Error>> + Send {
    match &self.server_key {
      Option::Some(server_key) => {
        let same = server_public_key == server_key;
        if !same {
          let key_display = server_public_key.to_openssh().unwrap_or("<UNDISPLAYABLE>".into());
          log::error!("Server public key \"{key_display}\" does not match the configured key");
        }
        return std::future::ready(Result::Ok(same));
      }
      Option::None => {
        return std::future::ready(Result::Ok(true));
      }
    }
  }

  async fn disconnected(&mut self, reason: client::DisconnectReason<Self::Error>) -> Result<(), Self::Error> {
    let _ = self.disconnected.set(reason);
    Ok(())
  }
}

pub struct Connector {
  handle_cell: AsyncCell<Handle<ClientHandler>>,
  join: JoinHandle<()>,
}

struct BackoffContext {
  config: Arc<Config>,
  ssh_config: Arc<client::Config>,
  disconnected: Arc<SetOnce<client::DisconnectReason<russh::Error>>>,
}

async fn connect_attempt<'a>(
  ctx: &'a mut BackoffContext,
) -> (&'a mut BackoffContext, Result<Handle<ClientHandler>, russh::Error>) {
  let result = async {
    let Config {
      user,
      client_key,
      server_addr,
      server_key,
      ..
    } = &*ctx.config;
    let server_addr = server_addr.clone();
    let addrs = tokio::task::spawn_blocking(move || server_addr.to_socket_addrs())
      .await
      .unwrap()
      .map_err(|e| russh::Error::IO(e))?;
    let stream = TcpStream::connect(addrs.as_slice())
      .await
      .map_err(|e| russh::Error::IO(e))?;
    stream.set_nodelay(true).map_err(|e| russh::Error::IO(e))?;
    let remote_addr = stream.peer_addr().map_err(|e| russh::Error::IO(e))?;
    let mut handle = client::connect_stream(
      ctx.ssh_config.clone(),
      stream,
      ClientHandler {
        server_key: server_key.clone(),
        disconnected: ctx.disconnected.clone(),
      },
    )
    .await?;
    let hash_alg = if client_key.algorithm().is_rsa() {
      handle.best_supported_rsa_hash().await?.flatten()
    } else {
      None
    };
    let private_key = PrivateKeyWithHashAlg::new(Arc::new(client_key.clone()), hash_alg);
    let auth_result = handle.authenticate_publickey(user.clone(), private_key).await?;
    if !auth_result.success() {
      return Err(russh::Error::NotAuthenticated);
    }
    log::info!("Established SSH session with {remote_addr}");
    Ok(handle)
  }
  .await;
  if let Err(e) = &result {
    ctx.disconnected = Arc::new(SetOnce::new());
    match e {
      russh::Error::NotAuthenticated => {
        log::error!("Authentication failed");
      }
      _ => {
        log::error!("Failed to connect to SSH server: {e}");
      }
    }
  }
  (ctx, result)
}

async fn connector_loop(config: Config, handle_cell: AsyncCell<Handle<ClientHandler>>) {
  let backoff = ExponentialBuilder::new()
    .without_max_times()
    .with_min_delay(config.backoff_min_delay)
    .with_max_delay(config.backoff_max_delay)
    .with_factor(config.backoff_factor);
  let ssh_config = Arc::new(client::Config {
    keepalive_interval: if config.keepalive_interval.is_zero() {
      None
    } else {
      Some(config.keepalive_interval)
    },
    keepalive_max: config.keepalive_threshold.into(),
    ..Default::default()
  });
  let config = Arc::new(config);
  let mut join_cleaner: Option<JoinHandle<()>> = None;
  loop {
    let mut ctx = BackoffContext {
      config: config.clone(),
      ssh_config: ssh_config.clone(),
      disconnected: Arc::new(SetOnce::<client::DisconnectReason<russh::Error>>::new()),
    };
    let (_, handle) = connect_attempt.retry(backoff).context(&mut ctx).await;
    let disconnected = ctx.disconnected;
    let handle = handle.expect("Backoff should be perpetual");
    if let Some(join) = join_cleaner.take() {
      let _ = join.await;
    }
    if handle_cell.set_if_empty(handle).await.is_some() {
      panic!("Handle cell must be empty at this point");
    }
    log::info!("Forwarding connections");
    match disconnected.wait().await {
      client::DisconnectReason::ReceivedDisconnect(reason) => {
        let code = &reason.reason_code;
        let message = &reason.message;
        log::error!("SSH server disconnected: [{code:?}] {message}");
      }
      client::DisconnectReason::Error(e) => {
        log::error!("SSH connection lost: {e}");
      }
    }
    let handle_cell = handle_cell.clone();
    join_cleaner = Some(tokio::spawn(async move {
      let _ = handle_cell.clear().await;
    }));
  }
}

impl Connector {
  pub async fn new(config: Config) -> Connector {
    let handle_cell = AsyncCell::empty();
    let handle_cell_cloned = handle_cell.clone();
    let join = tokio::spawn(connector_loop(config, handle_cell));
    return Connector {
      handle_cell: handle_cell_cloned,
      join,
    };
  }
}

impl Drop for Connector {
  fn drop(&mut self) {
    self.join.abort();
  }
}

type ConnResult = Result<russh::Channel<russh::client::Msg>, russh::Error>;

impl connector::Connector for Connector {
  type Connection = ChannelConn;

  async fn connect(
    &self,
    dst: &InetAddr,
    src: &std::net::SocketAddr,
    timeout: std::time::Duration,
  ) -> std::io::Result<Self::Connection> {
    let deadline = Instant::now() + timeout;
    let handle_ref = timeout_at(deadline, self.handle_cell.borrow_owning())
      .await
      .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Timed out"))?;
    let (tx, rx) = async_move::split::<(OwningRef<Handle<ClientHandler>>, ConnResult)>();

    let dst = dst.clone();
    let src = src.clone();
    let join = tokio::spawn(async move {
      let handle = handle_ref.as_ref();
      let result = handle
        .channel_open_direct_tcpip(
          dst.host.to_string(),
          dst.port.into(),
          src.ip().to_string(),
          src.port().into(),
        )
        .await;
      if let Result::Err((handle_ref, result)) = tx.send((handle_ref, result)).await {
        if let Result::Ok(channel) = result {
          tokio::select! {
            _ = channel.close() => (),
            _ = handle_ref.invalidated() => (),
          }
        }
      }
    });

    let (handle_ref, conn_result): (_, ConnResult) = timeout_at(deadline, rx)
      .await
      .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Timed out"))?
      .expect("Connection task likely paniced");
    let _ = join.await;
    let channel = conn_result.map_err(|e| io::Error::new(io::ErrorKind::ConnectionRefused, e.to_string()))?;
    return Result::Ok(ChannelConn::new(handle_ref, channel));
  }
}

#[self_referencing]
struct ChannelInv {
  handle_ref: OwningRef<Handle<ClientHandler>>,
  #[borrows(handle_ref)]
  #[covariant]
  read_future: Pin<Box<dyn Future<Output = ()> + Send + 'this>>,
  #[borrows(handle_ref)]
  #[covariant]
  write_future: Pin<Box<dyn Future<Output = ()> + Send + 'this>>,
  #[borrows(handle_ref)]
  #[covariant]
  close_future: Pin<Box<dyn Future<Output = ()> + Send + 'this>>,
  ready: bool,
}

#[self_referencing]
struct ChannelReader {
  channel: ChannelReadHalf,
  #[borrows(mut channel)]
  #[covariant]
  reader: Pin<Box<dyn AsyncRead + Send + 'this>>,
}

#[self_referencing]
struct ChannelCloser {
  write_half: ChannelWriteHalf<russh::client::Msg>,
  #[borrows(mut write_half)]
  #[covariant]
  future: Pin<Box<dyn Future<Output = Result<(), russh::Error>> + Send + 'this>>,
}

impl Future for ChannelCloser {
  type Output = Result<(), russh::Error>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
    self.with_future_mut(|future| future.as_mut().poll(cx))
  }
}

pub struct ChannelConn {
  inv: ChannelInv,
  reader: ChannelReader,
  closer: Option<ChannelCloser>,
  writer: Pin<Box<dyn AsyncWrite + Send>>,
}

enum ChannelAction {
  Read,
  Write,
  Close,
}

impl ChannelConn {
  fn new(handle_ref: OwningRef<Handle<ClientHandler>>, channel: russh::Channel<russh::client::Msg>) -> ChannelConn {
    let (read_half, write_half) = channel.split();
    let writer = Box::pin(write_half.make_writer());
    return ChannelConn {
      inv: ChannelInvBuilder {
        handle_ref,
        read_future_builder: |handle_ref| Box::pin(handle_ref.invalidated()),
        write_future_builder: |handle_ref| Box::pin(handle_ref.invalidated()),
        close_future_builder: |handle_ref| Box::pin(handle_ref.invalidated()),
        ready: false,
      }
      .build(),
      reader: ChannelReaderBuilder {
        channel: read_half,
        reader_builder: |channel: &mut ChannelReadHalf| Box::pin(channel.make_reader()),
      }
      .build(),
      closer: Option::Some(
        ChannelCloserBuilder {
          write_half,
          future_builder: |write_half: &mut ChannelWriteHalf<russh::client::Msg>| Box::pin(write_half.close()),
        }
        .build(),
      ),
      writer,
    };
  }

  fn is_invalidated(&mut self, cx: &mut std::task::Context<'_>, action: ChannelAction) -> bool {
    if *self.inv.borrow_ready() {
      return true;
    }
    let poll = match action {
      ChannelAction::Read => self.inv.with_read_future_mut(|future| future.as_mut().poll(cx)),
      ChannelAction::Write => self.inv.with_write_future_mut(|future| future.as_mut().poll(cx)),
      ChannelAction::Close => self.inv.with_close_future_mut(|future| future.as_mut().poll(cx)),
    };
    if poll.is_ready() {
      self.inv.with_ready_mut(|stored| *stored = true);
      self.closer = Option::None;
      return true;
    }
    false
  }

  fn check_invalidated(&mut self, cx: &mut std::task::Context<'_>, action: ChannelAction) -> Result<(), io::Error> {
    if self.is_invalidated(cx, action) {
      return Err(io::Error::new(
        io::ErrorKind::ConnectionReset,
        "Underlying SSH connection invalidated",
      ));
    }
    Result::Ok(())
  }
}

impl Drop for ChannelConn {
  fn drop(&mut self) {
    if let Some(closer) = std::mem::replace(&mut self.closer, Option::None) {
      tokio::spawn(closer);
    }
  }
}

impl AsyncClose for ChannelConn {
  fn poll_close(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<io::Result<()>> {
    let conn = self.deref_mut();
    if conn.is_invalidated(cx, ChannelAction::Close) {
      return Poll::Ready(Result::Ok(()));
    }
    if let Some(closer) = &mut conn.closer {
      let _ = ready!(closer.with_future_mut(|future| future.as_mut().poll(cx)));
    } else {
      return Poll::Ready(Result::Ok(()));
    };
    conn.closer = Option::None;
    return Poll::Ready(Ok(()));
  }
}

impl AsyncRead for ChannelConn {
  fn poll_read(
    mut self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &mut tokio::io::ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    let conn = self.deref_mut();
    conn.check_invalidated(cx, ChannelAction::Read)?;
    return conn.reader.with_reader_mut(|reader| reader.as_mut().poll_read(cx, buf));
  }
}

impl AsyncWrite for ChannelConn {
  fn poll_write(
    mut self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
    buf: &[u8],
  ) -> Poll<Result<usize, io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated(cx, ChannelAction::Write)?;
    return conn.writer.as_mut().poll_write(cx, buf);
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Result<(), io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated(cx, ChannelAction::Write)?;
    return conn.writer.as_mut().poll_flush(cx);
  }

  fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Result<(), io::Error>> {
    let conn = self.deref_mut();
    conn.check_invalidated(cx, ChannelAction::Write)?;
    return conn.writer.as_mut().poll_shutdown(cx);
  }
}
