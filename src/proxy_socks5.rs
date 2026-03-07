use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::ops::Add;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use fast_socks5::server::Socks5ServerProtocol;
use fast_socks5::util::target_addr::TargetAddr;
use fast_socks5::{ReplyError, Socks5Command};
use tokio::net::{self, TcpStream};
use tokio::time::{Instant, timeout, timeout_at};

use crate::async_close::{self, AsyncClose};
use crate::connector::Connector;
use crate::inet_addr::{HostAddr, InetAddr};

pub struct Config {
  pub connect_timeout: Duration,
  pub request_timeout: Duration,
  pub buffer_size: usize,
}

pub async fn serve_requests<C: Connector + Sync + Send + 'static>(
  listener: net::TcpListener,
  config: Config,
  connector: Arc<C>,
) -> () {
  let config = Arc::new(config);
  let mut next_conn_nr = 1;
  loop {
    match listener.accept().await {
      Ok((stream, src)) => {
        let conn_nr = next_conn_nr;
        next_conn_nr += 1;
        log::debug!("#{conn_nr}: Accepted connection from {src}");
        let config = config.clone();
        let connector = connector.clone();
        tokio::spawn(handle_request(conn_nr, src, config, stream, connector));
      }
      Err(e) => {
        log::error!("Failed to accept incoming connection: {e}");
      }
    }
  }
}

static REPLY_ADDR: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));

async fn close_conn<C: AsyncClose + Unpin>(conn_nr: u32, mut conn: C) {
  if let Err(e) = async_close::close(&mut conn).await {
    log::error!("#{conn_nr}: Failed to close downstream connection: {e}");
  }
}

async fn handle_request<C: Connector + Sync + Send + 'static>(
  conn_nr: u32,
  src: SocketAddr,
  config: Arc<Config>,
  stream: TcpStream,
  connector: Arc<C>,
) -> () {
  let req_deadline = Instant::now().add(config.request_timeout);
  let proto = match timeout_at(req_deadline, Socks5ServerProtocol::accept_no_auth(stream)).await {
    Ok(Ok(proto)) => proto,
    Ok(Err(e)) => {
      log::error!("#{conn_nr}: Failed to negotiate auth: {e}");
      return;
    }
    Err(_) => {
      log::error!("#{conn_nr}: Request timeout");
      return;
    }
  };
  let (proto, dst) = match timeout_at(req_deadline, proto.read_command()).await {
    Ok(Ok((proto, command, dst))) => {
      if command != Socks5Command::TCPConnect {
        log::error!("#{conn_nr}: Unsupported command {command:?} received");
        let _ = proto.reply_error(&ReplyError::CommandNotSupported).await;
        return;
      }
      (
        proto,
        match dst {
          TargetAddr::Ip(addr) => InetAddr {
            host: HostAddr::from(addr.ip()),
            port: addr.port(),
          },
          TargetAddr::Domain(name, port) => InetAddr {
            host: HostAddr::Name(name),
            port,
          },
        },
      )
    }
    Ok(Err(e)) => {
      log::error!("#{conn_nr}: Failed to read a command: {e}");
      return;
    }
    Err(_) => {
      log::error!("#{conn_nr}: Request timeout");
      return;
    }
  };
  log::debug!("#{conn_nr}: Attempting to proxy connection to {dst}");
  let conn = match connector.connect(&dst, &src, config.connect_timeout).await {
    Ok(conn) => conn,
    Err(e) => {
      log::error!("#{conn_nr}: Failed to connect: {e}");
      let reply_error = if e.kind() == io::ErrorKind::TimedOut {
        ReplyError::ConnectionTimeout
      } else {
        ReplyError::ConnectionRefused
      };
      let _ = timeout(config.request_timeout, proto.reply_error(&reply_error)).await;
      return;
    }
  };
  let mut stream = match timeout(config.request_timeout, proto.reply_success(REPLY_ADDR.clone())).await {
    Ok(Ok(stream)) => stream,
    Ok(Err(e)) => {
      log::error!("#{conn_nr}: Failed to send reply: {e}");
      let conn = pin!(conn);
      close_conn(conn_nr, conn).await;
      return;
    }
    Err(_) => {
      log::error!("#{conn_nr}: Reply timeout");
      let conn = pin!(conn);
      close_conn(conn_nr, conn).await;
      return;
    }
  };
  let mut conn = pin!(conn);
  let buffer_size = config.buffer_size;
  if let Err(e) = tokio::io::copy_bidirectional_with_sizes(&mut stream, &mut conn, buffer_size, buffer_size).await {
    log::error!("#{conn_nr}: I/O error while proxying connection: {e}");
  }
  close_conn(conn_nr, conn).await;
}
