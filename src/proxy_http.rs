use std::net::SocketAddr;
use std::pin::pin;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use hyper::server::conn::http1::Builder;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, body};
use hyper_util::rt::tokio::TokioIo;
use log;
use tokio;
use tokio::net;

use crate::async_close;
use crate::connector::Connector;
use crate::inet_addr::InetAddr;

pub struct Config {
  pub connect_timeout: Duration,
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
        tokio::spawn(async move {
          if let Err(e) = Builder::new()
            .serve_connection(
              TokioIo::new(stream),
              service_fn(move |req| handle_request(conn_nr, req, src, config.clone(), connector.clone())),
            )
            .with_upgrades()
            .await
          {
            log::error!("#{conn_nr}: Failed to serve connection: {e}");
          }
        });
      }
      Err(e) => {
        log::error!("Failed to accept incoming connection: {e}");
      }
    };
  }
}

fn simple_response<B: Into<String>>(code: u16, body: B) -> Response<String> {
  Response::builder().status(code).body(body.into()).unwrap()
}

async fn handle_request<C: Connector + Sync + Send + 'static>(
  conn_nr: u32,
  req: Request<body::Incoming>,
  src: SocketAddr,
  config: Arc<Config>,
  connector: Arc<C>,
) -> Result<Response<String>, hyper::Error> {
  if req.method() != Method::CONNECT {
    return Ok(simple_response(405, ""));
  }
  let uri = req.uri();
  if uri.scheme().is_some() {
    return Ok(simple_response(400, "Scheme must not be present"));
  }
  if uri.path_and_query().is_some() {
    return Ok(simple_response(400, "Path must not be present"));
  }
  let dst = match uri.authority() {
    Some(authority) => match InetAddr::from_str(authority.as_str()) {
      Ok(addr) => addr,
      Err(e) => return Ok(simple_response(400, format!("Invalid destination address: {e}"))),
    },
    None => return Ok(simple_response(400, "Authority must be present")),
  };
  log::debug!("#{conn_nr}: Attempting to proxy connection to {dst}");
  let conn = match connector.connect(&dst, &src, config.connect_timeout).await {
    Ok(conn) => conn,
    Err(e) => return Ok(simple_response(500, format!("#{conn_nr}: Failed to connect: {e}"))),
  };
  let buffer_size = config.buffer_size;
  tokio::spawn(async move {
    match hyper::upgrade::on(req).await {
      Ok(upgraded) => {
        let mut conn = pin!(conn);
        let mut upgraded = TokioIo::new(upgraded);
        if let Err(e) =
          tokio::io::copy_bidirectional_with_sizes(&mut upgraded, &mut conn, buffer_size, buffer_size).await
        {
          log::error!("#{conn_nr}: I/O error while proxying connection: {e}");
        }
        if let Err(e) = async_close::close(&mut conn).await {
          log::error!("#{conn_nr}: Failed to close downstream connection: {e}");
        }
      }
      Err(e) => {
        log::error!("#{conn_nr}: Failed to upgrade connection: {e}");
        let mut conn = pin!(conn);
        if let Err(e) = async_close::close(&mut conn).await {
          log::error!("#{conn_nr}: Failed to close downstream connection: {e}");
        }
      }
    }
  });
  Ok(simple_response(200, ""))
}
