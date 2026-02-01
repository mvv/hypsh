mod async_cell;
mod async_close;
mod async_move;
mod config;
mod connector;
mod deserializers;
mod inet_addr;
mod once_waker;
mod proxy;
mod ssh_connector;

use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use clap::{Parser, ValueEnum};
use env_logger::WriteStyle;
use log::Level;
use russh::keys::PrivateKey as SSHPrivateKey;
use russh::keys::PublicKey as SSHPublicKey;
use tokio::{net, task};

#[derive(Copy, Clone, PartialEq, ValueEnum)]
enum LogFormat {
  /// Default env_logger format
  Default,
  /// Systemd-compatible format
  Systemd,
}

impl Default for LogFormat {
  fn default() -> Self {
    LogFormat::Default
  }
}

impl FromStr for LogFormat {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    match s {
      "default" => Ok(LogFormat::Default),
      "systemd" => Ok(LogFormat::Systemd),
      _ => Err("Unsupported log format".to_owned()),
    }
  }
}

#[derive(Parser)]
struct Args {
  /// Configuration file
  #[arg(long = "config", short = 'c', value_name = "FILE")]
  config_path: PathBuf,
  /// Log format
  #[arg(long = "log-format", value_name = "FORMAT", value_enum, default_value_t)]
  log_format: LogFormat,
}

#[tokio::main]
async fn main() -> ExitCode {
  main_with_result().await.map(|_| ExitCode::SUCCESS).unwrap_or_else(|e| e)
}

async fn main_with_result() -> Result<(), ExitCode> {
  let args = Args::parse();
  let config =
    task::block_in_place(|| config::Config::read_from_file(&args.config_path.as_path())).map_err(|e| {
      let path = args.config_path.as_path().to_string_lossy();
      eprintln!("Failed to open config file `{path}': {e}");
      ExitCode::from(3)
    })?;
  let ssh_client_key = task::block_in_place(|| SSHPrivateKey::read_openssh_file(config.ssh.identity_file.as_path()))
    .map_err(|e| {
      let path = config.ssh.identity_file.as_path().to_string_lossy();
      eprintln!("Failed to open SSH identity file `{path}': {e}");
      ExitCode::from(3)
    })?;
  let ssh_server_key = task::block_in_place(|| {
    config
      .ssh
      .server_public_key_file
      .as_ref()
      .map(|path| SSHPublicKey::read_openssh_file(path))
      .transpose()
  })
  .map_err(|e| {
    let path = config.ssh.server_public_key_file.as_ref().unwrap().to_string_lossy();
    println!("Failed to open SSH server public key file `{path}': {e}");
    ExitCode::from(3)
  })?;

  let listener = net::TcpListener::bind(config.proxy.listen_addr)
    .await
    .map_err(|e| {
      let addr = &config.proxy.listen_addr;
      eprintln!("Failed to bind HTTP proxy to {addr}: {e}");
      ExitCode::from(4)
    })?;

  let mut logger_builder = env_logger::builder();
  logger_builder.filter_level(log::LevelFilter::Info).parse_default_env();
  if args.log_format == LogFormat::Systemd {
    logger_builder.write_style(WriteStyle::Never);
    logger_builder.format(|f, record| {
      let priority = match record.level() {
        Level::Error => 3,
        Level::Warn => 4,
        Level::Info => 6,
        Level::Debug => 7,
        Level::Trace => 7,
      };
      writeln!(f, "<{}>{}: {}", priority, record.target(), record.args())
    });
  }
  logger_builder.init();

  let ssh_backoff_config = config.ssh.backoff.unwrap_or_else(|| config::SshBackoffConfig {
    min_delay: Duration::from_secs(1),
    max_delay: Duration::from_secs(10),
    factor: 2.0,
  });
  let ssh_keepalive_config = config.ssh.keepalive.unwrap_or_else(|| config::SshKeepaliveConfig {
    interval: Duration::from_secs(5),
    threshold: 3,
  });
  let ssh_config = ssh_connector::Config {
    user: config.ssh.user,
    client_key: ssh_client_key,
    server_addr: config.ssh.server_addr.with_default_port(22),
    server_key: ssh_server_key,
    backoff_min_delay: ssh_backoff_config.min_delay,
    backoff_max_delay: ssh_backoff_config.max_delay,
    backoff_factor: ssh_backoff_config.factor,
    keepalive_interval: ssh_keepalive_config.interval,
    keepalive_threshold: ssh_keepalive_config.threshold,
  };
  let connector = Arc::new(ssh_connector::Connector::new(ssh_config).await);

  let proxy_config = proxy::Config {
    connect_timeout: config.proxy.connect_timeout.unwrap_or(Duration::from_secs(10)),
    buffer_size: config.proxy.buffer_size.unwrap_or(8192),
  };
  proxy::serve_requests(listener, proxy_config, connector).await;
  Ok(())
}
