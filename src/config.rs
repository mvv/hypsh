use std::{
  fs::File,
  io::Read,
  net::SocketAddr,
  path::{Path, PathBuf},
  str::FromStr,
  time::Duration,
  u64,
};

use serde::{Deserialize, Deserializer, de::Error as DeError};

use crate::{deserializers::FromStrVisitor, inet_addr::InetAddrOptPort};

struct ConfigDuration {
  value: Duration,
}

impl FromStr for ConfigDuration {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    if s.is_empty() {
      return Err("Empty".into());
    }
    let bytes = s.as_bytes();
    let len = bytes.len();
    let (suffix_len, ms_in_unit) = match bytes[len - 1] {
      b's' if len == 1 => (1, 1_000_u64),
      b's' if bytes[len - 2] == b'm' => (2, 1_u64),
      b's' => (1, 1_000_u64),
      b'm' => (1, 60_000_u64),
      b'h' => (1, 60 * 60_000_u64),
      _ => return Err("Expected <NUMBER><UNIT> format".into()),
    };
    let number = u64::from_str(&s[..len - suffix_len]).map_err(|e| e.to_string())?;
    let millis = number.checked_mul(ms_in_unit).ok_or("Value overflow".to_owned())?;
    Ok(ConfigDuration {
      value: Duration::from_millis(millis),
    })
  }
}

#[cfg(test)]
mod config_duration_tests {
  use super::*;

  #[test]
  fn parse_config_duration() {
    let result = ConfigDuration::from_str("10s").map(|value| value.value);
    assert_eq!(result, Ok(Duration::from_secs(10)))
  }
}

impl<'de> Deserialize<'de> for ConfigDuration {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_str(FromStrVisitor::new("Duration"))
  }
}

struct ConfigBytes {
  value: usize,
}

impl FromStr for ConfigBytes {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    if s.is_empty() {
      return Err("Empty".into());
    }
    let bytes = s.as_bytes();
    let len = bytes.len();
    let (suffix_len, bytes_in_unit) = match bytes[len - 1] {
      b'K' => (1, 1_024),
      b'M' => (1, 1_024 * 1_024),
      b'G' => (1, 1_024 * 1_024 * 1_024),
      b if b >= b'0' && b <= b'9' => (0, 1_usize),
      _ => return Err("Expected <NUMBER><UNIT> format".into()),
    };
    let number = usize::from_str(&s[..len - suffix_len]).map_err(|e| e.to_string())?;
    let result = number.checked_mul(bytes_in_unit).ok_or("Value overflow".to_owned())?;
    Ok(ConfigBytes { value: result })
  }
}

#[cfg(test)]
mod config_bytes_tests {
  use super::*;

  #[test]
  fn parse_config_bytes() {
    let result = ConfigBytes::from_str("8K").map(|value| value.value);
    assert_eq!(result, Ok(8192))
  }
}

impl<'de> Deserialize<'de> for ConfigBytes {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_str(FromStrVisitor::new("Number of bytes"))
  }
}

fn deserialize_proxy_timeout<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Duration>, D::Error> {
  match Option::<ConfigDuration>::deserialize(deserializer)? {
    Some(value) if value.value.is_zero() => Err(D::Error::custom("Zero timeout")),
    Some(value) if value.value > Duration::from_mins(15) => Err(D::Error::custom("Timeout >15m")),
    Some(value) => Ok(Some(value.value)),
    None => Ok(None),
  }
}

fn deserialize_proxy_buffer_size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<usize>, D::Error> {
  match Option::<ConfigBytes>::deserialize(deserializer)? {
    Some(value) if value.value == 0 => Err(D::Error::custom("Zero buffer size")),
    Some(value) if value.value > 1_024 * 1024 => Err(D::Error::custom("Buffer size >1M")),
    Some(value) => Ok(Some(value.value)),
    None => Ok(None),
  }
}

#[derive(Deserialize)]
pub struct HttpProxyConfig {
  #[serde(rename = "listen")]
  pub listen_addr: SocketAddr,
}

#[derive(Deserialize)]
pub struct Socks5ProxyConfig {
  #[serde(rename = "listen")]
  pub listen_addr: SocketAddr,
}

#[derive(Deserialize)]
pub struct ProxyConfig {
  pub http: Option<HttpProxyConfig>,
  pub socks5: Option<Socks5ProxyConfig>,
  #[serde(default, deserialize_with = "deserialize_proxy_timeout")]
  pub connect_timeout: Option<Duration>,
  #[serde(default, deserialize_with = "deserialize_proxy_timeout")]
  pub request_timeout: Option<Duration>,
  #[serde(default, deserialize_with = "deserialize_proxy_buffer_size")]
  pub buffer_size: Option<usize>,
}

fn deserialize_ssh_backoff_factor<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f32, D::Error> {
  let value = f32::deserialize(deserializer)?;
  if value <= 1.0 {
    return Err(D::Error::custom("Backoff factor must be >1.0"));
  }
  Ok(value)
}

#[derive(Deserialize)]
pub struct SshBackoffConfig {
  pub min_delay: Duration,
  pub max_delay: Duration,
  #[serde(deserialize_with = "deserialize_ssh_backoff_factor")]
  pub factor: f32,
}

#[derive(Deserialize)]
pub struct SshKeepaliveConfig {
  pub interval: Duration,
  pub threshold: u16,
}

#[derive(Deserialize)]
pub struct SshConfig {
  pub user: String,
  pub identity_file: PathBuf,
  #[serde(rename = "server")]
  pub server_addr: InetAddrOptPort,
  pub server_public_key_file: Option<PathBuf>,
  pub backoff: Option<SshBackoffConfig>,
  pub keepalive: Option<SshKeepaliveConfig>,
}

#[derive(Deserialize)]
pub struct Config {
  pub proxy: ProxyConfig,
  pub ssh: SshConfig,
}

impl Config {
  pub fn read_from<R: Read>(r: R) -> Result<Config, serde_saphyr::Error> {
    serde_saphyr::from_reader(r)
  }

  pub fn read_from_file(path: &Path) -> Result<Config, serde_saphyr::Error> {
    let file = File::open(path).map_err(|e| serde_saphyr::Error::IOError { cause: e })?;
    Self::read_from(file)
  }
}
