use std::fmt::Display;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6, ToSocketAddrs};
use std::str::FromStr;
use std::vec;

use addr::parse_domain_name;
use serde::Deserialize;

use crate::deserializers::FromStrVisitor;

#[derive(PartialEq, Clone, Debug)]
pub enum HostAddr {
  V4(Ipv4Addr),
  V6(Ipv6Addr),
  Name(String),
}

impl Display for HostAddr {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    match self {
      HostAddr::V4(addr) => addr.fmt(f),
      HostAddr::V6(addr) => addr.fmt(f),
      HostAddr::Name(name) => name.fmt(f),
    }
  }
}

impl FromStr for HostAddr {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    match IpAddr::from_str(s) {
      Ok(IpAddr::V4(addr)) => Ok(HostAddr::V4(addr)),
      Ok(IpAddr::V6(addr)) => Ok(HostAddr::V6(addr)),
      Err(_) => parse_domain_name(s)
        .map(|_| HostAddr::Name(s.into()))
        .map_err(|e| e.to_string()),
    }
  }
}

impl From<IpAddr> for HostAddr {
  fn from(value: IpAddr) -> Self {
    match value {
      IpAddr::V4(addr) => HostAddr::V4(addr),
      IpAddr::V6(addr) => HostAddr::V6(addr),
    }
  }
}

impl<'de> Deserialize<'de> for HostAddr {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    if deserializer.is_human_readable() {
      deserializer.deserialize_str(FromStrVisitor::new("Host address"))
    } else {
      unimplemented!("Binary deserialization")
    }
  }
}

#[derive(PartialEq, Clone, Debug)]
pub struct InetAddr {
  pub host: HostAddr,
  pub port: u16,
}

impl Display for InetAddr {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    match &self.host {
      HostAddr::V4(host) => write!(f, "{}:{}", host, self.port),
      HostAddr::V6(host) => write!(f, "[{}]:{}", host, self.port),
      HostAddr::Name(host) => write!(f, "{}:{}", host, self.port),
    }
  }
}

impl FromStr for InetAddr {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    match SocketAddr::from_str(s) {
      Ok(SocketAddr::V4(addr)) => Ok(InetAddr {
        host: HostAddr::V4(addr.ip().clone()),
        port: addr.port(),
      }),
      Ok(SocketAddr::V6(addr)) => Ok(InetAddr {
        host: HostAddr::V6(addr.ip().clone()),
        port: addr.port(),
      }),
      Err(_) => s
        .rsplit_once(':')
        .ok_or("Missing port".into())
        .and_then(|(host, port)| {
          u16::from_str(port).map_err(|e| e.to_string()).and_then(|port| {
            parse_domain_name(host).map_err(|e| e.to_string()).map(|_| InetAddr {
              host: HostAddr::Name(host.into()),
              port,
            })
          })
        }),
    }
  }
}

impl ToSocketAddrs for InetAddr {
  type Iter = vec::IntoIter<SocketAddr>;

  fn to_socket_addrs(&self) -> io::Result<Self::Iter> {
    match &self.host {
      HostAddr::V4(addr) => (*addr, self.port)
        .to_socket_addrs()
        .map(|s| s.collect::<Vec<SocketAddr>>().into_iter()),
      HostAddr::V6(addr) => (*addr, self.port)
        .to_socket_addrs()
        .map(|s| s.collect::<Vec<SocketAddr>>().into_iter()),
      HostAddr::Name(name) => (name.as_str(), self.port).to_socket_addrs(),
    }
  }
}

#[derive(PartialEq, Clone, Debug)]
pub struct InetAddrOptPort {
  pub host: HostAddr,
  pub port: Option<u16>,
}

impl InetAddrOptPort {
  pub fn with_default_port(self, default_port: u16) -> InetAddr {
    InetAddr {
      host: self.host,
      port: self.port.unwrap_or(default_port),
    }
  }
}

impl FromStr for InetAddrOptPort {
  type Err = String;

  fn from_str(s: &str) -> Result<Self, Self::Err> {
    if s.starts_with('[') {
      return SocketAddrV6::from_str(s)
        .map(|addr| InetAddrOptPort {
          host: HostAddr::V6(addr.ip().clone()),
          port: Some(addr.port()),
        })
        .map_err(|e| e.to_string());
    }
    match s.find(':') {
      Some(i) => match s.rfind(':') {
        Some(j) if j != i => Ipv6Addr::from_str(s)
          .map(|addr| InetAddrOptPort {
            host: HostAddr::V6(addr),
            port: None,
          })
          .map_err(|e| e.to_string()),
        _ => {
          let host = HostAddr::from_str(&s[..i])?;
          let port = u16::from_str(&s[i + 1..]).map_err(|e| e.to_string())?;
          Ok(InetAddrOptPort { host, port: Some(port) })
        }
      },
      None => HostAddr::from_str(s).map(|host| InetAddrOptPort { host, port: None }),
    }
  }
}

impl<'de> Deserialize<'de> for InetAddrOptPort {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    if deserializer.is_human_readable() {
      deserializer.deserialize_str(FromStrVisitor::new("Internet address (with optional port)"))
    } else {
      unimplemented!("Binary deserialization")
    }
  }
}

#[cfg(test)]
mod inet_addr_opt_port_tests {
  use super::*;

  #[test]
  fn parse_v4() {
    let result = InetAddrOptPort::from_str("127.0.0.1");
    assert_eq!(
      result,
      Ok(InetAddrOptPort {
        host: HostAddr::V4(Ipv4Addr::LOCALHOST),
        port: None
      })
    )
  }

  #[test]
  fn parse_v6() {
    let result = InetAddrOptPort::from_str("::");
    assert_eq!(
      result,
      Ok(InetAddrOptPort {
        host: HostAddr::V6(Ipv6Addr::UNSPECIFIED),
        port: None
      })
    )
  }

  #[test]
  fn parse_name() {
    let result = InetAddrOptPort::from_str("127.my.com");
    assert_eq!(
      result,
      Ok(InetAddrOptPort {
        host: HostAddr::Name("127.my.com".into()),
        port: None
      })
    )
  }

  #[test]
  fn parse_v4_port() {
    let result = InetAddrOptPort::from_str("127.0.0.1:321");
    assert_eq!(
      result,
      Ok(InetAddrOptPort {
        host: HostAddr::V4(Ipv4Addr::LOCALHOST),
        port: Some(321)
      })
    )
  }

  #[test]
  fn parse_v6_port() {
    let result = InetAddrOptPort::from_str("[::]:1");
    assert_eq!(
      result,
      Ok(InetAddrOptPort {
        host: HostAddr::V6(Ipv6Addr::UNSPECIFIED),
        port: Some(1)
      })
    )
  }

  #[test]
  fn parse_name_port() {
    let result = InetAddrOptPort::from_str("127.my.com:11");
    assert_eq!(
      result,
      Ok(InetAddrOptPort {
        host: HostAddr::Name("127.my.com".into()),
        port: Some(11)
      })
    )
  }
}
