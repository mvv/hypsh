use std::{marker::PhantomData, str::FromStr};

use serde::de::{Error, Visitor};

pub struct FromStrVisitor<'n, T> {
  name: &'n str,
  _phantom: PhantomData<T>,
}

impl<'n, T> FromStrVisitor<'n, T> {
  pub fn new(name: &'n str) -> FromStrVisitor<'n, T> {
    FromStrVisitor {
      name,
      _phantom: PhantomData,
    }
  }
}

impl<'de, 'n, T: FromStr<Err = String>> Visitor<'de> for FromStrVisitor<'n, T> {
  type Value = T;

  fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
    formatter.write_str(self.name)
  }

  fn visit_str<E: Error>(self, v: &str) -> Result<Self::Value, E> {
    T::from_str(v).map_err(E::custom)
  }
}
