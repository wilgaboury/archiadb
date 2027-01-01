use std::slice;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use crate::{
    bnode::{BNodeHeader, BNodeRootHeader, in_pg_size_of},
    uint::InPgIdx,
    util::from_bytes,
};

#[repr(u8)]
#[derive(PartialEq, Eq, Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum PageKind {
    BNodeRoot = 0,
    BNodeInner,
    BNodeLeaf,
    FreeList,
    ValueList,

    Meta = 255,
}

#[repr(u8)]
#[derive(PartialEq, Eq, Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum BNodeKind {
    Root = 0,
    Inner,
    Leaf,
}

impl BNodeKind {
    pub fn header_size(&self) -> InPgIdx {
        match self {
            BNodeKind::Root => in_pg_size_of::<BNodeRootHeader>(),
            BNodeKind::Inner | BNodeKind::Leaf => in_pg_size_of::<BNodeHeader>(),
        }
    }
}

impl TryFrom<u8> for PageKind {
    type Error = anyhow::Error;

    fn try_from(value: u8) -> Result<Self> {
        if value <= PageKind::ValueList as u8 || value == PageKind::Meta as u8 {
            Ok(from_bytes::<PageKind>(slice::from_ref(&value)).clone())
        } else {
            bail!("could not convert value to page kind")
        }
    }
}

impl TryFrom<u8> for BNodeKind {
    type Error = anyhow::Error;

    fn try_from(value: u8) -> Result<Self> {
        if value <= BNodeKind::Leaf as u8 {
            Ok(from_bytes::<BNodeKind>(slice::from_ref(&value)).clone())
        } else {
            bail!("could not convert value to page kind")
        }
    }
}
