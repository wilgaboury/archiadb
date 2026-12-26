use std::{fmt::Debug, sync::Arc};

use anyhow::Result;
use bon::Builder;
use parking_lot::Mutex;
use thiserror::Error;

use crate::{
    pio::PageReadError::Check,
    uint::{InPgIdx, PgIdx},
    uring::PageIoUring,
    util::{has_valid_checksum_rapidhash_v3, update_checksum_rapidhash_v3},
};

pub(crate) type PageIoDefault = PageIoRapidHashV3<PageIoUring>;

#[derive(Error, Debug)]
pub enum PageReadError<Buf> {
    #[error("page check failed")]
    Check(Buf),
    #[error(transparent)]
    Other(anyhow::Error),
}

pub type PageReadResult<Buf> = Result<Buf, PageReadError<Buf>>;

pub trait PageReadResultExt<Buf> {
    fn checked(self) -> Result<Buf>;
    fn unchecked(self) -> Result<Buf>;
}

impl<Buf> PageReadError<Buf> {
    pub fn into_anyhow(self) -> anyhow::Error {
        match self {
            PageReadError::Check(_buf) => anyhow::anyhow!("page check failed"),
            PageReadError::Other(e) => e,
        }
    }
}

impl<Buf> PageReadResultExt<Buf> for PageReadResult<Buf> {
    fn checked(self) -> Result<Buf> {
        self.map_err(PageReadError::into_anyhow)
    }

    fn unchecked(self) -> Result<Buf> {
        match self {
            Ok(buf) => Ok(buf),
            Err(Check(buf)) => Ok(buf),
            Err(PageReadError::Other(err)) => Err(err),
        }
    }
}

#[derive(Builder, Clone)]
pub struct WriteOptions {
    #[builder(default = true)]
    pub(crate) update_checksum: bool,
    #[builder(default = false)]
    pub(crate) overwrite: bool,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            update_checksum: true,
            overwrite: false,
        }
    }
}

impl WriteOptions {
    pub(crate) fn overwrite() -> Self {
        Self::builder().overwrite(true).build()
    }
}

pub trait PageIo: Clone + Send + Sync {
    type Buf: AsMut<[u8]> + AsRef<[u8]> + Send + Debug;

    fn page_size(&self) -> InPgIdx;
    fn buf(&self) -> Self::Buf;
    fn read(&self, pg_idx: PgIdx) -> impl Future<Output = PageReadResult<Self::Buf>> + Send;
    fn write(&self, pg_idx: PgIdx, buf: Self::Buf) -> impl Future<Output = Result<()>> + Send {
        async move {
            self.write_with_options(pg_idx, buf, &WriteOptions::default())
                .await
        }
    }
    fn write_with_options(
        &self,
        pg_idx: PgIdx,
        buf: Self::Buf,
        options: &WriteOptions,
    ) -> impl Future<Output = Result<()>> + Send;
    fn alloc(&self, size: PgIdx) -> impl Future<Output = Result<()>> + Send;
    fn sync(&self) -> impl Future<Output = Result<()>> + Send;
}

#[derive(Clone)]
pub(crate) struct PageIoMemory {
    data: Arc<Mutex<Vec<u8>>>,
    page_size: InPgIdx,
}

impl PageIoMemory {
    pub(crate) fn new(page_size: InPgIdx) -> Self {
        Self {
            data: Arc::new(Mutex::new(Vec::new())),
            page_size,
        }
    }
}

impl PageIo for PageIoMemory {
    type Buf = Vec<u8>;

    fn page_size(&self) -> InPgIdx {
        self.page_size
    }

    fn buf(&self) -> Self::Buf {
        vec![0; self.page_size as usize]
    }

    async fn read(&self, pg_idx: PgIdx) -> PageReadResult<Self::Buf> {
        let start = pg_idx * self.page_size;
        let end = start + self.page_size;
        let data = self.data.lock();
        if end > data.len() as PgIdx {
            return Err(PageReadError::Other(anyhow::anyhow!("Read out of bounds")));
        }
        let buf = data[start as usize..end as usize].to_vec();

        Ok(buf)
    }

    async fn write_with_options(
        &self,
        pg_idx: PgIdx,
        buf: Self::Buf,
        _options: &WriteOptions,
    ) -> Result<()> {
        let start = pg_idx * self.page_size;
        let end = start + self.page_size;
        let mut data = self.data.lock();
        if end > data.len() as PgIdx {
            return Err(anyhow::anyhow!("Write out of bounds"));
        }
        data[start as usize..end as usize].copy_from_slice(&buf);
        Ok(())
    }

    async fn alloc(&self, size: PgIdx) -> Result<()> {
        let mut data = self.data.lock();
        let new_len = data.len() + self.page_size as usize * size as usize;
        data.resize(new_len, 0);
        Ok(())
    }

    async fn sync(&self) -> Result<()> {
        // no-op
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct PageIoRapidHashV3<T: PageIo> {
    pub inner: T,
}

impl<T: PageIo> PageIoRapidHashV3<T> {
    pub fn new(inner: T) -> Self {
        Self { inner }
    }
}

impl<T: Clone + PageIo> Clone for PageIoRapidHashV3<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<B: PageIo> PageIo for PageIoRapidHashV3<B> {
    type Buf = B::Buf;

    fn page_size(&self) -> InPgIdx {
        self.inner.page_size()
    }

    fn buf(&self) -> Self::Buf {
        self.inner.buf()
    }

    async fn read(&self, pg_idx: PgIdx) -> PageReadResult<Self::Buf> {
        let pg = self.inner.read(pg_idx).await?;

        if !has_valid_checksum_rapidhash_v3(pg.as_ref()) {
            return Result::Err(PageReadError::Check(pg));
        }

        Result::Ok(pg)
    }

    async fn write_with_options(
        &self,
        pg_idx: PgIdx,
        mut buf: Self::Buf,
        options: &WriteOptions,
    ) -> Result<()> {
        if options.update_checksum {
            update_checksum_rapidhash_v3(buf.as_mut());
        }
        self.inner.write(pg_idx, buf).await
    }

    async fn alloc(&self, size: PgIdx) -> Result<()> {
        self.inner.alloc(size).await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }
}
