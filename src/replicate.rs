use anyhow::{Result, anyhow};
use arrayvec::ArrayVec;

use crate::{
    bio::{BlockIo, PageReadError, PageReadResult},
    uint::{InPgIdx, PgIdx},
};

const MAX_REPLICATIONS: usize = 4;
const MAX_REPLICATIONS_MIN_ONE: usize = MAX_REPLICATIONS - 1;

#[derive(Clone)]
struct BlockIoReplicate<B: BlockIo> {
    replications: PgIdx,
    inner: B,
}

impl<B: BlockIo> BlockIo for BlockIoReplicate<B> {
    type Buf = B::Buf;

    fn page_size(&self) -> InPgIdx {
        self.inner.page_size()
    }

    fn buf(&self) -> Self::Buf {
        self.inner.buf()
    }

    async fn read(&self, pg_idx: PgIdx) -> PageReadResult<Self::Buf> {
        let pg_idx = pg_idx * self.replications;
        let mut bufs: ArrayVec<Self::Buf, MAX_REPLICATIONS_MIN_ONE> = ArrayVec::new();
        let good_buf;
        loop {
            let ret = self.inner.read(pg_idx + bufs.len() as PgIdx).await;

            match ret {
                Ok(buf) => {
                    good_buf = buf;
                    break;
                }
                Err(PageReadError::Check(buf)) => {
                    if bufs.len() == MAX_REPLICATIONS_MIN_ONE {
                        return Err(PageReadError::Other(anyhow!("every replica is corrupted")));
                    }
                    bufs.push(buf);
                }
                Err(e) => return Err(e),
            }
        }

        // repair
        let mut futs: ArrayVec<_, MAX_REPLICATIONS_MIN_ONE> = ArrayVec::new();
        while let Some(mut buf) = bufs.pop() {
            buf.as_mut().copy_from_slice(good_buf.as_ref());
            futs.push(self.inner.write(pg_idx + bufs.len() as PgIdx, buf));
        }

        while let Some(fut) = futs.pop() {
            fut.await
                .map_err(|e| PageReadError::<Self::Buf>::Other(e))?;
        }

        Ok(good_buf)
    }

    async fn write_with_options(
        &self,
        _pg_idx: crate::uint::PgIdx,
        _buf: Self::Buf,
        _options: &crate::bio::WriteOptions,
    ) -> Result<()> {
        todo!()
    }

    async fn alloc(&self, size: crate::uint::PgIdx) -> Result<()> {
        self.inner.alloc(size * self.replications as PgIdx).await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }
}
