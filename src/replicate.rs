use anyhow::Result;
use arrayvec::ArrayVec;

use crate::{
    bio::{BlockIo, PageReadError, PageReadResult, WriteOptions},
    uint::{InPgIdx, PgIdx},
};

const MAX_REPLICATIONS: usize = 4;
const MAX_REPLICATIONS_MIN_ONE: usize = MAX_REPLICATIONS - 1;

#[derive(Clone)]
struct BlockIoReplicate<B: BlockIo> {
    replications: usize,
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
        let pg_idx = pg_idx * self.replications as PgIdx;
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
                    if bufs.len() >= self.replications {
                        return Err(PageReadError::Check(buf));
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
        pg_idx: PgIdx,
        buf: Self::Buf,
        options: &WriteOptions,
    ) -> Result<()> {
        let pg_idx = pg_idx * self.replications as PgIdx;
        let mut futs: ArrayVec<_, MAX_REPLICATIONS> = ArrayVec::new();
        for i in 0u64..((self.replications - 1) as PgIdx) {
            let mut copy_buf = self.inner.buf();
            copy_buf.as_mut().copy_from_slice(buf.as_ref());
            futs.push(self.inner.write_with_options(pg_idx + i, copy_buf, options))
        }
        futs.push(self.inner.write_with_options(
            pg_idx + (self.replications - 1) as PgIdx,
            buf,
            options,
        ));

        while let Some(fut) = futs.pop() {
            fut.await?;
        }

        Ok(())
    }

    async fn alloc(&self, size: PgIdx) -> Result<()> {
        self.inner.alloc(size * self.replications as PgIdx).await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }
}
