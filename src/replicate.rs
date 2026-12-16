#[cfg(test)]
use std::sync::atomic::AtomicBool;

use anyhow::Result;
use arrayvec::ArrayVec;

use crate::{
    bio::{BlockIo, PageReadError, PageReadResult, WriteOptions},
    uint::{InPgIdx, PgIdx},
    util::{corrupt_checksum, update_checksum},
};

#[cfg(test)]
static FAIL_AFTER_CLEAR: AtomicBool = AtomicBool::new(false);

const MAX_REPLICATIONS: usize = 4;
const MAX_REPLICATIONS_MIN_ONE: usize = MAX_REPLICATIONS - 1;

#[repr(usize)]
#[derive(Clone, Copy)]
pub(crate) enum Replicas {
    ONE = 1,
    TWO,
    THREE,
    FOUR,
}

#[derive(Clone)]
pub(crate) struct BlockIoReplicate<B: BlockIo> {
    replicas: Replicas,
    inner: B,
}

impl<B: BlockIo> BlockIoReplicate<B> {
    pub(crate) fn new(replicas: Replicas, inner: B) -> Self {
        Self { replicas, inner }
    }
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
        let pg_idx = pg_idx * self.replicas as PgIdx;
        let mut bufs: ArrayVec<Self::Buf, MAX_REPLICATIONS> = ArrayVec::new();
        let good_buf;
        loop {
            let ret = self.inner.read(pg_idx + bufs.len() as PgIdx).await;

            match ret {
                Ok(buf) => {
                    good_buf = buf;
                    break;
                }
                Err(PageReadError::Check(buf)) => {
                    if bufs.len() >= self.replicas as usize {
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

    /// We don't have to worry about concurrent writes to the same page because the database
    /// is copy on write and does higher level locking to prevent such cases. If this I/O interface
    /// was being used raw, we would need to do index level locking to prevent interleaved writes.
    async fn write_with_options(
        &self,
        pg_idx: PgIdx,
        buf: Self::Buf,
        options: &WriteOptions,
    ) -> Result<()> {
        let pg_idx = pg_idx * self.replicas as PgIdx;

        if options.overwrite && self.replicas as usize > 0 {
            // it is impossible to keep correctness without clearing current contents

            let mut options = options.clone();
            options.update_checksum = false;
            {
                let mut futs: ArrayVec<_, MAX_REPLICATIONS> = ArrayVec::new();
                for i in 0..self.replicas as PgIdx {
                    let mut buf = self.inner.buf();
                    buf.as_mut().fill(0);
                    update_checksum(buf.as_mut());
                    corrupt_checksum(buf.as_mut()); // intentially write bad data

                    futs.push(self.inner.write_with_options(pg_idx + i, buf, &options));
                }
                while let Some(fut) = futs.pop() {
                    fut.await?;
                }
            }
            self.sync().await?;
        }

        #[cfg(test)]
        {
            use anyhow::anyhow;
            use std::sync::atomic::Ordering;

            if FAIL_AFTER_CLEAR.load(Ordering::Acquire) {
                return Err(anyhow!("failing here for test"));
            }
        }

        let mut futs: ArrayVec<_, MAX_REPLICATIONS> = ArrayVec::new();
        for i in 0u64..self.replicas as PgIdx - 1 {
            let mut copy_buf = self.inner.buf();
            copy_buf.as_mut().copy_from_slice(buf.as_ref());
            futs.push(self.inner.write_with_options(pg_idx + i, copy_buf, options))
        }
        futs.push(
            self.inner
                .write_with_options(pg_idx + self.replicas as PgIdx - 1, buf, options),
        );

        while let Some(fut) = futs.pop() {
            fut.await?;
        }

        Ok(())
    }

    async fn alloc(&self, size: PgIdx) -> Result<()> {
        self.inner.alloc(size * self.replicas as PgIdx).await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use anyhow::Result;

    use crate::{
        bio::{BlockIo, BlockIoMemory, BlockIoRapidHash, PageReadResultExt, WriteOptions},
        replicate::{BlockIoReplicate, FAIL_AFTER_CLEAR, Replicas},
        uring::MIN_PAGE_SIZE,
        util::{corrupt_checksum, update_checksum},
    };

    #[tokio::test]
    async fn check() -> Result<()> {
        let ubio = BlockIoRapidHash::new(BlockIoMemory::new(MIN_PAGE_SIZE));
        ubio.alloc(4).await?;
        let bio = BlockIoReplicate::new(Replicas::FOUR, ubio.clone());

        // clear
        for i in 0..4 {
            let mut buf = ubio.buf();
            buf.fill(0);
            ubio.write_with_options(
                i,
                buf,
                &WriteOptions::builder().update_checksum(false).build(),
            )
            .await?;
        }

        let mut buf = bio.buf();
        buf.fill(1);
        update_checksum(&mut buf);

        let truth = buf.clone();

        bio.write(0, buf).await?;
        for i in 0..4 {
            let buf = ubio.read(i).await.unchecked()?;
            assert_eq!(truth, buf);
        }
        assert_eq!(truth, bio.read(0).await.checked()?);

        for i in 0..3 {
            let mut buf = ubio.read(i).await?;
            corrupt_checksum(&mut buf);
            ubio.write_with_options(
                i,
                buf,
                &WriteOptions::builder().update_checksum(false).build(),
            )
            .await?;
        }

        assert_eq!(truth, bio.read(0).await.checked()?);
        for i in 0..4 {
            let buf = ubio.read(i).await.unchecked()?;
            assert_eq!(truth, buf);
        }

        FAIL_AFTER_CLEAR.store(true, Ordering::Release);

        let mut buf = bio.buf();
        buf.fill(2);
        update_checksum(&mut buf);

        let truth = buf.clone();

        let _ = bio
            .write_with_options(0, buf, &WriteOptions::builder().overwrite(true).build())
            .await;

        for i in 0..4 {
            let buf = ubio.read(i).await.unchecked()?;
            assert_ne!(truth, buf);
        }

        FAIL_AFTER_CLEAR.store(false, Ordering::Release);

        let _ = bio
            .write_with_options(
                0,
                truth.clone(),
                &WriteOptions::builder().overwrite(true).build(),
            )
            .await;

        for i in 0..4 {
            let buf = ubio.read(i).await.unchecked()?;
            assert_eq!(truth, buf);
        }
        assert_eq!(truth, bio.read(0).await.checked()?);

        Ok(())
    }
}
