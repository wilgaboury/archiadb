#[cfg(test)]
use std::sync::atomic::AtomicBool;

use anyhow::{Result, bail};
use arrayvec::ArrayVec;

use crate::{
    bio::{BlockIo, PageReadError, PageReadResult, PageReadResultExt, WriteOptions},
    uint::{InPgIdx, PgIdx},
    util::{ceil_div, corrupt_checksum, update_checksum},
};

#[cfg(test)]
static FAIL_AFTER_CLEAR: AtomicBool = AtomicBool::new(false);

const MAX_REPLICATIONS: usize = 4;
const MAX_REPLICATIONS_MIN_ONE: usize = MAX_REPLICATIONS - 1;

#[repr(u8)]
#[derive(Clone, Copy, Debug)]
pub enum Replicas {
    ONE = 1,
    TWO,
    THREE,
    FOUR,
}

impl TryFrom<u8> for Replicas {
    type Error = anyhow::Error;

    fn try_from(value: u8) -> Result<Self> {
        Ok(match value {
            1 => Replicas::ONE,
            2 => Replicas::TWO,
            3 => Replicas::THREE,
            4 => Replicas::FOUR,
            _ => bail!("could not match, {}", value),
        })
    }
}

#[derive(Clone)]
pub(crate) struct BlockIoReplicateIntern<B: BlockIo> {
    replicas: Replicas,
    stripe: u64,
    inner: B,
}

impl<B: BlockIo> BlockIoReplicateIntern<B> {
    pub(crate) fn new(replicas: Replicas, stripe: u64, inner: B) -> Self {
        assert!(stripe > 0);
        Self {
            replicas,
            stripe,
            inner,
        }
    }

    fn map_idx(&self, pg_idx: PgIdx, replica_idx: u64) -> PgIdx {
        logical_to_physical_intern(pg_idx, replica_idx, self.replicas as u64, self.stripe)
    }
}

impl<B: BlockIo> BlockIo for BlockIoReplicateIntern<B> {
    type Buf = B::Buf;

    fn page_size(&self) -> InPgIdx {
        self.inner.page_size()
    }

    fn buf(&self) -> Self::Buf {
        self.inner.buf()
    }

    // note: trying to track and skip over bad pages has some issues. Consider writes are pre-emptively
    // skipped for a bad page in a replica set, then the file is moved to a good disk, then new read
    // reads stale data. Also, tracking underlynig block indexes only makes sense on hdds not ssds.
    async fn read(&self, pg_idx: PgIdx) -> PageReadResult<Self::Buf> {
        if self.replicas as usize == 1 {
            return self.inner.read(pg_idx).await;
        }

        let mut bufs: ArrayVec<Self::Buf, MAX_REPLICATIONS> = ArrayVec::new();
        let good_buf;
        loop {
            let ret = self
                .inner
                .read(self.map_idx(pg_idx, bufs.len() as PgIdx))
                .await;

            match ret {
                Ok(buf) => {
                    good_buf = buf;
                    break;
                }
                Err(e) => {
                    if bufs.len() >= self.replicas as usize {
                        return Err(e);
                    }
                    let buf = match e {
                        PageReadError::Check(buf) => buf,
                        PageReadError::Other(_) => self.inner.buf(),
                    };
                    bufs.push(buf);
                }
            }
        }

        // repair
        let mut futs: ArrayVec<_, MAX_REPLICATIONS_MIN_ONE> = ArrayVec::new();
        while let Some(mut buf) = bufs.pop() {
            buf.as_mut().copy_from_slice(good_buf.as_ref());
            futs.push(
                self.inner
                    .write(self.map_idx(pg_idx, bufs.len() as PgIdx), buf),
            );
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
        if self.replicas as usize == 1 {
            return self.inner.write_with_options(pg_idx, buf, options).await;
        }

        if options.overwrite {
            // it is impossible to keep correctness without clearing current contents

            let mut options = options.clone();
            options.update_checksum = false;
            {
                let mut futs: ArrayVec<_, MAX_REPLICATIONS> = ArrayVec::new();
                for i in 0..self.replicas as PgIdx {
                    // TODO: parallelize reads
                    let idx = self.map_idx(pg_idx, i);

                    // read is important here because clearing the first meta buf could cause a file probe failure
                    let mut buf = self.inner.read(idx).await.unchecked()?;
                    update_checksum(buf.as_mut());
                    corrupt_checksum(buf.as_mut());

                    futs.push(self.inner.write_with_options(idx, buf, &options));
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
            futs.push(
                self.inner
                    .write_with_options(self.map_idx(pg_idx, i), copy_buf, options),
            )
        }
        futs.push(self.inner.write_with_options(
            self.map_idx(pg_idx, self.replicas as PgIdx - 1),
            buf,
            options,
        ));

        while let Some(fut) = futs.pop() {
            fut.await?;
        }

        Ok(())
    }

    async fn alloc(&self, size: PgIdx) -> Result<()> {
        let new_size = self.stripe * ceil_div(size, self.stripe) * self.replicas as PgIdx;
        self.inner.alloc(new_size).await
    }

    async fn sync(&self) -> Result<()> {
        self.inner.sync().await
    }
}

#[derive(Clone)]
pub(crate) struct BlockIoReplicateExtern<B: BlockIo> {
    first: B,
    second: B,
}

impl<B: BlockIo> BlockIoReplicateExtern<B> {
    pub(crate) fn new(first: B, second: B) -> Self {
        assert!(first.page_size() == second.page_size());
        Self { first, second }
    }
}

impl<B: BlockIo> BlockIo for BlockIoReplicateExtern<B> {
    type Buf = B::Buf;

    fn page_size(&self) -> InPgIdx {
        self.first.page_size()
    }

    fn buf(&self) -> Self::Buf {
        self.first.buf()
    }

    async fn read(&self, pg_idx: PgIdx) -> PageReadResult<Self::Buf> {
        match self.first.read(pg_idx).await {
            Ok(buf) => Ok(buf),
            Err(_) => match self.second.read(pg_idx).await {
                Ok(sbuf) => {
                    let mut copy = self.first.buf();
                    copy.as_mut().copy_from_slice(sbuf.as_ref());
                    self.first
                        .write(pg_idx, copy)
                        .await
                        .map_err(|e| PageReadError::<Self::Buf>::Other(e))?;
                    let mut ret = self.first.buf();
                    ret.as_mut().copy_from_slice(sbuf.as_ref());
                    Ok(ret)
                }
                Err(e) => Err(e),
            },
        }
    }

    async fn write_with_options(
        &self,
        pg_idx: PgIdx,
        buf: Self::Buf,
        options: &WriteOptions,
    ) -> Result<()> {
        if options.overwrite {
            let mut b1 = self.first.read(pg_idx).await.unchecked()?;
            let mut b2 = self.second.read(pg_idx).await.unchecked()?;
            update_checksum(b1.as_mut());
            corrupt_checksum(b1.as_mut());
            update_checksum(b2.as_mut());
            corrupt_checksum(b2.as_mut());

            let mut options = options.clone();
            options.update_checksum = false;
            {
                join_results(futures::join!(
                    self.first.write_with_options(pg_idx, b1, &options),
                    self.second.write_with_options(pg_idx, b2, &options)
                ))?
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

        let mut sbuf = self.second.buf();
        sbuf.as_mut().copy_from_slice(buf.as_ref());

        join_results(futures::join!(
            self.first.write_with_options(pg_idx, buf, &options),
            self.second.write_with_options(pg_idx, sbuf, &options)
        ))
    }

    async fn alloc(&self, size: PgIdx) -> Result<()> {
        join_results(futures::join!(
            self.first.alloc(size),
            self.second.alloc(size)
        ))
    }

    async fn sync(&self) -> Result<()> {
        join_results(futures::join!(self.first.sync(), self.second.sync()))
    }
}

fn clear_corrupt_buf(buf: &mut [u8]) {
    buf.fill(0);
    update_checksum(buf);
    corrupt_checksum(buf);
}

fn join_results<R, E>(tup: (Result<R, E>, Result<R, E>)) -> Result<R, E> {
    match tup {
        (Ok(r), Ok(_)) => Ok(r),
        (Err(e), _) => Err(e),
        (_, Err(e)) => Err(e),
    }
}

pub(crate) fn logical_to_physical_intern(
    pg_idx: PgIdx,
    replica_idx: u64,
    replicas: u64,
    stripe: u64,
) -> PgIdx {
    debug_assert!(replica_idx < replicas);
    let group = pg_idx / stripe;
    let offset = pg_idx % stripe;
    (group * replicas as u64 + replica_idx as u64) * stripe + offset
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use anyhow::Result;

    use crate::{
        bio::{BlockIo, BlockIoMemory, BlockIoRapidHash, PageReadResultExt, WriteOptions},
        replicate::{BlockIoReplicateExtern, BlockIoReplicateIntern, FAIL_AFTER_CLEAR, Replicas},
        uring::MIN_PAGE_SIZE,
        util::{corrupt_checksum, update_checksum},
    };

    #[tokio::test]
    async fn check_single_basic() -> Result<()> {
        FAIL_AFTER_CLEAR.store(false, Ordering::Release);

        let ubio = BlockIoRapidHash::new(BlockIoMemory::new(MIN_PAGE_SIZE));
        ubio.alloc(4).await?;
        let bio = BlockIoReplicateIntern::new(Replicas::FOUR, 1, ubio.clone());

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

    #[tokio::test]
    async fn check_single_striping() -> Result<()> {
        FAIL_AFTER_CLEAR.store(false, Ordering::Release);

        let ubio = BlockIoRapidHash::new(BlockIoMemory::new(MIN_PAGE_SIZE));
        let bio = BlockIoReplicateIntern::new(Replicas::FOUR, 2, ubio.clone());
        bio.alloc(4).await?; // 2 * ceil_div(4,2) * 4 = 16 physical pages

        let mut a = bio.buf();
        a.fill(0xAA);
        update_checksum(&mut a);
        let mut b = bio.buf();
        b.fill(0xBB);
        update_checksum(&mut b);
        let mut c = bio.buf();
        c.fill(0xCC);
        update_checksum(&mut c);
        let mut d = bio.buf();
        d.fill(0xDD);
        update_checksum(&mut d);

        bio.write(0, a.clone()).await?; // physical 0, 2, 4, 6
        bio.write(1, b.clone()).await?; // physical 1, 3, 5, 7
        bio.write(2, c.clone()).await?; // physical 8, 10, 12, 14
        bio.write(3, d.clone()).await?; // physical 9, 11, 13, 15

        for i in 0..4u64 {
            assert_eq!(ubio.read(2 * i).await.unchecked()?, a);
            assert_eq!(ubio.read(2 * i + 1).await.unchecked()?, b);
            assert_eq!(ubio.read(8 + 2 * i).await.unchecked()?, c);
            assert_eq!(ubio.read(8 + 2 * i + 1).await.unchecked()?, d);
        }
        Ok(())
    }

    #[tokio::test]
    async fn check_multi() -> Result<()> {
        FAIL_AFTER_CLEAR.store(false, Ordering::Release);

        let ubio1 = BlockIoRapidHash::new(BlockIoMemory::new(MIN_PAGE_SIZE));
        ubio1.alloc(1).await?;
        let ubio2 = BlockIoRapidHash::new(BlockIoMemory::new(MIN_PAGE_SIZE));
        ubio2.alloc(1).await?;

        let bio = BlockIoReplicateExtern::new(ubio1.clone(), ubio2.clone());

        {
            let mut buf = bio.buf();
            buf.fill(0);
            bio.write(0, buf).await?;

            let mut buf = bio.buf();
            buf.fill(1);
            bio.write(0, buf).await?;
        }

        let mut truth = bio.buf();
        truth.fill(1);
        update_checksum(&mut truth);

        assert_eq!(truth, ubio1.read(0).await.unchecked()?);
        assert_eq!(truth, ubio2.read(0).await.unchecked()?);
        assert_eq!(truth, bio.read(0).await.unchecked()?);

        {
            let mut buf = ubio1.read(0).await?;
            corrupt_checksum(&mut buf);
            ubio1
                .write_with_options(
                    0,
                    buf,
                    &WriteOptions::builder().update_checksum(false).build(),
                )
                .await?;
        }

        assert_eq!(truth, bio.read(0).await.unchecked()?);
        assert_eq!(truth, ubio1.read(0).await.unchecked()?);
        assert_eq!(truth, ubio2.read(0).await.unchecked()?);

        FAIL_AFTER_CLEAR.store(true, Ordering::Release);

        let mut not_true1 = bio.buf();
        not_true1.fill(2);
        update_checksum(&mut not_true1);

        let not_true2 = truth;

        let _ = bio
            .write_with_options(
                0,
                not_true1.clone(),
                &WriteOptions::builder().overwrite(true).build(),
            )
            .await;

        assert_ne!(not_true1, ubio1.read(0).await.unchecked()?);
        assert_ne!(not_true1, ubio2.read(0).await.unchecked()?);
        assert_ne!(not_true2, ubio1.read(0).await.unchecked()?);
        assert_ne!(not_true2, ubio2.read(0).await.unchecked()?);

        assert!(matches!(bio.read(0).await.checked(), Err(_)));

        Ok(())
    }
}
