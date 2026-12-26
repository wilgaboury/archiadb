#[cfg(test)]
use std::sync::atomic::AtomicBool;

use anyhow::{Result, bail};
use arrayvec::ArrayVec;

use crate::{
    pio::{PageIo, PageReadError, PageReadResult, PageReadResultExt, WriteOptions},
    uint::{InPgIdx, PgIdx},
    util::{ceil_div, corrupt_checksum, update_checksum_rapidhash_v3},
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
pub(crate) struct PageIoReplicateIntern<B: PageIo> {
    replicas: Replicas,
    stripe: u64,
    inner: B,
}

impl<B: PageIo> PageIoReplicateIntern<B> {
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

impl<B: PageIo> PageIo for PageIoReplicateIntern<B> {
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
                    // TODO: special read for index 0, otherwise clear
                    let mut buf = self.inner.read(idx).await.unchecked()?;
                    update_checksum_rapidhash_v3(buf.as_mut());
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
pub(crate) struct PlockIoReplicateExtern<B: PageIo> {
    first: B,
    second: B,
}

impl<B: PageIo> PlockIoReplicateExtern<B> {
    pub(crate) fn new(first: B, second: B) -> Self {
        assert!(first.page_size() == second.page_size());
        Self { first, second }
    }
}

impl<B: PageIo> PageIo for PlockIoReplicateExtern<B> {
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
            update_checksum_rapidhash_v3(b1.as_mut());
            corrupt_checksum(b1.as_mut());
            update_checksum_rapidhash_v3(b2.as_mut());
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
        pio::{PageIo, PageIoMemory, PageIoRapidHashV3, PageReadResultExt, WriteOptions},
        replicate::{FAIL_AFTER_CLEAR, PageIoReplicateIntern, PlockIoReplicateExtern, Replicas},
        uring::MIN_PAGE_SIZE,
        util::{corrupt_checksum, update_checksum_rapidhash_v3},
    };

    #[tokio::test]
    async fn check_single_basic() -> Result<()> {
        FAIL_AFTER_CLEAR.store(false, Ordering::Release);

        let upio = PageIoRapidHashV3::new(PageIoMemory::new(MIN_PAGE_SIZE));
        upio.alloc(4).await?;
        let pio = PageIoReplicateIntern::new(Replicas::FOUR, 1, upio.clone());

        // clear
        for i in 0..4 {
            let mut buf = upio.buf();
            buf.fill(0);
            upio.write_with_options(
                i,
                buf,
                &WriteOptions::builder().update_checksum(false).build(),
            )
            .await?;
        }

        let mut buf = pio.buf();
        buf.fill(1);
        update_checksum_rapidhash_v3(&mut buf);

        let truth = buf.clone();

        pio.write(0, buf).await?;
        for i in 0..4 {
            let buf = upio.read(i).await.unchecked()?;
            assert_eq!(truth, buf);
        }
        assert_eq!(truth, pio.read(0).await.checked()?);

        for i in 0..3 {
            let mut buf = upio.read(i).await?;
            corrupt_checksum(&mut buf);
            upio.write_with_options(
                i,
                buf,
                &WriteOptions::builder().update_checksum(false).build(),
            )
            .await?;
        }

        assert_eq!(truth, pio.read(0).await.checked()?);
        for i in 0..4 {
            let buf = upio.read(i).await.unchecked()?;
            assert_eq!(truth, buf);
        }

        FAIL_AFTER_CLEAR.store(true, Ordering::Release);

        let mut buf = pio.buf();
        buf.fill(2);
        update_checksum_rapidhash_v3(&mut buf);

        let truth = buf.clone();

        let _ = pio
            .write_with_options(0, buf, &WriteOptions::overwrite())
            .await;

        for i in 0..4 {
            let buf = upio.read(i).await.unchecked()?;
            assert_ne!(truth, buf);
        }

        FAIL_AFTER_CLEAR.store(false, Ordering::Release);

        let _ = pio
            .write_with_options(0, truth.clone(), &WriteOptions::overwrite())
            .await;

        for i in 0..4 {
            let buf = upio.read(i).await.unchecked()?;
            assert_eq!(truth, buf);
        }
        assert_eq!(truth, pio.read(0).await.checked()?);

        Ok(())
    }

    #[tokio::test]
    async fn check_single_striping() -> Result<()> {
        FAIL_AFTER_CLEAR.store(false, Ordering::Release);

        let upio = PageIoRapidHashV3::new(PageIoMemory::new(MIN_PAGE_SIZE));
        let pio = PageIoReplicateIntern::new(Replicas::FOUR, 2, upio.clone());
        pio.alloc(4).await?; // 2 * ceil_div(4,2) * 4 = 16 physical pages

        let mut a = pio.buf();
        a.fill(0xAA);
        update_checksum_rapidhash_v3(&mut a);
        let mut b = pio.buf();
        b.fill(0xBB);
        update_checksum_rapidhash_v3(&mut b);
        let mut c = pio.buf();
        c.fill(0xCC);
        update_checksum_rapidhash_v3(&mut c);
        let mut d = pio.buf();
        d.fill(0xDD);
        update_checksum_rapidhash_v3(&mut d);

        pio.write(0, a.clone()).await?; // physical 0, 2, 4, 6
        pio.write(1, b.clone()).await?; // physical 1, 3, 5, 7
        pio.write(2, c.clone()).await?; // physical 8, 10, 12, 14
        pio.write(3, d.clone()).await?; // physical 9, 11, 13, 15

        for i in 0..4u64 {
            assert_eq!(upio.read(2 * i).await.unchecked()?, a);
            assert_eq!(upio.read(2 * i + 1).await.unchecked()?, b);
            assert_eq!(upio.read(8 + 2 * i).await.unchecked()?, c);
            assert_eq!(upio.read(8 + 2 * i + 1).await.unchecked()?, d);
        }
        Ok(())
    }

    #[tokio::test]
    async fn check_multi() -> Result<()> {
        FAIL_AFTER_CLEAR.store(false, Ordering::Release);

        let upio1 = PageIoRapidHashV3::new(PageIoMemory::new(MIN_PAGE_SIZE));
        upio1.alloc(1).await?;
        let upio2 = PageIoRapidHashV3::new(PageIoMemory::new(MIN_PAGE_SIZE));
        upio2.alloc(1).await?;

        let pio = PlockIoReplicateExtern::new(upio1.clone(), upio2.clone());

        {
            let mut buf = pio.buf();
            buf.fill(0);
            pio.write(0, buf).await?;

            let mut buf = pio.buf();
            buf.fill(1);
            pio.write(0, buf).await?;
        }

        let mut truth = pio.buf();
        truth.fill(1);
        update_checksum_rapidhash_v3(&mut truth);

        assert_eq!(truth, upio1.read(0).await.unchecked()?);
        assert_eq!(truth, upio2.read(0).await.unchecked()?);
        assert_eq!(truth, pio.read(0).await.unchecked()?);

        {
            let mut buf = upio1.read(0).await?;
            corrupt_checksum(&mut buf);
            upio1
                .write_with_options(
                    0,
                    buf,
                    &WriteOptions::builder().update_checksum(false).build(),
                )
                .await?;
        }

        assert_eq!(truth, pio.read(0).await.unchecked()?);
        assert_eq!(truth, upio1.read(0).await.unchecked()?);
        assert_eq!(truth, upio2.read(0).await.unchecked()?);

        FAIL_AFTER_CLEAR.store(true, Ordering::Release);

        let mut not_true1 = pio.buf();
        not_true1.fill(2);
        update_checksum_rapidhash_v3(&mut not_true1);

        let not_true2 = truth;

        let _ = pio
            .write_with_options(0, not_true1.clone(), &WriteOptions::overwrite())
            .await;

        assert_ne!(not_true1, upio1.read(0).await.unchecked()?);
        assert_ne!(not_true1, upio2.read(0).await.unchecked()?);
        assert_ne!(not_true2, upio1.read(0).await.unchecked()?);
        assert_ne!(not_true2, upio2.read(0).await.unchecked()?);

        assert!(matches!(pio.read(0).await.checked(), Err(_)));

        Ok(())
    }
}
