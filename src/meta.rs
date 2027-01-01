use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Result, anyhow};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::{
    const_assert,
    file::DbFile,
    page::PageKind,
    pio::{PageIo, PageReadResultExt, WriteOptions},
    replicate::Replicas,
    uint::{InPgIdxDisk, PgIdx, PgIdxDisk, U16, U64, U128},
    uring::MIN_PAGE_SIZE,
    util::{Checksum, from_bytes, from_bytes_mut, meta_header_version, order_front_back},
};

pub(crate) type MagicType = u128;
pub(crate) type MagicTypeDisk = U128;
/// Random GUID with the last byte set to 255, to signify meta block (little endian)
pub(crate) const MAGIC: MagicType =
    0xa90e_3b4b_1b08_3349_9933_888e_3933_afff | PageKind::Meta as u128;
pub(crate) const NUM_HEADER_PAGES: u64 = 2;

#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum FmtVer {
    V1 = 0,
}

#[repr(C, packed)]
pub(crate) struct FmtVerDisk(U16);

impl FmtVerDisk {
    pub(crate) fn new(value: FmtVer) -> Self {
        Self(U16::new(value as u64))
    }

    pub(crate) fn get(&self) -> FmtVer {
        match self.0.get() {
            0 => FmtVer::V1,
            _ => FmtVer::V1,
        }
    }

    pub(crate) fn set(&mut self, value: FmtVer) {
        self.0.set(value as u64);
    }
}

const CUR_FMT_VER: FmtVer = FmtVer::V1;

impl TryFrom<u64> for FmtVer {
    type Error = anyhow::Error;

    fn try_from(value: u64) -> anyhow::Result<Self> {
        match value {
            0 => Ok(FmtVer::V1),
            _ => Err(anyhow!("invalid format version")),
        }
    }
}

#[repr(C, packed)]
pub(crate) struct Meta {
    pub(crate) magic: MagicTypeDisk,

    pub(crate) fmt_ver: FmtVerDisk,
    pub(crate) pg_size: InPgIdxDisk,
    pub(crate) replicas: u8,
    pub(crate) stripe: PgIdxDisk,
    pub(crate) root1: PgIdxDisk,
    pub(crate) root2: PgIdxDisk,

    pub(crate) version: U64,
    pub(crate) len: PgIdxDisk,

    // global alloc data
    pub(crate) galloc_fidx: PgIdxDisk,
    pub(crate) galloc_bidx: PgIdxDisk,
    pub(crate) galloc_len: PgIdxDisk,
}

const_assert!(size_of::<Meta>() + size_of::<Checksum>() < MIN_PAGE_SIZE as usize);

impl Meta {
    pub(crate) fn init(&mut self, page_size: u64, replicas: Replicas, stripe: PgIdx) {
        self.magic.set(MAGIC);
        self.fmt_ver.set(CUR_FMT_VER);
        self.pg_size.set(page_size);
        self.replicas = replicas as u8;
        self.stripe.set(stripe);
        self.root1.set(NUM_HEADER_PAGES);
        self.root2.set(NUM_HEADER_PAGES + 1);

        self.version.set(0);
        self.len.set(NUM_HEADER_PAGES);

        self.galloc_fidx.set(0);
        self.galloc_bidx.set(0);
    }
}

#[derive(Debug)]
pub(crate) struct MetaHandler {
    fmt_ver: FmtVer,
    page_size: u64,
    root1: u64,
    root2: u64,

    len: AtomicU64,

    inner: Mutex<Inner>,
}

#[derive(Debug)]
struct Inner {
    version: u64,
    is_first: bool,
    front: Box<[u8]>,
    back: Box<[u8]>,
}

impl MetaHandler {
    pub(crate) fn from_file(file: &DbFile) -> Result<Self> {
        let page_size = file.probe_metadata()?.page_size;

        let mut buf1 = vec![0u8; page_size as usize].into_boxed_slice();
        file.read_at(0, &mut buf1)?;
        let mut buf2 = vec![0u8; page_size as usize].into_boxed_slice();
        file.read_at(page_size, &mut buf2)?;

        Self::from_bufs(buf1, buf2)
    }

    pub(crate) async fn from_pio<B: PageIo>(pio: &B) -> Result<Self> {
        let buf1 = pio
            .read(0)
            .await
            .unchecked()?
            .as_ref()
            .to_vec()
            .into_boxed_slice();
        let buf2 = pio
            .read(1)
            .await
            .unchecked()?
            .as_ref()
            .to_vec()
            .into_boxed_slice();

        Self::from_bufs(buf1, buf2)
    }

    pub(crate) fn from_bufs(buf1: Box<[u8]>, buf2: Box<[u8]>) -> Result<Self> {
        let (is_first, front, _, mut back) =
            order_front_back(true, buf1, false, buf2, meta_header_version)?;

        if from_bytes::<MagicTypeDisk>(&front).get() != MAGIC {
            return Err(anyhow!(
                "file is not an archia db file or magic number is corrupted",
            ));
        }

        back.copy_from_slice(&front);

        let meta = from_bytes::<Meta>(&front);

        Ok(Self {
            fmt_ver: meta.fmt_ver.get(),
            page_size: meta.pg_size.get(),
            root1: meta.root1.get(),
            root2: meta.root2.get(),
            len: AtomicU64::new(meta.len.get()),
            inner: Mutex::new(Inner {
                version: meta.version.get(),
                is_first,
                front,
                back,
            }),
        })
    }

    pub(crate) fn fmt_ver(&self) -> FmtVer {
        self.fmt_ver
    }

    pub(crate) fn page_size(&self) -> u64 {
        self.page_size
    }

    pub(crate) fn root1(&self) -> u64 {
        self.root1
    }

    pub(crate) fn root2(&self) -> u64 {
        self.root2
    }

    pub(crate) fn len(&self) -> u64 {
        self.len.load(Ordering::Acquire)
    }

    pub(crate) async fn mutate_async<B: PageIo>(
        &self,
        pio: &B,
        f: impl FnOnce(&mut Meta),
    ) -> Result<()> {
        let mut inner_guard = self.inner.lock().await;
        let inner = &mut *inner_guard;
        let len = {
            inner.version += 1;
            inner.back.copy_from_slice(&inner.front);
            let meta = from_bytes_mut::<Meta>(&mut inner.back);
            f(meta);
            meta.version.set(inner.version);
            let len = meta.len.get();

            let pg_idx = if inner.is_first { 1 } else { 0 };
            {
                let mut buf = pio.buf();
                buf.as_mut().copy_from_slice(&inner.back);
                pio.write_with_options(pg_idx, buf, &WriteOptions::overwrite())
                    .await?;
                pio.sync().await?;
            }

            std::mem::swap(&mut inner.front, &mut inner.back);
            inner.is_first = !inner.is_first;
            len
        };
        self.len.store(len, Ordering::Release);

        Ok(())
    }

    pub(crate) async fn access_async<T>(&self, f: impl FnOnce(&Meta) -> T) -> T {
        let mut inner_guard = self.inner.lock().await;
        let inner = &mut *inner_guard;
        let meta = from_bytes::<Meta>(&inner.front);
        f(meta)
    }
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::{Seek, SeekFrom, Write};

    use anyhow::Result;
    use function_name::named;

    use crate::meta::{CUR_FMT_VER, MAGIC, Meta};
    use crate::pio::PageIo;
    use crate::replicate::Replicas;
    use crate::test::TmpDir;
    use crate::util::{from_bytes, from_bytes_mut, update_checksum_rapidhash_v3};

    #[named]
    #[test]
    fn test_mutate_async() -> Result<()> {
        let temp_dir = TmpDir::new(function_name!())?;

        let (fio, meta_hand) = temp_dir.pio_and_meta_at("sync.db")?;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;

        let result: Result<()> = rt.block_on(async {
            meta_hand.mutate_async(&fio, |m| m.len.set(100)).await?;
            let buf = fio.read(1).await?;
            let meta = from_bytes::<Meta>(&buf.as_ref());
            assert_eq!(meta.len.get(), 100);

            meta_hand.mutate_async(&fio, |m| m.len.set(101)).await?;
            let buf = fio.read(0).await?;
            let meta = from_bytes::<Meta>(&buf.as_ref());
            assert_eq!(meta.len.get(), 101);

            meta_hand
                .mutate_async(&fio, |m| m.len.set(0x0000005544332211))
                .await?;
            let buf = fio.read(1).await?;
            let meta = from_bytes::<Meta>(&buf.as_ref());
            assert_eq!(meta.len.get(), 0x0000005544332211);

            Ok(())
        });
        result?;

        Ok(())
    }

    #[named]
    #[test]
    fn test_get() -> Result<()> {
        let temp_dir = TmpDir::new(function_name!())?;
        let meta_hand = temp_dir.meta_at("sync.db")?;

        assert_eq!(meta_hand.fmt_ver(), CUR_FMT_VER);
        assert_eq!(meta_hand.root1(), 2);
        assert_eq!(meta_hand.root2(), 3);

        Ok(())
    }

    #[named]
    #[test]
    fn test_corrption() -> Result<()> {
        fn corrupt_page(file: &mut File, page_size: u64, page_num: u64) -> Result<()> {
            file.seek(SeekFrom::Start(page_num * page_size))?;
            file.write_all(&[0u8; 1])?;
            Ok(())
        }

        fn fix_corrupt_page(file: &mut File, page_size: u64, page_num: u64) -> Result<()> {
            file.seek(SeekFrom::Start(page_num * page_size))?;
            file.write_all(&MAGIC.to_le_bytes()[0..1])?;
            Ok(())
        }

        let temp_dir = TmpDir::new(function_name!())?;
        let loc = "meta.db";
        let page_size = {
            let meta_hand = temp_dir.meta_at(loc)?;
            meta_hand.page_size
        };
        let mut file = temp_dir.file_raw_at(loc)?;

        corrupt_page(&mut file, page_size, 0)?;
        corrupt_page(&mut file, page_size, 1)?;
        {
            assert!(temp_dir.meta_at(loc).is_err());
        }

        fix_corrupt_page(&mut file, page_size, 0)?;
        {
            assert!(temp_dir.meta_at(loc)?.inner.blocking_lock().is_first);
        }

        corrupt_page(&mut file, page_size, 0)?;
        fix_corrupt_page(&mut file, page_size, 1)?;
        {
            assert!(!temp_dir.meta_at(loc)?.inner.blocking_lock().is_first);
        }

        fix_corrupt_page(&mut file, page_size, 0)?;
        {
            assert!(temp_dir.meta_at(loc)?.inner.blocking_lock().is_first);
        }

        let mut buf = vec![0u8; page_size as usize];
        {
            let meta = from_bytes_mut::<Meta>(&mut buf);
            meta.init(page_size, Replicas::ONE, 1);
            meta.version.set(meta.version.get() + 1);
        }
        update_checksum_rapidhash_v3(&mut buf);

        file.seek(SeekFrom::Start(page_size))?;
        file.write_all(&buf)?;
        {
            let meta_hand = temp_dir.meta_at(loc)?;
            let inner = meta_hand.inner.blocking_lock();
            assert!(!inner.is_first);
            assert_eq!(1, inner.version);
        }

        Ok(())
    }
}
