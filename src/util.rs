use rapidhash::v3::rapidhash_v3;
use rustix::fs::fstatvfs;
use std::{
    alloc::{Layout, alloc},
    cmp,
    collections::BTreeSet,
    fs::File,
    os::fd::AsFd,
    panic,
    path::Path,
    pin::Pin,
    slice,
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow, bail};

use crate::{
    bnode::BNodeRootHeader,
    db::DbInner,
    key::{KeyPath, KeyPathBuf},
    key_path,
    meta::Meta,
    pio::{PageIo, PageIoDefault, PageReadResultExt},
    uint::{InPgIdx, PgIdx, U64},
    uring::PageBuf,
};

#[macro_export]
macro_rules! const_assert {
    ($($arg:tt)*) => {
        const _: () = assert!($($arg)*);
    };
}

pub(crate) const ROOT_PAGE_IDX_1: PgIdx = 3;
pub(crate) const ROOT_PAGE_IDX_2: PgIdx = 4;

pub const MAX_KEY_PATH_LEN: usize = u8::MAX as usize;
pub const MAX_KEY_SIZE: usize = u8::MAX as usize;
pub const MIN_PAGE_SIZE: u64 = 4096; // 4kb
pub const MAX_PAGE_SIZE: u64 = 65536; // 64kb

pub fn fs_block_size<P: AsRef<Path>>(path: P) -> Result<InPgIdx> {
    let file = File::open(path)?;
    let fd = file.as_fd();
    let fstatvfs = fstatvfs(fd)?;
    Ok(fstatvfs.f_bsize)
}

/// file must exist
pub fn default_page_size<P: AsRef<Path>>(path: P) -> Result<u64> {
    let block_size: u64 = fs_block_size(path)?;
    if block_size >= MIN_PAGE_SIZE && block_size <= MAX_PAGE_SIZE && block_size % MIN_PAGE_SIZE == 0
    {
        Ok(block_size)
    } else {
        Ok(MIN_PAGE_SIZE)
    }
}

pub(crate) type Checksum = u64;
pub(crate) type ChecksumDisk = U64;

pub(crate) fn update_checksum_rapidhash_v3(buf: &mut [u8]) {
    let len = buf.len();
    let checksum = rapidhash_v3(&buf[..len - size_of::<ChecksumDisk>()]);
    from_bytes_mut::<ChecksumDisk>(&mut buf[len - size_of::<ChecksumDisk>()..]).set(checksum);
}

pub(crate) fn has_valid_checksum_rapidhash_v3(buf: &[u8]) -> bool {
    let len = buf.len();
    let disk_checksum = from_bytes::<ChecksumDisk>(&buf[len - size_of::<ChecksumDisk>()..]).get();
    let content_checksum = rapidhash_v3(&buf[..len - size_of::<ChecksumDisk>()]);
    disk_checksum == content_checksum
}

pub(crate) fn from_bytes<T>(buf: &[u8]) -> &T {
    assert!(buf.len() >= size_of::<T>(), "buffer too small for type");
    assert_eq!(
        buf.as_ptr() as usize % align_of::<T>(),
        0,
        "buffer misaligned for type"
    );
    unsafe { &*(buf.as_ptr() as *const T) }
}

pub(crate) fn from_bytes_mut<T>(buf: &mut [u8]) -> &mut T {
    assert!(buf.len() >= size_of::<T>(), "buffer too small for type");
    assert_eq!(
        buf.as_ptr() as usize % align_of::<T>(),
        0,
        "buffer misaligned for type"
    );
    unsafe { &mut *(buf.as_mut_ptr() as *mut T) }
}

pub fn as_bytes<T>(p: &T) -> &[u8] {
    unsafe { slice::from_raw_parts(p as *const T as *const u8, size_of::<T>()) }
}

pub(crate) fn order_front_back<V, B: AsRef<[u8]>, F: Fn(&B) -> u64>(
    v1: V,
    b1: B,
    v2: V,
    b2: B,
    version: F,
) -> Result<(V, B, V, B)> {
    let pg1_checksum_valid = has_valid_checksum_rapidhash_v3(&b1.as_ref());
    let pg2_checksum_valid = has_valid_checksum_rapidhash_v3(&b2.as_ref());

    if !pg1_checksum_valid && !pg2_checksum_valid {
        bail!("both invalid")
    } else if pg1_checksum_valid && !pg2_checksum_valid {
        Ok((v1, b1, v2, b2))
    } else if !pg1_checksum_valid && pg2_checksum_valid {
        Ok((v2, b2, v1, b1))
    } else {
        // Both checksums are valid, choose the one with higher version
        let keep_order = version(&b1) >= version(&b2);
        if keep_order {
            Ok((v1, b1, v2, b2))
        } else {
            Ok((v2, b2, v1, b1))
        }
    }
}

pub(crate) fn btree_header_version<P: AsRef<[u8]>>(pg: &P) -> u64 {
    let root = from_bytes::<BNodeRootHeader>(&pg.as_ref());
    root.version.get()
}

pub(crate) fn meta_header_version<P: AsRef<[u8]>>(pg: &P) -> u64 {
    let root = from_bytes::<Meta>(&pg.as_ref());
    root.version.get()
}

pub(crate) async fn read_root_w_retry<B: PageIo>(
    db: &DbInner<B>,
    key: impl AsRef<KeyPath>,
    pg_idx1: PgIdx,
    pg_idx2: PgIdx,
    timeout: Duration,
) -> Result<(PgIdx, B::Buf, PgIdx, B::Buf)> {
    let start = Instant::now();
    loop {
        let pg1 = db.pio.read(pg_idx1).await.unchecked()?;
        let pg2 = db.pio.read(pg_idx2).await.unchecked()?;
        if let Ok(ret) = order_front_back(pg_idx1, pg1, pg_idx2, pg2, btree_header_version) {
            return Ok(ret);
        }

        if Instant::now().duration_since(start) >= timeout {
            break;
        }
    }

    let carc = db.write_locks.get(key.as_ref().to_owned());
    let _gaurd = carc.lock().await;
    let pg1 = db.pio.read(pg_idx1).await.unchecked()?;
    let pg2 = db.pio.read(pg_idx2).await.unchecked()?;
    order_front_back(pg_idx1, pg1, pg_idx2, pg2, btree_header_version)
}

pub(crate) fn ceil_div(num: u64, den: u64) -> u64 {
    (num + den - 1) / den
}

pub(crate) struct FrontBack {
    front: PgIdx,
    back: PgIdx,
}

impl FrontBack {
    pub(crate) fn new(front: PgIdx, back: PgIdx) -> Self {
        Self { front, back }
    }

    pub(crate) async fn from_roots(
        fio: &PageIoDefault,
        pg_idx_1: PgIdx,
        pg_idx_2: PgIdx,
    ) -> Result<(FrontBack, PageBuf)> {
        let pg1 = fio.read(pg_idx_1).await?;
        let pg2 = fio.read(pg_idx_2).await?;
        let (front, buf, back, _) =
            order_front_back(pg_idx_1, pg1, pg_idx_2, pg2, btree_header_version)?;
        Ok((Self { front, back }, buf))
    }

    pub(crate) fn front(&self) -> PgIdx {
        self.front
    }

    pub(crate) fn back(&self) -> PgIdx {
        self.back
    }

    pub(crate) fn tuple(&self) -> (PgIdx, PgIdx) {
        (self.front, self.back)
    }

    pub(crate) fn flip(&mut self) {
        std::mem::swap(&mut self.front, &mut self.back);
    }
}

pub(crate) fn catch_unwind_anyhow<F, T>(f: F) -> Result<T>
where
    F: FnOnce() -> Result<T> + panic::UnwindSafe,
{
    let result = panic::catch_unwind(f);
    match result {
        Ok(inner_result) => inner_result, // propagate any inner anyhow::Error
        Err(payload) => {
            // Convert the panic payload to a String
            let msg = if let Some(s) = payload.downcast_ref::<&str>() {
                s.to_string()
            } else if let Some(s) = payload.downcast_ref::<String>() {
                s.clone()
            } else {
                "unknown panic".to_string()
            };
            Err(anyhow!("thread panicked: {}", msg))
        }
    }
}

pub(crate) fn lca<'a>(iter: impl IntoIterator<Item = &'a KeyPath>) -> KeyPathBuf {
    let mut iter = iter.into_iter();
    let first = iter.next();
    let mut lca = match first {
        Some(path) => path.to_owned(),
        None => return key_path![].to_owned(),
    };

    for path in iter {
        let len = lca
            .into_iter()
            .zip(path)
            .take_while(|(k1, k2)| k1 == k2)
            .count();

        while lca.len() > len {
            lca.pop();
        }

        if lca.len() == 0 {
            return lca;
        }
    }

    lca
}

pub(crate) fn collect_intermediary_decendants<'a>(
    lca: &KeyPath,
    iter: impl IntoIterator<Item = &'a KeyPath>,
) -> BTreeSet<KeyPathBuf> {
    let mut set = BTreeSet::new();
    set.insert(lca.to_owned());

    for path in iter {
        let mut buf = path.to_owned();
        while buf.as_ref() != lca {
            set.insert(buf.clone());
            buf.pop();
        }
    }

    set
}

/// because Vec does not provide a garunteed drop order
pub(crate) struct LockVec<T>(pub(crate) Vec<T>);

impl<T> Drop for LockVec<T> {
    fn drop(&mut self) {
        while !self.0.is_empty() {
            drop(self.0.pop());
        }
    }
}

pub(crate) fn corrupt_checksum(buf: &mut [u8]) {
    let len = buf.len();
    let checksum = from_bytes_mut::<ChecksumDisk>(&mut buf[len - size_of::<ChecksumDisk>()..]);
    checksum.set(checksum.get() + 1);
}

pub(crate) fn choose_page_size(file: &File) -> Result<PgIdx> {
    #[cfg(unix)]
    {
        let fd = file.as_fd();
        let fstatvfs = fstatvfs(fd)?;
        let block_size = fstatvfs.f_bsize as u64;
        if MIN_PAGE_SIZE % block_size == 0 || block_size % MIN_PAGE_SIZE == 0 {
            Ok(cmp::max(block_size, MIN_PAGE_SIZE))
        } else {
            // realistically, there should be no linux filesytems that fail this check
            Err(anyhow!("Unsupported filesystem block size: {}", block_size))
        }
    }

    #[cfg(not(unix))]
    {
        // safe universal default
        Ok(MIN_PAGE_SIZE)
    }
}

pub(crate) fn alloc_aligned_buffer(pages: usize, page_size: usize) -> Result<Pin<Box<[u8]>>> {
    let size = pages * page_size;
    let layout = Layout::from_size_align(size, page_size)
        .map_err(|_| anyhow!("Invalid layout for buffer alignment"))?;

    let ptr = unsafe { alloc(layout) };
    if ptr.is_null() {
        return Err(anyhow!("Failed to allocate aligned buffer"));
    }

    unsafe {
        std::ptr::write_bytes(ptr, 0, size);
    }

    Ok(unsafe { Pin::from(Box::from_raw(std::slice::from_raw_parts_mut(ptr, size))) })
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use std::panic::panic_any;

    use function_name::named;
    use tokio::{
        spawn,
        task::JoinHandle,
        time::{error::Elapsed, sleep, timeout},
    };

    use crate::{
        key_path,
        pio::{PageIo, WriteOptions},
        test::TmpDir,
    };

    use super::*;

    #[test]
    fn test_lca() {
        let paths = vec![
            key_path![b"a", b"b", b"c"],
            key_path![b"a", b"b", b"c", b"d"],
            key_path![b"a", b"b"],
        ];
        assert_eq!(key_path![b"a", b"b"], lca(paths).as_ref());

        let paths = vec![key_path![b"a"], key_path![b"b"]];
        assert_eq!(key_path![], lca(paths).as_ref());

        let paths = vec![key_path![b"a"], key_path![b"b"], key_path![b"c"]];
        assert_eq!(key_path![], lca(paths).as_ref());

        let paths = vec![
            key_path![b"a", b"b", b"c", b"d"],
            key_path![b"a", b"b", b"c", b"d"],
            key_path![b"a", b"b", b"c", b"d"],
            key_path![b"a", b"b", b"c", b"d"],
        ];
        assert_eq!(key_path![b"a", b"b", b"c", b"d"], lca(paths).as_ref());

        let paths = vec![
            key_path![b"a", b"b", b"c", b"d"],
            key_path![b"a", b"b", b"c", b"d"],
            key_path![b"a", b"b", b"c", b"d"],
            key_path![b"a"],
        ];
        assert_eq!(key_path![b"a"], lca(paths).as_ref());

        let paths = vec![
            key_path![b"a"],
            key_path![b"a", b"b", b"c", b"d"],
            key_path![b"a", b"b", b"c", b"d"],
            key_path![b"a", b"b", b"c", b"d"],
        ];
        assert_eq!(key_path![b"a"], lca(paths).as_ref());
    }

    #[test]
    fn check_ciel_div() {
        assert_eq!(1, ceil_div(1, 2));
        assert_eq!(2, ceil_div(3, 2));
    }

    #[test]
    fn pick_block_size() {
        let block_size = fs_block_size(Path::new("/")).unwrap();
        println!("Filesystem block size: {}", block_size);
        let page_size = default_page_size(Path::new("/")).unwrap();
        println!("Picked page size: {}", page_size);
    }

    #[test]
    fn checksum() {
        let mut content: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 0, 0, 0, 0, 0];
        assert!(!has_valid_checksum_rapidhash_v3(&content));
        update_checksum_rapidhash_v3(&mut content);
        assert!(has_valid_checksum_rapidhash_v3(&content));
        corrupt_checksum(&mut content);
        assert!(!has_valid_checksum_rapidhash_v3(&content));
        update_checksum_rapidhash_v3(&mut content);
        assert!(has_valid_checksum_rapidhash_v3(&content));
    }

    #[test]
    #[should_panic(expected = "buffer misaligned for type")]
    fn test_from_bytes_misaligned() {
        let buf = [0u8; 16];
        let misaligned = &buf[1..];
        let _: &u64 = from_bytes(misaligned);
    }

    #[test]
    #[should_panic(expected = "buffer misaligned for type")]
    fn test_from_bytes_mut_misaligned() {
        let mut buf = [0u8; 16];
        let misaligned = &mut buf[1..];
        let _: &mut u64 = from_bytes_mut(misaligned);
    }

    #[named]
    #[tokio::test]
    async fn root_retry_no_lock() -> Result<()> {
        let tmp = TmpDir::new(function_name!())?;
        let db = tmp.db().await?;

        let mut buf: PageBuf = db.inner.pio.read(2).await?;
        corrupt_checksum(buf.as_mut());
        db.inner
            .pio
            .write_with_options(
                2,
                buf,
                &WriteOptions::builder().update_checksum(false).build(),
            )
            .await?;
        let mut buf: PageBuf = db.inner.pio.read(3).await?;
        corrupt_checksum(buf.as_mut());
        db.inner
            .pio
            .write_with_options(
                3,
                buf,
                &WriteOptions::builder().update_checksum(false).build(),
            )
            .await?;
        db.inner.pio.sync().await?;

        let db2 = db.clone();
        let task: JoinHandle<Result<()>> = tokio::spawn(async move {
            let (pg1, _, pg2, _) =
                read_root_w_retry(&db2.inner, key_path![], 2, 3, Duration::from_secs(10)).await?;

            assert_eq!(pg1, 3);
            assert_eq!(pg2, 2);

            anyhow::Result::Ok(())
        });

        sleep(Duration::from_millis(500)).await;

        assert!(!task.is_finished());

        let buf: PageBuf = db.inner.pio.read(3).await.unchecked()?;
        db.inner.pio.write(3, buf).await?;

        task.await??;

        Ok(())
    }

    #[named]
    #[tokio::test]
    async fn root_retry_lock() -> Result<()> {
        let tmp = TmpDir::new(function_name!())?;
        let db = tmp.db().await?;

        let mut buf: PageBuf = db.inner.pio.read(2).await?;
        corrupt_checksum(buf.as_mut());
        db.inner
            .pio
            .write_with_options(
                2,
                buf,
                &WriteOptions::builder().update_checksum(false).build(),
            )
            .await?;

        let mut buf: PageBuf = db.inner.pio.read(3).await?;
        corrupt_checksum(buf.as_mut());
        db.inner
            .pio
            .write_with_options(
                3,
                buf,
                &WriteOptions::builder().update_checksum(false).build(),
            )
            .await?;

        db.inner.pio.sync().await?;

        let carc = db.inner.write_locks.get(key_path![].to_owned());
        let gaurd = carc.lock().await;

        let db2 = db.clone();
        let task: JoinHandle<Result<anyhow::Result<()>, Elapsed>> =
            spawn(timeout(Duration::from_secs(5), async move {
                let (pg1, _, pg2, _) =
                    read_root_w_retry(&db2.inner, key_path![], 2, 3, Duration::from_secs(0))
                        .await?;

                assert_eq!(pg1, 2);
                assert_eq!(pg2, 3);

                anyhow::Result::Ok(())
            }));

        sleep(Duration::from_millis(500)).await;

        assert!(!task.is_finished());

        let buf: PageBuf = db.inner.pio.read(2).await.unchecked()?;
        db.inner.pio.write(2, buf).await?;
        db.inner.pio.sync().await?;

        drop(gaurd);

        task.await???;

        Ok(())
    }

    #[test]
    fn check_unwind_anyhow() {
        let result = catch_unwind_anyhow(|| Ok::<_, anyhow::Error>(1));
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 1);

        let err_msg = "inner error";
        let result = catch_unwind_anyhow(|| Err::<(), _>(anyhow!(err_msg)));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert_eq!(err.to_string(), err_msg);

        let result = catch_unwind_anyhow(|| -> Result<(), anyhow::Error> {
            panic!("static panic");
        });
        assert!(result.is_err());
        let err = result.unwrap_err();
        let msg = err.downcast_ref::<String>().unwrap();
        assert_eq!(msg, "thread panicked: static panic");

        let result = catch_unwind_anyhow(|| -> Result<(), anyhow::Error> {
            panic!("{}", "formatted panic");
        });
        assert!(result.is_err());
        let err = result.unwrap_err();
        let msg = err.downcast_ref::<String>().unwrap();
        assert_eq!(msg, "thread panicked: formatted panic");

        let result = catch_unwind_anyhow(|| -> Result<(), anyhow::Error> {
            panic_any(1);
        });
        assert!(result.is_err());
        let err = result.unwrap_err();
        let msg = err.downcast_ref::<String>().unwrap();
        assert_eq!(msg, "thread panicked: unknown panic");
    }

    #[named]
    #[tokio::test]
    async fn check_header_version_getter() -> Result<()> {
        let tmp = TmpDir::new(function_name!())?;
        let (fio, _meta) = tmp.pio_and_meta_at("db")?;
        let mut pg = fio.buf();
        {
            let meta = from_bytes_mut::<BNodeRootHeader>(pg.as_mut());
            meta.init();
            meta.version.set(0x1122334455);
        }
        assert_eq!(0x1122334455, btree_header_version(&pg));
        Ok(())
    }

    #[test]
    fn test_choose_page_size() -> Result<()> {
        let page_size = choose_page_size(&File::open(Path::new("/"))?)?;
        println!("Auto picked size: {}", page_size);
        Ok(())
    }
}
