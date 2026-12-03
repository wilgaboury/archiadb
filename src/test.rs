use std::{
    collections::HashSet,
    fs::{File, OpenOptions},
    panic,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use rand::{Rng, RngCore};

use crate::{
    bio::{BlockIo, BlockIoDefault, BlockIoRapidHash},
    bnode::BNodeRootHeader,
    db::{BRootInfo, Db},
    defer::{Defer, DeferGuard},
    file::DbFile,
    flux::Flux,
    galloc::Galloc,
    lalloc::{Arena, LallocCtx, write_fl_and_reset},
    meta::{Meta, MetaHandler},
    trie::KeyTrieNode,
    uint::PgIdx,
    uring::BlockIoUring,
    util::{
        ChecksumDisk, FrontBack, from_bytes, from_bytes_mut, meta_header_version, order_front_back,
    },
    visit::{PageVisitData, visit_pages_btree_root},
};

pub(crate) const DEFAULT_FILE_PATH: &str = "test.db";

pub(crate) fn corrupt_checksum(buf: &mut [u8]) {
    let len = buf.len();
    let checksum = from_bytes_mut::<ChecksumDisk>(&mut buf[len - size_of::<ChecksumDisk>()..]);
    checksum.set(checksum.get() + 1);
}

pub(crate) async fn retry_until_success_tokio<F, R>(
    f: F,
    retry_delay: Duration,
    timeout: Duration,
) -> R
where
    F: Fn() -> R + panic::UnwindSafe,
{
    let start = Instant::now();

    loop {
        if start.elapsed() > timeout {
            panic!("Retry timed out after {:?}", timeout);
        }

        match panic::catch_unwind(panic::AssertUnwindSafe(&f)) {
            Ok(result) => return result,
            Err(_) => {
                tokio::time::sleep(retry_delay).await;
            }
        }
    }
}

pub(crate) struct TmpDir {
    path: PathBuf,
}

impl TmpDir {
    pub fn new(suffix: &str) -> Result<Self> {
        let path = std::env::current_dir()?.join(format!(
            "tdat/{}_{}_{}",
            suffix,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    pub fn root(&self) -> &Path {
        &self.path
    }

    pub fn path<P: AsRef<Path>>(&self, path: P) -> PathBuf {
        self.path.join(path)
    }

    pub async fn db(&self) -> Result<Db<BlockIoDefault>> {
        self.db_at(DEFAULT_FILE_PATH).await
    }

    pub async fn db_at<P: AsRef<Path>>(&self, path: P) -> Result<Db<BlockIoDefault>> {
        Db::builder()
            .path(self.path(path))
            .sq(2)
            .cq(4)
            .page_buf_pool(2)
            .build()
            .await
    }

    pub fn file(&self) -> Result<DbFile> {
        self.file_at(DEFAULT_FILE_PATH)
    }

    pub fn file_at<P: AsRef<Path>>(&self, path: P) -> Result<DbFile> {
        DbFile::open(self.path.join(path.as_ref()))
    }

    pub fn file_raw(&self) -> Result<File> {
        self.file_raw_at(DEFAULT_FILE_PATH)
    }

    pub fn file_raw_at<P: AsRef<Path>>(&self, path: P) -> Result<File> {
        Ok(OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(self.path.join(path.as_ref()))?)
    }

    pub fn meta(&self) -> Result<MetaHandler> {
        self.meta_at(DEFAULT_FILE_PATH)
    }

    pub fn meta_at<P: AsRef<Path>>(&self, path: P) -> Result<MetaHandler> {
        let file = self.file_raw_at(path)?;
        MetaHandler::from_file(&file)
    }

    pub fn fio(&self) -> Result<BlockIoDefault> {
        self.fio_at(DEFAULT_FILE_PATH)
    }

    pub fn fio_at<P: AsRef<Path>>(&self, path: P) -> Result<BlockIoDefault> {
        let file = self.file_at(path)?;
        let meta = MetaHandler::from_file(file.file())?;
        Ok(BlockIoRapidHash::new(
            BlockIoUring::builder()
                .file(Arc::new(file))
                .page_size(meta.page_size())
                .sq(2)
                .cq(4)
                .page_buf_pool(2)
                .build()?,
        ))
    }

    pub fn fio_and_meta(&self) -> Result<(BlockIoDefault, MetaHandler)> {
        self.bio_and_meta_at(DEFAULT_FILE_PATH)
    }

    pub fn bio_and_meta_at<P: AsRef<Path>>(
        &self,
        path: P,
    ) -> Result<(BlockIoDefault, MetaHandler)> {
        let file = self.file_at(path)?;
        let meta = MetaHandler::from_file(file.file())?;
        Ok((
            BlockIoRapidHash::new(
                BlockIoUring::builder()
                    .file(Arc::new(file))
                    .page_size(meta.page_size())
                    .sq(2)
                    .cq(4)
                    .page_buf_pool(2)
                    .build()?,
            ),
            meta,
        ))
    }
}

impl Drop for TmpDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

pub(crate) struct TestLallocCtx<'d, B: BlockIo> {
    pub(crate) galloc: Galloc,
    pub(crate) meta: MetaHandler,
    pub(crate) bio: B,
    pub(crate) defer_guard: DeferGuard<'d>,
    pub(crate) roots: KeyTrieNode<BRootInfo>,
}

impl<'d, B: BlockIo> TestLallocCtx<'d, B> {
    pub(crate) fn ctx(&mut self) -> LallocCtx<'_, 'd, B> {
        LallocCtx {
            galloc: &mut self.galloc,
            meta: &self.meta,
            bio: &self.bio,
            defer_guard: &mut self.defer_guard,
            roots: &mut self.roots,
        }
    }
}

pub(crate) async fn init_basic_mem_db<'a, B: BlockIo>(
    bio: &B,
    len: PgIdx,
    defer: &'a Defer,
) -> Result<TestLallocCtx<'a, B>> {
    bio.alloc(4 + len).await?;
    let arena = if len > 0 {
        Arena::new(4, len)
    } else {
        Arena::new(0, 0)
    };

    {
        let mut buf1 = bio.buf();
        let meta1 = from_bytes_mut::<Meta>(buf1.as_mut());
        meta1.init(bio.page_size());
        meta1.len.set(4 + len);
        bio.write(0, buf1).await?;

        let mut buf2 = bio.buf();
        let meta2 = from_bytes_mut::<Meta>(buf2.as_mut());
        meta2.init(bio.page_size());
        meta2.len.set(4 + len);
        bio.write(1, buf2).await?;
    }

    {
        let mut buf1 = bio.buf();
        let header1 = from_bytes_mut::<BNodeRootHeader>(buf1.as_mut());
        header1.init();
        header1.arena.from(&arena);
        bio.write(2, buf1).await?;

        let mut buf2 = bio.buf();
        let header2 = from_bytes_mut::<BNodeRootHeader>(buf2.as_mut());
        header2.init();
        header2.arena.from(&arena);
        bio.write(3, buf2).await?;
    }

    let root_buf = bio.read(2).await?;

    Ok(TestLallocCtx {
        galloc: Galloc::new(),
        meta: MetaHandler::from_bio(bio).await?,
        bio: bio.clone(),
        defer_guard: defer.begin(),
        roots: KeyTrieNode::new(BRootInfo::new(FrontBack::new(2, 3), root_buf.as_ref())),
    })
}

pub(crate) async fn validate_reachability_db<B: BlockIo>(bio: &B) -> Result<()> {
    let reach = analyze_page_reachability(bio).await?;

    let reachable = reach
        .used
        .union(&reach.free)
        .map(|v| *v)
        .collect::<HashSet<PgIdx>>();
    let all = (0..reach.len).collect::<HashSet<PgIdx>>();
    let mut should_be_reachable = all.difference(&reachable).map(|v| *v).collect::<Vec<_>>();
    should_be_reachable.sort();

    assert!(
        should_be_reachable.is_empty(),
        "should be reachable: {:?}",
        should_be_reachable
    );

    let used_and_free = reach
        .used
        .intersection(&reach.free)
        .map(|v| *v)
        .collect::<Vec<PgIdx>>();
    assert!(
        used_and_free.is_empty(),
        "in both used and free: {:?}",
        used_and_free
    );

    Ok(())
}

pub(crate) struct PageReachability {
    pub(crate) len: PgIdx,
    pub(crate) used: HashSet<PgIdx>,
    pub(crate) free: HashSet<PgIdx>,
}

impl PageReachability {
    pub(crate) fn new() -> Self {
        Self {
            len: 0,
            used: HashSet::new(),
            free: HashSet::new(),
        }
    }
}

pub(crate) async fn analyze_page_reachability<B: BlockIo>(bio: &B) -> Result<PageReachability> {
    let mut reach = PageReachability::new();

    let m1 = bio.read(0).await?;
    let m2 = bio.read(1).await?;
    let (_, meta_buf, _, _) = order_front_back((), m1, (), m2, meta_header_version)?;

    reach.used.insert(0);
    reach.used.insert(1);

    let meta = from_bytes::<Meta>(meta_buf.as_ref());
    reach.len = meta.len.get();

    analyze_reachability_btree_root(bio, 2, 3, &mut reach).await?;

    Ok(reach)
}

pub(crate) async fn analyze_reachability_btree_root<B: BlockIo>(
    bio: &B,
    root_idx_1: PgIdx,
    root_idx_2: PgIdx,
    reach: &mut PageReachability,
) -> Result<()> {
    visit_pages_btree_root(
        root_idx_1,
        root_idx_2,
        &mut |idx| bio.read(idx),
        &mut |data| match data {
            PageVisitData::Full { idx, .. } => {
                reach.used.insert(idx);
            }
            PageVisitData::Free(idx) => {
                reach.free.insert(idx);
            }
        },
    )
    .await
}

pub(crate) fn shuffle<T, R: RngCore>(vec: &mut [T], rng: &mut R) {
    if vec.is_empty() {
        return;
    }

    for i in 0..(vec.len() - 1) {
        let j = rng.gen_range(i..vec.len());
        vec.swap(i, j);
    }
}

// flushing operations are not safely ordered, for testing only
pub(crate) async fn commit_btree_root<'a, 'd, B: BlockIo>(
    ctx: &mut LallocCtx<'a, 'd, B>,
    flux: &mut Flux<B>,
) -> Result<()> {
    write_fl_and_reset(ctx, flux).await?;

    let version = from_bytes::<BNodeRootHeader>(ctx.roots.value.buf_cur.as_ref())
        .version
        .get()
        + 1;
    from_bytes_mut::<BNodeRootHeader>(ctx.roots.value.buf_next.as_mut())
        .version
        .set(version);

    let mut buf = flux.bio.buf();
    buf.as_mut()
        .copy_from_slice(ctx.roots.value.buf_next.as_ref());
    flux.write_at(ctx.roots.value.fb.back(), buf);
    flux.flush().await?;
    flux.bio.sync().await?;
    ctx.roots.value.fb.flip();
    flux.clear();
    ctx.roots
        .value
        .buf_cur
        .copy_from_slice(ctx.roots.value.buf_next.as_ref());

    Ok(())
}
