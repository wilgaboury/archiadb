use std::{cmp, collections::HashMap};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::{
    bnode::{BNodeRootHeader, in_pg_size_of},
    db::TxnMutRootLalloc,
    defer::DeferGuard,
    flux::Flux,
    galloc::{Galloc, GallocCtx, galloc},
    key::KeyPathBuf,
    meta::MetaHandler,
    page::PageKind,
    pio::{PageIo, PageReadResultExt, WriteOptions},
    uint::{InPgIdx, PgIdx, PgIdxDisk},
    util::{ChecksumDisk, from_bytes, from_bytes_mut},
};

const INIT_ARENA_SIZE: PgIdx = 8;
const MAX_ARENA_EXP: u64 = 18;

// Page format for free list node
// header, idxs, 0, checksum
// null terminated, or terminated by max idxs in page
// this keeps iteration simple and is space efficent

#[repr(C, packed)]
pub(crate) struct FreeListHeader {
    pub(crate) kind: PageKind,
    pub(crate) next: PgIdxDisk,
}

impl FreeListHeader {
    pub(crate) fn init(&mut self, next: PgIdx) {
        self.kind = PageKind::FreeList;
        self.next.set(next);
    }
}

pub(crate) fn read_fl_idx(buf: &[u8], idx: InPgIdx) -> PgIdx {
    from_bytes::<PgIdxDisk>(
        &buf[(in_pg_size_of::<FreeListHeader>() + (idx * in_pg_size_of::<PgIdxDisk>())) as usize..],
    )
    .get()
}

pub(crate) fn write_fl_idx(buf: &mut [u8], idx: InPgIdx, pg_idx: PgIdx) {
    from_bytes_mut::<PgIdxDisk>(
        &mut buf
            [(in_pg_size_of::<FreeListHeader>() + (idx * in_pg_size_of::<PgIdxDisk>())) as usize..],
    )
    .set(pg_idx)
}

pub(crate) fn term_fl(buf: &mut [u8], idx: InPgIdx) {
    let idxs_per = idxs_per_fl_page(buf.len() as u64);
    if idx < idxs_per {
        from_bytes_mut::<PgIdxDisk>(
            &mut buf[(in_pg_size_of::<FreeListHeader>() + (idx * in_pg_size_of::<PgIdxDisk>()))
                as usize..],
        )
        .set(0)
    }
}

pub(crate) fn idxs_per_fl_page(pg_sz: InPgIdx) -> InPgIdx {
    (pg_sz - in_pg_size_of::<FreeListHeader>() as InPgIdx - in_pg_size_of::<ChecksumDisk>())
        / in_pg_size_of::<PgIdxDisk>()
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct Arena {
    pub(crate) start: PgIdx,
    pub(crate) len: PgIdx,
    pub(crate) next: PgIdx,
}

impl Arena {
    pub(crate) fn new(start: PgIdx, len: PgIdx) -> Self {
        Self {
            start,
            len,
            next: 0,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.next >= self.len
    }

    pub(crate) fn pop(&mut self) -> Option<PgIdx> {
        if self.len - self.next > 0 {
            let ret = self.start + self.next;
            self.next += 1;
            Some(ret)
        } else {
            None
        }
    }

    pub(crate) fn pop_w_reserve(&mut self, reserve: PgIdx) -> Option<PgIdx> {
        if self.len - self.next > reserve {
            let ret = self.start + self.next;
            self.next += 1;
            Some(ret)
        } else {
            None
        }
    }
}

pub(crate) struct LallocMap {
    map: HashMap<KeyPathBuf, Lalloc>,
}

pub(crate) struct Lalloc {
    arena: Arena,
    orig_next: PgIdx,

    clean: Option<PgIdx>,            // pointer to unmodified tail of free list
    pub(crate) free: Vec<PgIdx>,     // usable pointers
    pub(crate) deferred: Vec<PgIdx>, // freed pgs and ones that fail the deffered set check
}

impl Lalloc {
    pub(crate) fn new(arena: Arena) -> Self {
        let orig_next = arena.next;
        Self {
            arena,
            orig_next,

            clean: None,
            free: Vec::new(),
            deferred: Vec::new(),
        }
    }

    pub(crate) fn from(root: &[u8]) -> Self {
        let header = from_bytes::<BNodeRootHeader>(root);
        Self {
            arena: header.arena.to_mem(),
            orig_next: header.arena.next.get(),

            clean: if header.free.get() != 0 {
                Some(header.free.get())
            } else {
                None
            },
            free: Vec::new(),
            deferred: Vec::new(),
        }
    }

    pub(crate) fn free_in_mem_page(&mut self, pg_idx: PgIdx) {
        self.free.push(pg_idx);
    }

    pub(crate) fn free_on_disk_pg(&mut self, defer_guard: &mut DeferGuard, pg_idx: PgIdx) {
        self.deferred.push(pg_idx);
        defer_guard.free(pg_idx);
    }

    pub(crate) fn pages_to_fl_encode_arena(&self, pg_size: PgIdx) -> PgIdx {
        let idxs_per = idxs_per_fl_page(pg_size);
        let idxs = self.arena.len - self.orig_next;
        // +1 is accounting for page needed to store free list node
        let div = idxs / (idxs_per + 1);
        let rem = idxs % (idxs_per + 1);
        div + (if rem > 0 { 1 } else { 0 })
    }

    pub(crate) fn pop_arena_with_encode_reserve(&mut self, pg_sz: PgIdx) -> Option<PgIdx> {
        let reserve = self.pages_to_fl_encode_arena(pg_sz);
        self.arena.pop_w_reserve(reserve)
    }

    pub(crate) fn clean_or(&self, root: &BNodeRootHeader) -> PgIdx {
        if let Some(clean) = self.clean.as_ref() {
            *clean
        } else {
            root.free.get()
        }
    }

    pub(crate) fn pop_deferred_then_free(&mut self) -> Option<PgIdx> {
        self.deferred.pop().or_else(|| self.free.pop())
    }
}

pub(crate) async fn write_fl<'a, 'd, B: PageIo>(
    ctx: &mut LallocCtx<'a, 'd, B>,
    flux: &mut Flux<B>,
) -> Result<Option<PgIdx>> {
    // NOTE: this function could be more complicated and do proper ordering of deferred/free pg idxs for better effiecency

    let mut next = ctx.root.lalloc.clean.unwrap_or(0);
    while !ctx.root.lalloc.deferred.is_empty() || !ctx.root.lalloc.free.is_empty() {
        let n_pg_idx = lalloc_from_dirty_or_arena(ctx).await?;
        let mut buf = flux.buf_mut(n_pg_idx);
        from_bytes_mut::<FreeListHeader>(buf.as_mut()).init(next);

        let mut i = 0;
        let idxs_per = idxs_per_fl_page(ctx.pio.page_size());
        while i < idxs_per
            && (!ctx.root.lalloc.deferred.is_empty() || !ctx.root.lalloc.free.is_empty())
        {
            let free_idx = ctx.root.lalloc.pop_deferred_then_free().unwrap();
            write_fl_idx(buf.as_mut(), i, free_idx);
            i += 1;
        }
        if i < idxs_per {
            term_fl(buf.as_mut(), i);
        }
        next = n_pg_idx;
    }

    Ok(if next != 0 { Some(next) } else { None })
}

pub(crate) async fn write_fl_and_reset<'a, 'd, B: PageIo>(
    root: &mut [u8],
    ctx: &mut LallocCtx<'a, 'd, B>,
    flux: &mut Flux<B>,
) -> Result<()> {
    let free = write_fl(ctx, flux).await?;
    let header = from_bytes_mut::<BNodeRootHeader>(root);
    let lalloc = &mut ctx.root.lalloc;
    header.arena.from(&lalloc.arena);
    header.free.set(free.unwrap_or(0));

    lalloc.clean = free;
    lalloc.orig_next = lalloc.arena.next;

    Ok(())
}

pub(crate) fn free_on_disk_pg(lalloc: &mut Lalloc, defer_guard: &mut DeferGuard, pg_idx: PgIdx) {
    lalloc.deferred.push(pg_idx);
    defer_guard.free(pg_idx);
}

pub(crate) struct LallocCtx<'a, 'd, B: PageIo> {
    pub(crate) galloc: &'a Galloc,
    pub(crate) meta: &'a MetaHandler,
    pub(crate) pio: &'a B,
    pub(crate) defer_guard: &'a mut DeferGuard<'d>,
    pub(crate) root: &'a mut TxnMutRootLalloc,
}

impl<'a, 'd, B: PageIo> LallocCtx<'a, 'd, B> {
    pub(crate) fn to_galloc_ctx(&mut self) -> GallocCtx<'_, B> {
        GallocCtx {
            galloc: self.galloc,
            meta: self.meta,
            pio: self.pio,
            fb: &mut self.root.fb,
            root_buf: &mut self.root.buf,
        }
    }
}

pub(crate) async fn lalloc<'a, 'd, B: PageIo>(ctx: &mut LallocCtx<'a, 'd, B>) -> Result<PgIdx> {
    let header: &mut BNodeRootHeader = from_bytes_mut::<BNodeRootHeader>(ctx.root.buf.as_mut());
    if !header.arena.is_valid() && header.free.get() == 0 {
        // post arena encode crash + fl depletion could leave inlavid arena with large len. this code makes sure to use that len for galloc not init.
        let len = next_arena_len(header.arena.len.get());
        let arena = galloc(ctx.to_galloc_ctx(), len).await?;
        let lalloc = &mut ctx.root.lalloc;
        lalloc.arena = arena;
        lalloc.orig_next = lalloc.arena.next;
        let free = lalloc.arena.pop().unwrap();
        return Ok(free);
    }

    if let Some(free) =
        find_free_idx_and_consume_fl(ctx.defer_guard, ctx.pio, &mut ctx.root.lalloc).await?
    {
        return Ok(free);
    }

    {
        let free = lalloc_from_arena_or_galloc(ctx).await?;
        Ok(free)
    }
}

pub(crate) async fn find_free_idx_and_consume_fl<B: PageIo>(
    defer_guard: &mut DeferGuard<'_>,
    fio: &B,
    lalloc: &mut Lalloc,
) -> Result<Option<PgIdx>> {
    let mut clean = lalloc.clean.unwrap_or(0);
    loop {
        if let Some(free) = lalloc.free.pop() {
            return Ok(Some(free));
        }

        if clean == 0 {
            break;
        }

        clean = load_fl_node(defer_guard, fio, lalloc, clean).await?;
        lalloc.clean = Some(clean);
    }

    Ok(None)
}

// TODO: need test with long fl to test this
pub(crate) async fn load_fl_node<B: PageIo>(
    defer_guard: &mut DeferGuard<'_>,
    pio: &B,
    lalloc: &mut Lalloc,
    fl_n_idx: PgIdx,
) -> Result<PgIdx> {
    let buf = pio.read(fl_n_idx).await.checked()?;
    free_on_disk_pg(lalloc, defer_guard, fl_n_idx);

    let header = from_bytes::<FreeListHeader>(buf.as_ref());
    let idxs_per = idxs_per_fl_page(pio.page_size());
    for i in 0..idxs_per {
        let free_pg_idx = read_fl_idx(buf.as_ref(), i);
        if free_pg_idx == 0 {
            break;
        }

        if defer_guard.defer.contains(free_pg_idx) {
            lalloc.deferred.push(free_pg_idx);
        } else {
            lalloc.free.push(free_pg_idx);
        }
    }
    Ok(header.next.get())
}

pub(crate) async fn lalloc_from_dirty_or_arena<'a, 'd, B: PageIo>(
    ctx: &mut LallocCtx<'a, 'd, B>,
) -> Result<PgIdx> {
    if let Some(free) = ctx.root.lalloc.free.pop() {
        Ok(free)
    } else {
        lalloc_from_arena_or_galloc(ctx).await
    }
}

pub(crate) async fn lalloc_from_arena_or_galloc<'a, 'd, B: PageIo>(
    ctx: &mut LallocCtx<'a, 'd, B>,
) -> Result<PgIdx> {
    if let Some(free) = ctx
        .root
        .lalloc
        .pop_arena_with_encode_reserve(ctx.pio.page_size())
    {
        Ok(free)
    } else {
        encode_arena_and_sync(ctx.pio, ctx.root).await?;

        let next_len = {
            let header = from_bytes_mut::<BNodeRootHeader>(ctx.root.buf.as_mut());
            next_arena_len(header.arena.len.get())
        };
        let arena = galloc(ctx.to_galloc_ctx(), next_len).await?;
        let lalloc = &mut ctx.root.lalloc;
        lalloc.arena = arena;
        lalloc.orig_next = lalloc.arena.next;
        Ok(lalloc.arena.pop().unwrap())
    }
}

pub(crate) fn next_arena_len(prev: PgIdx) -> PgIdx {
    if prev < INIT_ARENA_SIZE {
        INIT_ARENA_SIZE
    } else {
        1 << cmp::min(MAX_ARENA_EXP, prev.ilog2() as u64 + 1)
    }
}

// for simplicity this makes no attempt to compact the previous head node
pub(crate) async fn encode_arena_and_sync<B: PageIo>(
    pio: &B,
    root: &mut TxnMutRootLalloc,
) -> Result<()> {
    let header = from_bytes_mut::<BNodeRootHeader>(root.buf.as_mut());
    assert_eq!(header.arena.next.get(), root.lalloc.orig_next);

    {
        let to_encode = root.lalloc.pages_to_fl_encode_arena(pio.page_size());
        let left = root.lalloc.arena.len - root.lalloc.arena.next;
        assert_eq!(left, to_encode);
    }

    let idxs_per = idxs_per_fl_page(pio.page_size());
    let arena = &root.lalloc.arena;
    let mut encode_idx = root.lalloc.orig_next;
    let mut alloc_idx = arena.next;

    let mut next = header.free.get();
    while encode_idx < arena.next {
        let mut fl_buf = pio.buf();
        from_bytes_mut::<FreeListHeader>(fl_buf.as_mut()).init(next);

        let mut i = 0;
        while i < idxs_per && encode_idx < arena.next {
            write_fl_idx(fl_buf.as_mut(), i, arena.start + encode_idx);

            i += 1;
            encode_idx += 1;
        }
        if i < idxs_per {
            term_fl(fl_buf.as_mut(), i);
        }

        next = arena.start + alloc_idx;
        alloc_idx += 1;
        pio.write(next, fl_buf).await?;
        root.lalloc.deferred.push(next);
    }

    if next == header.free.get() {
        return Ok(());
    }

    header.free.set(next);
    header.version.set(header.version.get() + 1);
    let mut rbuf = pio.buf();
    rbuf.as_mut().copy_from_slice(&root.buf);
    pio.write_with_options(root.fb.back(), rbuf, &WriteOptions::overwrite())
        .await?;
    pio.sync().await?;
    root.fb.flip();

    Ok(())
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use anyhow::Result;
    use function_name::named;
    use rand::{Rng, SeedableRng, rngs::StdRng};

    use crate::{
        bnode::BNodeRootHeader,
        defer::Defer,
        flux::Flux,
        key_path,
        lalloc::{
            FreeListHeader, INIT_ARENA_SIZE, free_on_disk_pg, idxs_per_fl_page, lalloc,
            read_fl_idx, write_fl,
        },
        pio::{PageIo, PageIoMemory, PageIoRapidHashV3},
        test::{TmpDir, commit_btree_root_w_lalloc, init_basic_mem_db, shuffle},
        uint::PgIdx,
        uring::MIN_PAGE_SIZE,
        util::from_bytes,
    };

    #[named]
    #[tokio::test]
    async fn test_single_encode_arena() -> Result<()> {
        let tmp = TmpDir::new(function_name!())?;
        let db = tmp.db().await?;
        let pio = &db.inner.pio;
        let mut txn = db.txn().write(key_path![])?.begin().await;
        let mut txn_root_lalloc = txn.create_root_root_info().await?;
        let mut ctx = txn.to_lalloc_ctx(&mut txn_root_lalloc);

        assert_eq!(4, lalloc(&mut ctx).await?);

        {
            assert_eq!(3, ctx.root.fb.front());
            assert_eq!(2, ctx.root.fb.back());
        }

        assert_eq!(5, lalloc(&mut ctx).await?);
        assert_eq!(6, lalloc(&mut ctx).await?);
        assert_eq!(7, lalloc(&mut ctx).await?);
        assert_eq!(8, lalloc(&mut ctx).await?);
        assert_eq!(9, lalloc(&mut ctx).await?);
        assert_eq!(10, lalloc(&mut ctx).await?);

        let root_buf = pio.read(ctx.root.fb.front()).await?;
        let header = from_bytes::<BNodeRootHeader>(root_buf.as_ref());
        let start_version = header.version.get();
        assert_eq!(12, lalloc(&mut ctx).await?);

        assert_eq!(3, ctx.root.fb.front());
        assert_eq!(2, ctx.root.fb.back());
        let root_buf = pio.read(ctx.root.fb.front()).await?;
        let root = from_bytes::<BNodeRootHeader>(root_buf.as_ref());
        assert_eq!(11, root.free.get());
        assert_eq!(start_version + 2, root.version.get());

        let fl_buf = pio.read(root.free.get()).await?;
        assert_eq!(0, from_bytes::<FreeListHeader>(fl_buf.as_ref()).next.get());
        assert_eq!(4, read_fl_idx(fl_buf.as_ref(), 0));
        assert_eq!(5, read_fl_idx(fl_buf.as_ref(), 1));
        assert_eq!(6, read_fl_idx(fl_buf.as_ref(), 2));
        assert_eq!(7, read_fl_idx(fl_buf.as_ref(), 3));
        assert_eq!(8, read_fl_idx(fl_buf.as_ref(), 4));
        assert_eq!(9, read_fl_idx(fl_buf.as_ref(), 5));
        assert_eq!(10, read_fl_idx(fl_buf.as_ref(), 6));
        assert_eq!(0, read_fl_idx(fl_buf.as_ref(), 7)); // relies on fio get_buf test version to actually be useful

        assert_eq!(12, root.arena.start.get());
        assert_eq!(INIT_ARENA_SIZE * 2, root.arena.len.get());
        assert_eq!(0, root.arena.next.get());

        Ok(())
    }

    #[named]
    #[tokio::test]
    async fn test_single_node_write_fl() -> Result<()> {
        let tmp = TmpDir::new(function_name!())?;
        let db = tmp.db().await?;
        let pio = &db.inner.pio;
        let mut txn = db.txn().write(key_path![])?.begin().await;
        let mut txn_root = txn.create_root_root_info().await?;
        let (mut ctx, flux) = txn.to_lalloc_ctx_and_flux(&mut txn_root);

        let free = write_fl(&mut ctx, flux).await?;
        assert_eq!(None, free);

        assert_eq!(4, lalloc(&mut ctx).await?);
        assert_eq!(5, lalloc(&mut ctx).await?);

        free_on_disk_pg(&mut ctx.root.lalloc, &mut ctx.defer_guard, 4);
        free_on_disk_pg(&mut ctx.root.lalloc, &mut ctx.defer_guard, 5);

        let free = write_fl(&mut ctx, flux).await?;
        assert_eq!(Some(6), free);
        flux.flush_and_clear().await?;
        pio.sync().await?;

        let fl_buf = pio.read(free.unwrap()).await?;
        assert_eq!(0, from_bytes::<FreeListHeader>(fl_buf.as_ref()).next.get());
        assert_eq!(5, read_fl_idx(fl_buf.as_ref(), 0));
        assert_eq!(4, read_fl_idx(fl_buf.as_ref(), 1));
        assert_eq!(0, read_fl_idx(fl_buf.as_ref(), 2));

        Ok(())
    }

    #[named]
    #[tokio::test]
    async fn test_long_fl() -> Result<()> {
        Ok(())
    }

    #[tokio::test]
    async fn fuzz_lalloc() -> Result<()> {
        const OPS: usize = 20;
        const ITER: usize = 5;
        let mut rng = StdRng::seed_from_u64(73734852);

        for iter in 0..ITER {
            println!("iter: {}", iter);

            let mut alloc_before_sync = HashSet::<PgIdx>::new();
            let mut alloc_after_sync = HashSet::<PgIdx>::new();
            let mut free_before_sync = HashSet::<PgIdx>::new();
            let mut free_after_sync = HashSet::<PgIdx>::new();

            let pio = PageIoRapidHashV3::new(PageIoMemory::new(MIN_PAGE_SIZE));
            let defer = Defer::new();
            let mut flux = Flux::new(pio.clone());
            let mut test_ctx = init_basic_mem_db(&pio, 0, &defer).await?;
            let mut root = test_ctx.root.buf.clone();

            for _op_iter in 0..OPS {
                let op = rng.gen_range(0..3);
                match op {
                    // allocate
                    0 => {
                        // println!("operation {}: alloc", op_iter);

                        let chunks = rng.gen_range(0..(MIN_PAGE_SIZE * 3));
                        let mut ctx = test_ctx.ctx();
                        for _ in 0..chunks {
                            let v = lalloc(&mut ctx).await?;
                            alloc_after_sync.insert(v);
                            free_after_sync.remove(&v);
                            free_before_sync.remove(&v);
                        }
                    }
                    // free
                    1 => {
                        // println!("operation {}: free", op_iter);

                        let mut ctx = test_ctx.ctx();

                        if !alloc_before_sync.is_empty() {
                            let mut alloc_before_sync_rand =
                                alloc_before_sync.iter().map(|i| *i).collect::<Vec<_>>();
                            alloc_before_sync_rand.sort();
                            shuffle(&mut alloc_before_sync_rand, &mut rng);
                            let end = rng.gen_range(0..alloc_before_sync_rand.len());
                            for v in alloc_before_sync_rand[0..end].iter() {
                                alloc_before_sync.remove(v);
                                free_after_sync.insert(*v);
                                ctx.root.lalloc.free_on_disk_pg(&mut ctx.defer_guard, *v);
                            }
                        }

                        if !alloc_after_sync.is_empty() {
                            let mut alloc_after_sync_rand =
                                alloc_after_sync.iter().map(|i| *i).collect::<Vec<_>>();
                            alloc_after_sync_rand.sort();
                            shuffle(&mut alloc_after_sync_rand, &mut rng);
                            let end = rng.gen_range(0..alloc_after_sync_rand.len());

                            for v in alloc_after_sync_rand[0..end].iter() {
                                alloc_after_sync.remove(v);
                                free_after_sync.insert(*v);
                                ctx.root.lalloc.free_in_mem_page(*v);
                            }
                        }
                    }
                    // sync
                    2 => {
                        // println!("operation {}: sync", op_iter);

                        {
                            let mut ctx = test_ctx.ctx();
                            commit_btree_root_w_lalloc(&mut root, &mut ctx, &mut flux).await?;

                            assert!(ctx.root.lalloc.deferred.is_empty());
                            assert!(ctx.root.lalloc.free.is_empty());
                        }

                        alloc_after_sync.drain().for_each(|idx| {
                            alloc_before_sync.insert(idx);
                        });

                        free_after_sync.drain().for_each(|idx| {
                            free_before_sync.insert(idx);
                        });

                        drop(std::mem::replace(&mut test_ctx.defer_guard, defer.begin()));
                        assert!(defer.is_empty());
                    }
                    _ => {
                        panic!("invalid operation")
                    }
                }

                // internal consistency checks
                // assert!(alloc_before_sync.intersection(&alloc_after_sync).count() == 0);
                // assert!(alloc_before_sync.intersection(&free_before_sync).count() == 0);
                // assert!(alloc_before_sync.intersection(&free_after_sync).count() == 0);
                // assert!(alloc_after_sync.intersection(&free_before_sync).count() == 0);
                // assert!(alloc_after_sync.intersection(&free_after_sync).count() == 0);
                // assert!(free_before_sync.intersection(&free_after_sync).count() == 0);

                // verify fl
                {
                    let ctx = test_ctx.ctx();
                    let idxs_per = idxs_per_fl_page(MIN_PAGE_SIZE);
                    let buf = pio.read(ctx.root.fb.front()).await?;
                    let header = from_bytes::<BNodeRootHeader>(&buf);
                    let mut cur = header.free.get();

                    let mut should_empty = free_before_sync.clone();
                    while cur != 0 {
                        // println!("verifying fl page: {}", cur);
                        should_empty.remove(&cur);
                        let buf = pio.read(cur).await?;
                        cur = from_bytes::<FreeListHeader>(buf.as_ref()).next.get();

                        for i in 0..idxs_per {
                            let idx = read_fl_idx(&buf, i);

                            if idx == 0 {
                                break;
                            }

                            // after sync, no pages in free list should be considered allocated
                            if op == 2 {
                                assert!(!alloc_before_sync.contains(&idx));
                                assert!(!alloc_after_sync.contains(&idx));
                            }

                            should_empty.remove(&idx);
                        }
                    }
                    let mut should_empty_debug = should_empty.iter().collect::<Vec<_>>();
                    should_empty_debug.sort();
                    assert!(
                        should_empty.is_empty(),
                        "contents: {:?}",
                        should_empty_debug
                    );
                }
            }
        }

        Ok(())
    }
}
