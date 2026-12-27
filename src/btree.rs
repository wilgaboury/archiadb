use anyhow::{Ok, Result, bail};

use crate::{
    bnode::{
        self, BNodeBuf, BNodeHeader, BNodeKind, BNodeRootHeader, LeafValue, LeafValueEncoded,
        LeafValueGetResult, SearchResult, SlotDisk, get_key_inner, get_key_leaf, get_page_ptr,
        get_value_leaf, in_pg_len, in_pg_size_of, insert_at_inner, insert_at_leaf,
        insert_init_at_inner, remaining_bytes, remove_at_inner, remove_at_leaf, root_to_inner,
        search_inner, search_leaf, write_page_ptr,
    },
    btree::{ScanBoundry::Open, ScanState::End},
    db::TxnRoot,
    flux::{Flux, FluxBuf, FluxBufMut},
    key::KeyBuf,
    lalloc::{LallocCtx, lalloc},
    pio::{PageIo, PageReadResultExt},
    trie::KeyTrieNodeChildren,
    uint::{InPgIdx, PgIdx, PgIdxDisk},
    util::{ChecksumDisk, from_bytes, from_bytes_mut},
    visit::{PageVisitData, visit_pages_btree_root},
};

enum PrevUpsertSplitResult {
    Single(PgIdx),
    Split(PgIdx, Box<[u8]>, PgIdx),
}

#[derive(Debug)]
pub(crate) enum BTreeGetResult {
    BTree { pg_idx_1: PgIdx, pg_idx_2: PgIdx },
    ValueEmbedded { value_buf: [u8; 255], len: usize },
    ValueLinkedList { pg_idx: PgIdx, len: PgIdx },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScanDirection {
    Ascending,
    Descending,
}

impl ScanDirection {
    pub(crate) fn step(&self, n: InPgIdx, len: InPgIdx) -> Option<InPgIdx> {
        if len == 0 {
            return None;
        }

        match self {
            ScanDirection::Ascending => {
                if n == len - 1 {
                    None
                } else {
                    Some(n + 1)
                }
            }
            ScanDirection::Descending => {
                if n == 0 {
                    None
                } else {
                    Some(n - 1)
                }
            }
        }
    }

    pub(crate) fn node_idx_start(&self, len: InPgIdx) -> InPgIdx {
        match self {
            ScanDirection::Ascending => 0,
            ScanDirection::Descending => len - 1,
        }
    }

    pub(crate) fn is_before(&self, k1: &[u8], k2: &[u8]) -> bool {
        match self {
            ScanDirection::Ascending => k1 < k2,
            ScanDirection::Descending => k1 > k2,
        }
    }
}

pub(crate) enum ScanBoundry {
    Open,
    Inclusive(KeyBuf),
    Exclusive(KeyBuf),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ScanBoundryKeyKind {
    Inclusive,
    Exclusive,
}

impl ScanBoundry {
    pub(crate) fn key(&self) -> Option<(ScanBoundryKeyKind, &KeyBuf)> {
        match self {
            Open => None,
            ScanBoundry::Inclusive(key_buf) => Some((ScanBoundryKeyKind::Inclusive, key_buf)),
            ScanBoundry::Exclusive(key_buf) => Some((ScanBoundryKeyKind::Exclusive, key_buf)),
        }
    }
}

pub(crate) struct ScanRange {
    start: ScanBoundry,
    end: ScanBoundry,
}

impl ScanRange {
    pub(crate) const ALL: ScanRange = Self {
        start: Open,
        end: Open,
    };

    pub(crate) fn range(start: ScanBoundry, end: ScanBoundry) -> Self {
        Self {
            start: start,
            end: end,
        }
    }

    pub(crate) fn start(&self, direction: ScanDirection) -> &ScanBoundry {
        match direction {
            ScanDirection::Ascending => &self.start,
            ScanDirection::Descending => &self.end,
        }
    }

    pub(crate) fn end(&self, direction: ScanDirection) -> &ScanBoundry {
        match direction {
            ScanDirection::Ascending => &self.end,
            ScanDirection::Descending => &self.start,
        }
    }
}

enum ScanState {
    Start,
    Iter,
    End,
}

pub(crate) struct Scan<'a, 'b, B: PageIo> {
    direction: ScanDirection,
    range: ScanRange,
    root: &'a [u8],
    flux: &'b Flux<B>,
    root_idx: InPgIdx,
    stack: Vec<(InPgIdx, FluxBuf<B>)>,
    state: ScanState,
}

impl<'a, 'b, B: PageIo> Scan<'a, 'b, B> {
    pub(crate) fn new(
        root: &'a [u8],
        range: ScanRange,
        direction: ScanDirection,
        flux: &'b Flux<B>,
    ) -> Self {
        Self {
            direction,
            range,
            root,
            flux,
            root_idx: 0,
            stack: Vec::new(),
            state: ScanState::Start,
        }
    }

    async fn next(&mut self) -> Result<Option<(KeyBuf, BTreeGetResult)>> {
        if let ScanState::End = self.state {
            return Ok(None);
        } else if let ScanState::Start = self.state {
            if let Some((kind, key)) = self.range.start(self.direction.clone()).key() {
                let (root_search, path) = get_path(key.as_ref(), self.root, async |idx| {
                    self.flux.read(idx).await
                })
                .await?;
                self.root_idx = root_search.pg_idx();
                let path_len = path.len();
                self.stack = path
                    .into_iter()
                    .enumerate()
                    .map(|(i, (search, buf))| {
                        if i < path_len - 1 {
                            // inner
                            (search.pg_idx(), buf)
                        } else {
                            // leaf
                            let idx = search.idx();
                            if idx > 0
                                && self.direction == ScanDirection::Descending
                                && matches!(search, SearchResult::Insert(_))
                                || (idx == buf.as_ref().header().len.get()
                                    && matches!(search, SearchResult::Insert(_)))
                            {
                                (idx - 1, buf)
                            } else {
                                (idx, buf)
                            }
                        }
                    })
                    .collect();

                let (leaf_idx, leaf) = self.stack.last().unwrap();
                let cur_key = get_key_leaf(leaf.as_ref(), *leaf_idx);

                if self.direction.is_before(cur_key, key.as_slice()) {
                    self.stack.clear();
                    self.state = End;
                    return Ok(None);
                }

                if let ScanBoundryKeyKind::Exclusive = kind {
                    if !self.direction.is_before(key.as_slice(), cur_key) {
                        self.step().await?;
                    }
                }
            } else {
                let (root_idx, stack) =
                    get_terminal_path(self.direction, self.root, self.flux).await?;

                self.root_idx = root_idx;
                self.stack = stack;
            };

            self.state = ScanState::Iter;
        }

        let maybe_leaf = self.stack.last_mut();
        if maybe_leaf.is_none() {
            self.state = ScanState::End;
            return Ok(None);
        }
        let (leaf_idx, leaf) = maybe_leaf.unwrap();

        let key = KeyBuf::from(get_key_leaf(leaf.as_ref(), *leaf_idx));
        let value = get_value_leaf(leaf.as_ref(), *leaf_idx).with_page(leaf.as_ref());

        if let Some((kind, stop_key)) = self.range.end(self.direction.clone()).key() {
            if self
                .direction
                .is_before(key.as_slice(), stop_key.as_slice())
            {
                self.step().await?;
            } else if key.as_slice() == stop_key.as_slice() {
                match kind {
                    ScanBoundryKeyKind::Inclusive => {
                        self.stack.clear();
                        self.state = ScanState::End;
                    }
                    ScanBoundryKeyKind::Exclusive => {
                        self.stack.clear();
                        self.state = ScanState::End;
                        return Ok(None);
                    }
                }
            } else {
                self.stack.clear();
                self.state = ScanState::End;
                return Ok(None);
            }
        } else {
            self.step().await?;
        }

        Ok(Some((key, value)))
    }

    fn last_kind(&self) -> BNodeKind {
        self.stack
            .last()
            .map(|last| last.1.as_ref().header().kind)
            .unwrap_or(BNodeKind::Root)
    }

    fn next_child(&self) -> InPgIdx {
        self.stack
            .last()
            .map(|last| get_page_ptr(last.1.as_ref(), last.0))
            .unwrap_or_else(|| get_page_ptr(self.root, self.root_idx))
    }

    async fn step(&mut self) -> Result<()> {
        loop {
            let (cur_idx, len) = self
                .stack
                .last_mut()
                .map(|(idx, buf)| (idx, buf.as_ref().header().len.get()))
                .unwrap_or_else(|| (&mut self.root_idx, self.root.header().len.get()));

            if let Some(next_idx) = self.direction.step(*cur_idx, len) {
                *cur_idx = next_idx;
                break;
            }

            if self.stack.pop().is_none() {
                return Ok(());
            }
        }

        while self.last_kind() != BNodeKind::Leaf {
            let next_child = self.next_child();
            let buf = self.flux.read(next_child).await?;
            let in_pg_idx = self
                .direction
                .node_idx_start(buf.as_ref().header().len.get());
            self.stack.push((in_pg_idx, buf));
        }

        Ok(())
    }
}

pub(crate) async fn get<B: PageIo>(
    key: &[u8],
    root: &[u8],
    flux: &Flux<B>,
    ret: &mut Option<BTreeGetResult>,
) -> Result<()> {
    assert!(root.header().kind == BNodeKind::Root);

    let mut cur = {
        let search = search_inner(root, key);
        let child_pg_idx = if root.header().len() > 0 {
            get_page_ptr(root, search.pg_idx())
        } else {
            bail!("empty root node")
        };
        flux.read(child_pg_idx).await?
    };

    loop {
        match cur.as_ref().header().kind {
            BNodeKind::Leaf => {
                let search = search_leaf(cur.as_ref(), key);
                if let SearchResult::Exact(idx) = search {
                    let value = get_value_leaf(cur.as_ref(), idx);
                    *ret = Some(value.with_page(cur.as_ref()));
                    return Ok(());
                } else {
                    *ret = None;
                    return Ok(());
                }
            }
            BNodeKind::Root | BNodeKind::Inner => {
                let search = search_inner(cur.as_ref(), key);
                let child_pg_idx = if cur.as_ref().header().len() > 0 {
                    get_page_ptr(cur.as_ref(), search.pg_idx())
                } else {
                    bail!("empty inner node")
                };
                cur = flux.read(child_pg_idx).await?;
            }
        }
    }
}

async fn get_terminal_path<B: PageIo>(
    dir: ScanDirection,
    root: &[u8],
    flux: &Flux<B>,
) -> Result<(InPgIdx, Vec<(InPgIdx, FluxBuf<B>)>)> {
    let root_idx = dir.node_idx_start(from_bytes::<BNodeHeader>(root).len.get());
    let mut cur = flux.read(get_page_ptr(root, root_idx)).await?;
    let mut ret: Vec<(InPgIdx, FluxBuf<B>)> = Vec::new();

    loop {
        match cur.as_ref().header().kind {
            BNodeKind::Leaf => {
                let cur_idx = dir.node_idx_start(from_bytes::<BNodeHeader>(cur.as_ref()).len.get());
                ret.push((cur_idx, cur));
                return Ok((root_idx, ret));
            }
            BNodeKind::Root | BNodeKind::Inner => {
                let cur_idx = dir.node_idx_start(from_bytes::<BNodeHeader>(cur.as_ref()).len.get());
                let next = flux.read(get_page_ptr(cur.as_ref(), cur_idx)).await?;
                ret.push((cur_idx, std::mem::replace(&mut cur, next)));
            }
        }
    }
}

async fn get_path<R, B>(
    key: &[u8],
    root: &[u8],
    mut read: R,
) -> Result<(SearchResult, Vec<(SearchResult, B)>)>
where
    R: AsyncFnMut(PgIdx) -> Result<B>,
    B: AsRef<[u8]>,
{
    assert!(root.header().kind == BNodeKind::Root);

    let (root_search, mut cur) = {
        let search = search_inner(root, key);
        let child_pg_idx = if root.header().len() > 0 {
            get_page_ptr(root, search.pg_idx())
        } else {
            return Ok((SearchResult::Insert(0), Vec::new()));
        };
        (search, read(child_pg_idx).await?)
    };

    let mut ret: Vec<(SearchResult, B)> = Vec::new();

    loop {
        match cur.as_ref().header().kind {
            BNodeKind::Leaf => {
                let search = search_leaf(cur.as_ref(), key);
                ret.push((search, cur));
                return Ok((root_search, ret));
            }
            BNodeKind::Root | BNodeKind::Inner => {
                let search = search_inner(cur.as_ref(), key);
                let child_pg_idx = if cur.as_ref().header().len() > 0 {
                    get_page_ptr(cur.as_ref(), search.pg_idx())
                } else {
                    bail!("empty inner node")
                };
                let next = read(child_pg_idx).await?;
                ret.push((search, std::mem::replace(&mut cur, next)));
            }
        }
    }
}

pub(crate) enum UpsertValue<'a> {
    BTreeReplace((PgIdx, PgIdx)),
    Value(LeafValue<'a>),
}

impl<'a> UpsertValue<'a> {
    pub(crate) async fn encode<'b, 'c, B: PageIo>(
        self,
        ctx: &mut LallocCtx<'b, 'c, B>,
        flux: &mut Flux<B>,
    ) -> Result<LeafValueEncoded<'a>> {
        match self {
            UpsertValue::BTreeReplace((pg1, pg2)) => Ok(LeafValueEncoded::Btree {
                pg_idx_1: pg1,
                pg_idx_2: pg2,
            }),
            UpsertValue::Value(value) => bnode::encode_value(value, ctx, flux).await,
        }
    }
}

pub(crate) async fn upsert<'a, 'b, B: PageIo>(
    key: &[u8],
    value: UpsertValue<'_>,
    root: &mut [u8],
    txn_roots: &mut KeyTrieNodeChildren<TxnRoot<B>>,
    flux: &mut Flux<B>,
    ctx: &mut LallocCtx<'a, 'b, B>,
) -> Result<()> {
    assert!(root.header().kind == BNodeKind::Root);

    // new btree, empty root node
    {
        let header = from_bytes_mut::<BNodeRootHeader>(root);
        if header.node.len() == 0 {
            let mut buf = flux.buf_mut(lalloc(ctx).await?);
            let header = from_bytes_mut::<BNodeHeader>(buf.as_mut());
            header.init(BNodeKind::Leaf);

            let ret = upsert_leaf(
                SearchResult::Insert(0),
                buf,
                key,
                value,
                txn_roots,
                ctx,
                flux,
            )
            .await?;
            match ret {
                PrevUpsertSplitResult::Single(child) => {
                    insert_init_at_inner(root.as_mut(), child);
                }
                _ => {
                    // no-op - new empty node, should never split
                }
            }

            return Ok(());
        }
    }

    let (root_search, mut path) = get_path(key, root, async |idx| {
        flux.read_mut(idx, async || lalloc(ctx).await).await
    })
    .await?;

    let (leaf_search, leaf_buf) = path.pop().unwrap();

    let mut split = upsert_leaf(leaf_search, leaf_buf, key, value, txn_roots, ctx, flux).await?;

    while !path.is_empty() {
        let (search, mut buf) = path.pop().unwrap();
        split = upsert_inner(split, search, &mut buf, flux, ctx).await?;
    }

    upsert_root(split, root_search, root, flux, ctx).await?;

    Ok(())
}

async fn upsert_leaf<'a, 'b, B: PageIo>(
    search: SearchResult,
    mut fbuf: FluxBufMut<B>,
    key: &[u8],
    value: UpsertValue<'_>,
    txn_roots: &mut KeyTrieNodeChildren<TxnRoot<B>>,
    ctx: &mut LallocCtx<'a, 'b, B>,
    flux: &mut Flux<B>,
) -> Result<PrevUpsertSplitResult> {
    let btree_replace = matches!(value, UpsertValue::BTreeReplace(_));
    let value = value.encode(ctx, flux).await?;

    let can_insert =
        remaining_bytes(fbuf.as_ref()) > in_pg_len(key) + value.len() + in_pg_size_of::<SlotDisk>();
    if can_insert {
        if let SearchResult::Exact(idx) = search
            && fbuf.as_ref().header().len() > 0
        {
            if !btree_replace {
                free_at_leaf(fbuf.as_mut(), idx, txn_roots, flux, ctx).await?;
            }
            remove_at_leaf(fbuf.as_mut(), idx);
        }
        insert_at_leaf(fbuf.as_mut(), search.idx(), key, &value);
        Ok(PrevUpsertSplitResult::Single(fbuf.idx()))
    } else {
        let mut left = fbuf;
        let mut right = flux.buf_mut(lalloc(ctx).await?);

        right.as_mut().header_mut().init(BNodeKind::Leaf);

        let len = left.as_ref().header().len();
        let start = len / 2;
        for idx in start..len {
            let key = get_key_leaf(left.as_ref(), idx);
            let value = get_value_leaf(left.as_ref(), idx).encode(left.as_ref());
            insert_at_leaf(right.as_mut(), idx - start, key, &value);
        }
        left.as_mut().header_mut().set_len(start as u64);

        {
            let tmp_idx = search.idx();
            let (idx, insert) = if tmp_idx < start {
                (tmp_idx, &mut left)
            } else {
                (tmp_idx - start, &mut right)
            };

            if let SearchResult::Exact(_) = search {
                free_at_leaf(insert.as_mut(), idx, txn_roots, flux, ctx).await?;
                remove_at_leaf(insert.as_mut(), idx);
            }

            insert_at_leaf(insert.as_mut(), idx, key, &value);
        }

        let key = get_key_leaf(right.as_ref(), 0).to_vec().into_boxed_slice();

        Ok(PrevUpsertSplitResult::Split(left.idx(), key, right.idx()))
    }
}

async fn upsert_inner<'a, 'b, B: PageIo>(
    split: PrevUpsertSplitResult,
    search: SearchResult,
    buf: &mut FluxBufMut<B>,
    flux: &mut Flux<B>,
    ctx: &mut LallocCtx<'a, 'b, B>,
) -> Result<PrevUpsertSplitResult> {
    let search_idx = search.pg_idx();

    match split {
        PrevUpsertSplitResult::Single(pg_idx) => {
            write_page_ptr(buf.as_mut(), search_idx, pg_idx);
            Ok(PrevUpsertSplitResult::Single(buf.idx()))
        }
        PrevUpsertSplitResult::Split(left, split, right) => {
            let can_insert = remaining_bytes(buf.as_ref())
                > in_pg_size_of::<PgIdxDisk>() + in_pg_len(&split) + in_pg_size_of::<SlotDisk>();
            if can_insert {
                insert_at_inner(buf.as_mut(), search_idx, left, &split, right);
                Ok(PrevUpsertSplitResult::Single(buf.idx()))
            } else {
                upsert_split_inner(buf, search_idx, left, split, right, flux, ctx).await
            }
        }
    }
}

async fn upsert_root<'a, 'b, B: PageIo>(
    split: PrevUpsertSplitResult,
    search: SearchResult,
    root: &mut [u8],
    flux: &mut Flux<B>,
    ctx: &mut LallocCtx<'a, 'b, B>,
) -> Result<()> {
    let search_idx = search.pg_idx();

    match split {
        PrevUpsertSplitResult::Single(pg_idx) => {
            write_page_ptr(root, search_idx, pg_idx);
        }
        PrevUpsertSplitResult::Split(left, split, right) => {
            let can_insert = remaining_bytes(root)
                > in_pg_size_of::<PgIdxDisk>() + in_pg_len(&split) + in_pg_size_of::<SlotDisk>();
            if can_insert {
                insert_at_inner(root, search_idx, left, &split, right);
            } else {
                let mut target = flux.buf_mut(lalloc(ctx).await?);
                target.as_mut().copy_from_slice(root);
                root_to_inner(target.as_mut());

                let ret =
                    upsert_split_inner(&mut target, search_idx, left, split, right, flux, ctx)
                        .await?;

                match ret {
                    PrevUpsertSplitResult::Split(left, split, right) => {
                        let header = from_bytes_mut::<BNodeRootHeader>(root);
                        header.node.len.set(0);
                        insert_at_inner(root, 0, left, &split, right);
                    }
                    _ => {
                        // no-op, should never get here
                    }
                }
            }
        }
    }

    Ok(())
}

async fn upsert_split_inner<'a, 'b, B: PageIo>(
    left: &mut FluxBufMut<B>,
    search_idx: InPgIdx,
    left_idx: u64,
    split: Box<[u8]>,
    right_idx: u64,
    flux: &mut Flux<B>,
    ctx: &mut LallocCtx<'a, 'b, B>,
) -> Result<PrevUpsertSplitResult> {
    let mut right = flux.buf_mut(lalloc(ctx).await?);

    right.as_mut().header_mut().init(BNodeKind::Inner);

    let keys_len = left.as_ref().header().len() - 1; // children
    let mid_key_idx = keys_len / 2;
    for idx in (mid_key_idx + 1)..keys_len {
        let key = get_key_inner(left.as_ref(), idx);
        let left_ptr = get_page_ptr(left.as_ref(), idx);
        let right_ptr = get_page_ptr(left.as_ref(), idx + 1);
        insert_at_inner(
            right.as_mut(),
            idx - (mid_key_idx + 1),
            left_ptr,
            key,
            right_ptr,
        );
    }
    let key = get_key_inner(left.as_ref(), mid_key_idx)
        .to_vec()
        .into_boxed_slice();
    left.as_mut().header_mut().set_len(mid_key_idx + 1);

    {
        let left_len = mid_key_idx + 1;
        if search_idx < left_len {
            insert_at_inner(left.as_mut(), search_idx, left_idx, &split, right_idx);
        } else {
            insert_at_inner(
                right.as_mut(),
                search_idx - left_len,
                left_idx,
                &split,
                right_idx,
            );
        };
    }

    Ok(PrevUpsertSplitResult::Split(left.idx(), key, right.idx()))
}

async fn free_at_leaf<'a, 'b, B: PageIo>(
    leaf_buf: &mut [u8],
    idx: InPgIdx,
    txn_roots: &mut KeyTrieNodeChildren<TxnRoot<B>>,
    flux: &mut Flux<B>,
    ctx: &mut LallocCtx<'a, 'b, B>,
) -> Result<()> {
    let value = get_value_leaf(leaf_buf, idx);
    match value {
        LeafValueGetResult::Btree { pg_idx_1, pg_idx_2 } => {
            // TODO: need unified existing and new btree delete traversal, since new can be nested in old
            // could drop the roots first to get rid of new mut root flux bufs

            if flux.is_allocated(pg_idx_1) && flux.is_allocated(pg_idx_2) {
                // btree exists before txn
                // NOTE: this doesn't work for existing btree with new children
                visit_pages_btree_root(
                    pg_idx_1,
                    pg_idx_2,
                    &mut (),
                    &mut async |idx, _| ctx.pio.read(idx).await.checked(),
                    &mut |data, _| {
                        flux.remove(data.idx());

                        match data {
                            PageVisitData::Full { idx, .. } => {
                                ctx.root.lalloc.free_on_disk_pg(&mut ctx.defer_guard, idx)
                            }
                            PageVisitData::Free(idx) => ctx.root.lalloc.free.push(idx),
                        }
                    },
                )
                .await?;
            } else {
                todo!()
                // NOTE: if using cached roots when new, should add new visit function that takes root buf
                // visit_pages_btree_root(
                //     pg_idx_1,
                //     pg_idx_2,
                //     flux,
                //     &mut async |idx, flux| flux.read(idx).await,
                //     &mut |data, flux| {
                //         flux.free(data.idx(), ctx);
                //     },
                // )
                // .await?;
            }

            let key = get_key_leaf(leaf_buf, idx);
            txn_roots.remove(key);
        }
        LeafValueGetResult::ValueEmbedded { loc: _, len: _ } => {
            // no-op
        }
        LeafValueGetResult::ValueLinkedList {
            mut pg_idx,
            mut len,
        } => loop {
            let buf = flux.read(pg_idx).await?;

            let next_idx = buf.as_ref().len() - size_of::<PgIdxDisk>() - size_of::<ChecksumDisk>();
            pg_idx = from_bytes::<PgIdxDisk>(&buf.as_ref()[next_idx..]).get();

            flux.free(pg_idx, ctx);

            if len < ctx.meta.page_size() {
                break;
            } else {
                len -= ctx.meta.page_size();
            }
        },
    }

    Ok(())
}

pub(crate) async fn delete<'a, 'b, B: PageIo>(
    key: &[u8],
    root: &mut [u8],
    txn_roots: &mut KeyTrieNodeChildren<TxnRoot<B>>,
    flux: &mut Flux<B>,
    ctx: &mut LallocCtx<'a, 'b, B>,
) -> Result<()> {
    let (root_search, mut path) = get_path(key, root, async |idx| {
        flux.read_mut(idx, async || lalloc(ctx).await).await
    })
    .await?;

    let (leaf_search, mut leaf_buf) = path.pop().unwrap();

    free_at_leaf(leaf_buf.as_mut(), leaf_search.idx(), txn_roots, flux, ctx).await?;
    remove_at_leaf(leaf_buf.as_mut(), leaf_search.idx());

    let mut maybe_pg = if leaf_buf.as_ref().header().len() == 0 {
        flux.free(leaf_buf.idx(), ctx);
        None
    } else {
        Some(leaf_buf.idx())
    };

    while !path.is_empty() {
        let (search, mut buf) = path.pop().unwrap();

        if let Some(pg) = maybe_pg {
            let cur_pg = get_page_ptr(buf.as_ref(), search.pg_idx());
            if pg != cur_pg {
                write_page_ptr(buf.as_mut(), search.pg_idx(), pg);
            }

            return Ok(());
        } else {
            remove_at_inner(buf.as_mut(), search.pg_idx());
            maybe_pg = if buf.as_ref().header().len() == 0 {
                flux.free(buf.idx(), ctx);
                None
            } else {
                Some(buf.idx())
            };
        }
    }

    if let Some(pg) = maybe_pg {
        let cur_pg = get_page_ptr(root, root_search.pg_idx());
        if pg != cur_pg {
            write_page_ptr(root, root_search.pg_idx(), pg);
        }
    } else {
        remove_at_inner(root, root_search.pg_idx());
    }

    Ok(())
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use anyhow::Result;
    use rand::{Rng, RngCore, SeedableRng, rngs::StdRng};

    use crate::{
        bnode::{
            self, BNodeHeader,
            BNodeKind::{self},
            BNodeRootHeader, LeafValue, LeafValueEncoded,
        },
        btree::{
            BTreeGetResult, Scan, ScanBoundry, ScanDirection, ScanRange, UpsertValue, delete, get,
            upsert,
        },
        defer::Defer,
        flux::Flux,
        key::KeyBuf,
        pio::{PageIo, PageIoMemory, PageIoRapidHashV3},
        test::{commit_btree_root_w_lalloc, init_basic_mem_db, shuffle, validate_reachability_db},
        trie::KeyTrieNodeChildren,
        uring::MIN_PAGE_SIZE,
        util::from_bytes_mut,
    };

    async fn build_basic_three_level_tree() -> Result<PageIoMemory> {
        let pio = PageIoMemory::new(MIN_PAGE_SIZE);
        pio.alloc(8).await?;

        let mut p0 = pio.buf();

        let h0 = from_bytes_mut::<BNodeRootHeader>(&mut p0);
        h0.init();
        bnode::insert_at_inner(&mut p0, 0, 2, b"g", 3);
        let p1 = p0.clone();

        pio.write(0, p0).await?;
        pio.write(1, p1).await?;

        let mut p2 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p2).init(BNodeKind::Inner);
        bnode::insert_at_inner(&mut p2, 0, 4, b"d", 5);
        assert_eq!(from_bytes_mut::<BNodeHeader>(&mut p2).len(), 2);
        pio.write(2, p2).await?;

        let mut p3 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p3).init(BNodeKind::Inner);
        bnode::insert_at_inner(&mut p3, 0, 6, b"j", 7);
        pio.write(3, p3).await?;

        let mut p4 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p4).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p4, 0, b"a", &LeafValueEncoded::ValueEmbedded(b"00"));
        bnode::insert_at_leaf(&mut p4, 1, b"b", &LeafValueEncoded::ValueEmbedded(b"01"));
        bnode::insert_at_leaf(&mut p4, 2, b"c", &LeafValueEncoded::ValueEmbedded(b"02"));
        pio.write(4, p4).await?;

        let mut p5 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p5).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p5, 0, b"d", &LeafValueEncoded::ValueEmbedded(b"03"));
        bnode::insert_at_leaf(&mut p5, 1, b"e", &LeafValueEncoded::ValueEmbedded(b"04"));
        bnode::insert_at_leaf(&mut p5, 2, b"f", &LeafValueEncoded::ValueEmbedded(b"05"));
        pio.write(5, p5).await?;

        let mut p6 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p6).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p6, 0, b"g", &LeafValueEncoded::ValueEmbedded(b"06"));
        bnode::insert_at_leaf(&mut p6, 1, b"h", &LeafValueEncoded::ValueEmbedded(b"07"));
        bnode::insert_at_leaf(&mut p6, 2, b"i", &LeafValueEncoded::ValueEmbedded(b"08"));
        pio.write(6, p6).await?;

        let mut p7 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p7).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p7, 0, b"j", &LeafValueEncoded::ValueEmbedded(b"09"));
        bnode::insert_at_leaf(&mut p7, 1, b"k", &LeafValueEncoded::ValueEmbedded(b"10"));
        bnode::insert_at_leaf(&mut p7, 2, b"l", &LeafValueEncoded::ValueEmbedded(b"11"));
        pio.write(7, p7).await?;

        Ok(pio)
    }

    async fn build_basic_flat() -> Result<PageIoMemory> {
        let pio = PageIoMemory::new(MIN_PAGE_SIZE);
        pio.alloc(6).await?;

        let mut p0 = pio.buf();

        let h0 = from_bytes_mut::<BNodeRootHeader>(&mut p0);
        h0.init();
        bnode::insert_at_inner(&mut p0, 0, 2, b"d", 3);
        bnode::insert_at_inner(&mut p0, 1, 3, b"g", 4);
        bnode::insert_at_inner(&mut p0, 2, 4, b"j", 5);
        let p1 = p0.clone();

        pio.write(0, p0).await?;
        pio.write(1, p1).await?;

        let mut p2 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p2).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p2, 0, b"a", &LeafValueEncoded::ValueEmbedded(b"00"));
        bnode::insert_at_leaf(&mut p2, 1, b"b", &LeafValueEncoded::ValueEmbedded(b"01"));
        bnode::insert_at_leaf(&mut p2, 2, b"c", &LeafValueEncoded::ValueEmbedded(b"02"));
        pio.write(2, p2).await?;

        let mut p3 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p3).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p3, 0, b"d", &LeafValueEncoded::ValueEmbedded(b"03"));
        bnode::insert_at_leaf(&mut p3, 1, b"e", &LeafValueEncoded::ValueEmbedded(b"04"));
        bnode::insert_at_leaf(&mut p3, 2, b"f", &LeafValueEncoded::ValueEmbedded(b"05"));
        pio.write(3, p3).await?;

        let mut p4: Vec<u8> = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p4).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p4, 0, b"g", &LeafValueEncoded::ValueEmbedded(b"06"));
        bnode::insert_at_leaf(&mut p4, 1, b"h", &LeafValueEncoded::ValueEmbedded(b"07"));
        bnode::insert_at_leaf(&mut p4, 2, b"i", &LeafValueEncoded::ValueEmbedded(b"08"));
        pio.write(4, p4).await?;

        let mut p5 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p5).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p5, 0, b"j", &LeafValueEncoded::ValueEmbedded(b"09"));
        bnode::insert_at_leaf(&mut p5, 1, b"k", &LeafValueEncoded::ValueEmbedded(b"10"));
        bnode::insert_at_leaf(&mut p5, 2, b"l", &LeafValueEncoded::ValueEmbedded(b"11"));
        pio.write(5, p5).await?;

        Ok(pio)
    }

    async fn build_basic_flat2() -> Result<PageIoMemory> {
        let pio = PageIoMemory::new(MIN_PAGE_SIZE);
        pio.alloc(7).await?;

        let mut p0 = pio.buf();

        let h0 = from_bytes_mut::<BNodeRootHeader>(&mut p0);
        h0.init();
        bnode::insert_init_at_inner(&mut p0, 2);
        let p1 = p0.clone();

        pio.write(0, p0).await?;
        pio.write(1, p1).await?;

        let mut p2 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p2).init(BNodeKind::Inner);
        bnode::insert_at_inner(&mut p2, 0, 3, b"d", 4);
        bnode::insert_at_inner(&mut p2, 1, 4, b"g", 5);
        bnode::insert_at_inner(&mut p2, 2, 5, b"j", 6);
        pio.write(2, p2).await?;

        let mut p3 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p3).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p3, 0, b"a", &LeafValueEncoded::ValueEmbedded(b"00"));
        bnode::insert_at_leaf(&mut p3, 1, b"b", &LeafValueEncoded::ValueEmbedded(b"01"));
        bnode::insert_at_leaf(&mut p3, 2, b"c", &LeafValueEncoded::ValueEmbedded(b"02"));
        pio.write(3, p3).await?;

        let mut p4 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p4).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p4, 0, b"d", &LeafValueEncoded::ValueEmbedded(b"03"));
        bnode::insert_at_leaf(&mut p4, 1, b"e", &LeafValueEncoded::ValueEmbedded(b"04"));
        bnode::insert_at_leaf(&mut p4, 2, b"f", &LeafValueEncoded::ValueEmbedded(b"05"));
        pio.write(4, p4).await?;

        let mut p5: Vec<u8> = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p5).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p5, 0, b"g", &LeafValueEncoded::ValueEmbedded(b"06"));
        bnode::insert_at_leaf(&mut p5, 1, b"h", &LeafValueEncoded::ValueEmbedded(b"07"));
        bnode::insert_at_leaf(&mut p5, 2, b"i", &LeafValueEncoded::ValueEmbedded(b"08"));
        pio.write(5, p5).await?;

        let mut p6 = pio.buf();
        from_bytes_mut::<BNodeHeader>(&mut p6).init(BNodeKind::Leaf);
        bnode::insert_at_leaf(&mut p6, 0, b"j", &LeafValueEncoded::ValueEmbedded(b"09"));
        bnode::insert_at_leaf(&mut p6, 1, b"k", &LeafValueEncoded::ValueEmbedded(b"10"));
        bnode::insert_at_leaf(&mut p6, 2, b"l", &LeafValueEncoded::ValueEmbedded(b"11"));
        pio.write(6, p6).await?;

        Ok(pio)
    }

    #[tokio::test]
    async fn get_test() -> Result<()> {
        async fn assert_value<B: PageIo>(key: &[u8], root: &[u8], flux: &Flux<B>, value: &[u8]) {
            let mut ret = None;

            get(key, root, flux, &mut ret).await.unwrap();

            match ret {
                Some(BTreeGetResult::ValueEmbedded {
                    value_buf: vbuf,
                    len,
                }) => {
                    assert_eq!(&vbuf[..len], value)
                }
                _ => panic!("expected embedded value"),
            }
        }

        async fn check_keys<B: PageIo>(pio: B) -> Result<()> {
            let mut flux = Flux::new(pio);
            let root_buf = flux.read(0).await?;
            let root = root_buf.as_ref();

            assert_value(b"a", &root, &mut flux, b"00").await;
            assert_value(b"b", &root, &mut flux, b"01").await;
            assert_value(b"c", &root, &mut flux, b"02").await;
            assert_value(b"d", &root, &mut flux, b"03").await;
            assert_value(b"e", &root, &mut flux, b"04").await;
            assert_value(b"f", &root, &mut flux, b"05").await;
            assert_value(b"g", &root, &mut flux, b"06").await;
            assert_value(b"h", &root, &mut flux, b"07").await;
            assert_value(b"i", &root, &mut flux, b"08").await;
            assert_value(b"j", &root, &mut flux, b"09").await;
            assert_value(b"k", &root, &mut flux, b"10").await;
            assert_value(b"l", &root, &mut flux, b"11").await;

            Ok(())
        }

        check_keys(build_basic_three_level_tree().await?).await?;
        check_keys(build_basic_flat().await?).await?;
        check_keys(build_basic_flat2().await?).await?;

        Ok(())
    }

    #[tokio::test]
    async fn upsert_simple_fuzz() -> Result<()> {
        let pio = PageIoRapidHashV3::new(PageIoMemory::new(MIN_PAGE_SIZE));
        let defer = Defer::new();
        let mut test_ctx = init_basic_mem_db(&pio, 0, &defer).await?;
        let mut root = test_ctx.root.buf.clone();
        let mut txn_roots = KeyTrieNodeChildren::new();
        let mut flux = Flux::new(pio.clone());
        let mut rng = StdRng::seed_from_u64(192347928);
        let mut map = HashMap::new();

        {
            let mut ctx = test_ctx.ctx();
            for _i in 0..10000 {
                let key = random_alphanumeric_bytes(&mut rng);
                let value = random_alphanumeric_bytes(&mut rng);

                upsert(
                    &key,
                    UpsertValue::Value(LeafValue::Value(&value)),
                    &mut root,
                    &mut txn_roots,
                    &mut flux,
                    &mut ctx,
                )
                .await?;

                if rng.gen_bool(0.5) {
                    upsert(
                        &key,
                        UpsertValue::Value(LeafValue::Value(&value)),
                        &mut root,
                        &mut txn_roots,
                        &mut flux,
                        &mut ctx,
                    )
                    .await?;
                }

                map.insert(key, value);

                // for (_i, (key, value)) in map.iter().enumerate() {
                //     if let Some(found) = get(&key, ctx.root.buf.as_ref(), &mut flux).await? {
                //         if let BtreeGetResult::ValueEmbedded { buf, loc, len } = found {
                //             assert_eq!(value, &buf.as_ref()[loc..loc + len])
                //         } else {
                //             panic!("value should be emdedded")
                //         }
                //     } else {
                //         panic!("expected to find key: {}", str::from_utf8(key)?);
                //     }
                // }
                // println!("{} passed", i);
            }

            let mut get_result = None;

            for (_i, (key, value)) in map.iter().enumerate() {
                get(&key, &root, &flux, &mut get_result).await?;

                if let Some(found) = &get_result {
                    if let BTreeGetResult::ValueEmbedded { value_buf, len } = found {
                        assert_eq!(value, &value_buf[..*len])
                    } else {
                        panic!("value should be emdedded")
                    }
                } else {
                    panic!("expected to find key: {}", str::from_utf8(key)?);
                }
            }
        }

        validate_reachability_db(&pio).await?;
        {
            let mut ctx = test_ctx.ctx();
            commit_btree_root_w_lalloc(&mut root, &mut ctx, &mut flux).await?;
        }
        validate_reachability_db(&pio).await?;

        Ok(())
    }

    #[tokio::test]
    async fn delete_simple_fuzz() -> Result<()> {
        let pio = PageIoRapidHashV3::new(PageIoMemory::new(MIN_PAGE_SIZE));
        let defer = Defer::new();
        let mut test_ctx = init_basic_mem_db(&pio, 0, &defer).await?;
        let mut root = test_ctx.root.buf.clone();
        let mut txn_roots = KeyTrieNodeChildren::new();
        let mut flux = Flux::new(pio.clone());
        let mut rng = StdRng::seed_from_u64(9563820);
        let mut map = HashMap::new();

        {
            let mut ctx = test_ctx.ctx();
            for _i in 0..10000 {
                let key = random_alphanumeric_bytes(&mut rng);
                let value = random_alphanumeric_bytes(&mut rng);

                upsert(
                    &key,
                    UpsertValue::Value(LeafValue::Value(&value)),
                    &mut root,
                    &mut txn_roots,
                    &mut flux,
                    &mut ctx,
                )
                .await?;

                map.insert(key, value);
            }
        }

        let mut keys = map.keys().map(|v| v.clone()).collect::<Vec<_>>();
        keys.sort();
        shuffle(&mut keys, &mut rng);

        {
            let mut ctx = test_ctx.ctx();

            let mut get_result = None;

            for i in 0..keys.len() / 2 {
                let key = &keys[i];

                map.remove(key);
                delete(key, &mut root, &mut txn_roots, &mut flux, &mut ctx).await?;
                get(key, &root, &flux, &mut get_result).await?;

                if let Some(_) = &get_result {
                    panic!("expected key to be gone: {}", str::from_utf8(key)?);
                }
            }

            for (_i, (key, value)) in map.iter().enumerate() {
                get(key, &root, &flux, &mut get_result).await?;

                if let Some(found) = &get_result {
                    if let BTreeGetResult::ValueEmbedded { value_buf, len } = found {
                        assert_eq!(value, &value_buf[..*len])
                    } else {
                        panic!("value should be emdedded")
                    }
                } else {
                    panic!("expected to find key: {}", str::from_utf8(key)?);
                }
            }
        }

        validate_reachability_db(&pio).await?;
        {
            let mut ctx = test_ctx.ctx();
            commit_btree_root_w_lalloc(&mut root, &mut ctx, &mut flux).await?;
        }
        validate_reachability_db(&pio).await?;

        Ok(())
    }

    fn random_alphanumeric_bytes<R: RngCore>(rng: &mut R) -> Vec<u8> {
        const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        (0..rng.gen_range(0..256))
            .map(|_| CHARSET[rng.gen_range(0..CHARSET.len())])
            .collect()
    }

    #[tokio::test]
    async fn scan_test() -> Result<()> {
        let pio = PageIoRapidHashV3::new(PageIoMemory::new(MIN_PAGE_SIZE));
        let defer = Defer::new();
        let mut test_ctx = init_basic_mem_db(&pio, 0, &defer).await?;
        let mut root = test_ctx.root.buf.clone();
        let mut txn_roots = KeyTrieNodeChildren::new();
        let mut flux = Flux::new(pio.clone());
        let mut buf: [u8; size_of::<u64>()];

        fn int_to_key(i: u64) -> KeyBuf {
            let buf: [u8; size_of::<u64>()];
            buf = u64::to_be_bytes(i);
            KeyBuf::from(&buf)
        }

        fn check_kv(i: u64, key: &KeyBuf, value: &BTreeGetResult) {
            let buf: [u8; size_of::<u64>()];
            buf = u64::to_be_bytes(i);
            assert_eq!(&buf, key.as_slice());
            if let BTreeGetResult::ValueEmbedded { value_buf, len } = value {
                assert_eq!(buf[..], value_buf[..*len])
            } else {
                panic!("expected embedded value")
            }
        }

        async fn scan_check<'a, 'b, B: PageIo>(scan: &mut Scan<'a, 'b, B>, start: u64, end: u64) {
            let mut i = start;
            while let Some((key, value)) = scan.next().await.unwrap() {
                check_kv(i, &key, &value);
                match scan.direction {
                    ScanDirection::Ascending => i += 2,
                    ScanDirection::Descending => i -= 2,
                }
            }
            match scan.direction {
                ScanDirection::Ascending => assert_eq!(i, end + 2),
                ScanDirection::Descending => assert_eq!(i, end - 2),
            }
        }

        {
            let mut ctx = test_ctx.ctx();
            let mut i = 4;
            while i <= 20_000 {
                buf = u64::to_be_bytes(i);
                upsert(
                    &buf,
                    UpsertValue::Value(LeafValue::Value(&buf)),
                    &mut root,
                    &mut txn_roots,
                    &mut flux,
                    &mut ctx,
                )
                .await?;
                i += 2;
            }
        }

        // ASCENDING

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Open, ScanBoundry::Open),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 4, 20000).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Inclusive(int_to_key(3)), ScanBoundry::Open),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 4, 20000).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Inclusive(int_to_key(4)), ScanBoundry::Open),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 4, 20000).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Exclusive(int_to_key(4)), ScanBoundry::Open),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 6, 20000).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Inclusive(int_to_key(5)), ScanBoundry::Open),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 6, 20000).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Exclusive(int_to_key(5)), ScanBoundry::Open),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 6, 20000).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(
                    ScanBoundry::Open,
                    ScanBoundry::Inclusive(int_to_key(20_000)),
                ),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 4, 20000).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(
                    ScanBoundry::Open,
                    ScanBoundry::Exclusive(int_to_key(20_000)),
                ),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 4, 19998).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Open, ScanBoundry::Inclusive(int_to_key(19999))),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 4, 19998).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Open, ScanBoundry::Exclusive(int_to_key(19999))),
                ScanDirection::Ascending,
                &flux,
            );
            scan_check(&mut scan, 4, 19998).await;
        }

        // DECENDING

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Open, ScanBoundry::Open),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 20000, 4).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Open, ScanBoundry::Inclusive(int_to_key(20001))),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 20000, 4).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Open, ScanBoundry::Inclusive(int_to_key(20000))),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 20000, 4).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Open, ScanBoundry::Exclusive(int_to_key(20000))),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 19998, 4).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Open, ScanBoundry::Inclusive(int_to_key(19999))),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 19998, 4).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Open, ScanBoundry::Exclusive(int_to_key(19999))),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 19998, 4).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Inclusive(int_to_key(4)), ScanBoundry::Open),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 20000, 4).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Exclusive(int_to_key(4)), ScanBoundry::Open),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 20000, 6).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Inclusive(int_to_key(5)), ScanBoundry::Open),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 20000, 6).await;
        }

        {
            let mut scan = Scan::new(
                &root,
                ScanRange::range(ScanBoundry::Exclusive(int_to_key(5)), ScanBoundry::Open),
                ScanDirection::Descending,
                &flux,
            );
            scan_check(&mut scan, 20000, 6).await;
        }

        Ok(())
    }
}
