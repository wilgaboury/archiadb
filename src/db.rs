use std::{collections::BTreeSet, sync::Arc, time::Duration};

use anyhow::{Context, Ok, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::{
    bll,
    bnode::{BNodeRootHeader, LeafValue},
    btree::{self, BTreeGetResult, UpsertValue},
    defer::{Defer, DeferGuard},
    flux::{Flux, FluxBufMut},
    galloc::{Galloc, galloc_recover},
    karc::Karc,
    key::{KeyPath, KeyPathBuf},
    key_path,
    lalloc::{Lalloc, LallocCtx, write_fl_and_reset},
    lock::{Lock, LockGuard, LockType},
    meta::MetaHandler,
    pio::{PageIo, PageReadResultExt, WriteOptions},
    trie::{KeyTrie, KeyTrieNode, KeyTrieNodeChildren},
    uint::PgIdx,
    util::{
        FrontBack, LockVec, ROOT_PAGE_IDX_1, ROOT_PAGE_IDX_2, btree_header_version,
        collect_intermediary_decendants, from_bytes, from_bytes_mut, lca, order_front_back,
        read_root_w_retry,
    },
};

#[repr(u8)]
#[derive(PartialEq, Eq, Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum PageKind {
    BTreeRoot = 0,
    BTreeInner,
    BTreeLeaf,
    FreeList,
    ValueList,
}

#[derive(Debug, Clone)]
pub struct Db<B: PageIo> {
    pub(crate) inner: Arc<DbInner<B>>,
}

#[derive(Debug)]
pub(crate) struct DbInner<B: PageIo> {
    pub(crate) meta: MetaHandler,
    pub(crate) pio: B,
    pub(crate) galloc: Galloc,
    pub(crate) defer: Defer,
    pub(crate) read_locks: Karc<KeyPathBuf, Lock>,
    pub(crate) write_locks: Karc<KeyPathBuf, Mutex<()>>,
}

impl<B: PageIo> Db<B> {
    pub async fn new(pio: B) -> Result<Self> {
        let meta = MetaHandler::from_pio(&pio).await?;

        galloc_recover(&meta, &pio).await?;

        if meta.len() == 2 {
            init_db_root(&meta, &pio).await?;
        }

        Ok(Self {
            inner: Arc::new(DbInner {
                meta,
                pio,
                galloc: Galloc::new(),
                defer: Defer::new(),
                read_locks: Karc::new(Box::new(|| Lock::new())),
                write_locks: Karc::new(Box::new(|| Mutex::new(()))),
            }),
        })
    }

    pub fn page_size(&self) -> usize {
        self.inner.meta.page_size() as usize
    }

    pub fn txn(&self) -> TxnBuilder<'_, B> {
        TxnBuilder {
            db: &self.inner,
            ops: KeyTrie::new(),
        }
    }

    pub fn try_close(self) -> Result<()> {
        let _inner = Arc::try_unwrap(self.inner)
            .map_err(|_| anyhow!("could not close database, multiple references still exist"))?;
        Ok(())
    }
}

pub(crate) async fn init_db_root<B: PageIo>(meta: &MetaHandler, pio: &B) -> Result<()> {
    let front_idx = 2;
    let back_idx = 3;
    pio.alloc(4).await?;

    let mut front = pio.buf();
    let mut back = pio.buf();
    from_bytes_mut::<BNodeRootHeader>(front.as_mut()).init();
    from_bytes_mut::<BNodeRootHeader>(back.as_mut()).init();
    pio.write(front_idx, front).await?;
    pio.write(back_idx, back).await?;

    pio.sync().await?;

    meta.mutate_async(pio, |meta| {
        meta.len.set(4);
    })
    .await?;

    Ok(())
}

pub struct TxnBuilder<'a, B: PageIo> {
    db: &'a DbInner<B>,
    ops: KeyTrie<LockType>,
}

impl<'a, B: PageIo> TxnBuilder<'a, B> {
    pub fn read(mut self, path: &KeyPath) -> Result<Self> {
        self.ops.insert_lock(path, LockType::Read)?;
        Ok(self)
    }

    pub fn write(mut self, path: &KeyPath) -> Result<Self> {
        self.ops.insert_lock(path, LockType::Write)?;
        Ok(self)
    }

    pub fn read_recur(mut self, path: &KeyPath) -> Result<Self> {
        self.ops.insert_lock(path, LockType::ReadRecursive)?;
        Ok(self)
    }

    pub async fn begin(self) -> Txn<'a, B> {
        let defer_guard = self.db.defer.begin();
        let mut guards = LockVec(Vec::new());
        for (path, lock_type) in self.ops.bfs_iter() {
            guards
                .0
                .push(self.db.read_locks.get(path).acquire(*lock_type).await);
        }

        Txn {
            db: self.db,
            defer_guard,
            guards,
            ops: self.ops,
            flux: Flux::new(self.db.pio.clone()),
            roots: KeyTrie::new(),
        }
    }
}

pub(crate) enum TxnRoot<B: PageIo> {
    Cache(TxnCacheRoot<B>),
    Mut(TxnMutRoot<B>),
    New(TxnNewRoot<B>),
}

pub(crate) struct TxnCacheRoot<B: PageIo> {
    buf: B::Buf,
}

pub(crate) struct TxnMutRoot<B: PageIo> {
    buf: B::Buf,
    lalloc: TxnMutRootLalloc,
}

pub(crate) struct TxnMutRootLalloc {
    // quick and dirty, but maybe these two fields should just be merged into Lalloc
    pub(crate) fb: FrontBack,
    pub(crate) buf: Box<[u8]>,
    pub(crate) lalloc: Lalloc,
    pub(crate) dirty: bool,
}

pub(crate) struct TxnNewRoot<B: PageIo> {
    pub(crate) idxs: (PgIdx, PgIdx),
    pub(crate) buf: FluxBufMut<B>,
}

impl<B: PageIo> TxnRoot<B> {
    pub(crate) fn as_ref(&self) -> &[u8] {
        match self {
            TxnRoot::Cache(root) => root.buf.as_ref(),
            TxnRoot::Mut(root) => root.buf.as_ref(),
            TxnRoot::New(root) => root.buf.as_ref(),
        }
    }
}

impl TxnMutRootLalloc {
    pub fn new(fb: FrontBack, root: &[u8]) -> Self {
        let mut buf = vec![0; root.as_ref().len()].into_boxed_slice();
        buf.copy_from_slice(root.as_ref());

        let arena = from_bytes::<BNodeRootHeader>(root.as_ref()).arena.to_mem();

        Self {
            fb,
            buf,
            lalloc: Lalloc::new(arena),
            dirty: false,
        }
    }
}

pub enum WriteValue<'a> {
    BTree,
    Data(&'a [u8]),
}

impl<'a> WriteValue<'a> {
    pub(crate) async fn to_leaf_val<P: PageIo>(
        self,
        key: &[u8],
        ctx: &mut LallocCtx<'_, '_, P>,
        flux: &mut Flux<P>,
        children: &mut KeyTrieNodeChildren<TxnRoot<P>>,
    ) -> Result<LeafValue<'a>> {
        Ok(match self {
            WriteValue::BTree => {
                let mut b1 = flux.buf_mut(crate::lalloc::lalloc(ctx).await?);
                let mut b2 = flux.buf_mut(crate::lalloc::lalloc(ctx).await?);

                from_bytes_mut::<BNodeRootHeader>(b1.as_mut()).init();
                from_bytes_mut::<BNodeRootHeader>(b2.as_mut()).init();

                let ret = LeafValue::Btree {
                    pg_idx_1: b1.idx(),
                    pg_idx_2: b2.idx(),
                };

                children.insert(
                    key.to_vec().into_boxed_slice(),
                    KeyTrieNode::new(TxnRoot::New(TxnNewRoot {
                        idxs: (b1.idx(), b2.idx()),
                        buf: b1,
                    })),
                );

                ret
            }
            WriteValue::Data(data) => LeafValue::Value(data),
        })
    }
}

pub struct Txn<'a, B: PageIo> {
    pub(crate) db: &'a DbInner<B>,
    pub(crate) defer_guard: DeferGuard<'a>,
    pub(crate) guards: LockVec<LockGuard>,
    pub(crate) ops: KeyTrie<LockType>,
    pub(crate) flux: Flux<B>,
    pub(crate) roots: KeyTrie<TxnRoot<B>>,
}

pub enum Either<T1, T2> {
    This(T1),
    That(T2),
}

impl<'a, P: PageIo> Txn<'a, P> {
    pub(crate) fn to_lalloc_ctx<'b>(
        &'b mut self,
        root: &'b mut TxnMutRootLalloc,
    ) -> LallocCtx<'b, 'a, P> {
        LallocCtx {
            galloc: &self.db.galloc,
            meta: &self.db.meta,
            pio: &self.db.pio,
            defer_guard: &mut self.defer_guard,
            root,
        }
    }

    pub(crate) fn to_lalloc_ctx_and_flux<'b>(
        &'b mut self,
        root: &'b mut TxnMutRootLalloc,
    ) -> (LallocCtx<'b, 'a, P>, &'b mut Flux<P>) {
        (
            LallocCtx {
                galloc: &self.db.galloc,
                meta: &self.db.meta,
                pio: &self.db.pio,
                defer_guard: &mut self.defer_guard,
                root,
            },
            &mut self.flux,
        )
    }

    pub(crate) async fn create_root_root_info(&mut self) -> Result<TxnMutRootLalloc> {
        self.create_root_info(key_path![], self.db.meta.root1(), self.db.meta.root2())
            .await
    }

    pub(crate) async fn create_root_info(
        &mut self,
        key: &KeyPath,
        pg_idx_1: PgIdx,
        pg_idx_2: PgIdx,
    ) -> Result<TxnMutRootLalloc> {
        let (pg_idx_1, pg1, pg_idx_2, _pg2) =
            read_root_w_retry(self.db, key, pg_idx_1, pg_idx_2, Duration::from_secs(1)).await?;
        let fb = FrontBack::new(pg_idx_1, pg_idx_2);
        Ok(TxnMutRootLalloc::new(fb, pg1.as_ref()))
    }

    pub async fn read(&self, path: impl AsRef<KeyPath>) -> Result<Option<Box<[u8]>>> {
        self.ops
            .validate_read(path.as_ref())
            .context("read validation failed")?;

        let len = path.as_ref().len();

        if len == 0 {
            bail!("path is empty")
        }

        let mut key_iter = path.as_ref().into_iter().peekable();
        let mut path_buf = KeyPathBuf::new();
        let mut i: usize = 0;

        let root_data = match self.roots.root.as_ref() {
            Some(mut mem_root) => {
                while i < len - 1 {
                    let key = key_iter.next().unwrap();

                    if let Some(next) = mem_root.children.get(key) {
                        mem_root = next;
                    } else {
                        break;
                    }

                    key_iter.next();
                    path_buf.push(key);
                    i += 1;
                }
                Either::This(mem_root)
            }
            None => {
                let (_, buf, _, _) = read_root_w_retry(
                    self.db,
                    &path_buf,
                    self.db.meta.root1(),
                    self.db.meta.root2(),
                    Duration::from_millis(0),
                )
                .await?;
                Either::That(buf)
            }
        };

        let mut root_buf: P::Buf;
        let mut root = match &root_data {
            Either::This(mem_root) => mem_root.value.as_ref(),
            Either::That(buf) => buf.as_ref(),
        };

        while i < len - 1 {
            let key = key_iter.next().unwrap();
            path_buf.push(key);
            i += 1;

            let mut ret: Option<BTreeGetResult> = None;
            btree::get(key, root, &self.flux, &mut ret).await?;

            match ret {
                Some(BTreeGetResult::BTree { pg_idx_1, pg_idx_2 }) => {
                    let (_, buf, _, _) = read_root_w_retry(
                        self.db,
                        &path_buf,
                        pg_idx_1,
                        pg_idx_2,
                        Duration::from_millis(0),
                    )
                    .await?;
                    root_buf = buf;
                    root = root_buf.as_ref();
                }
                _ => return Ok(None),
            }
        }

        let key = key_iter.next().unwrap();
        let mut ret: Option<BTreeGetResult> = None;
        btree::get(key, root, &self.flux, &mut ret).await?;

        match ret {
            Some(BTreeGetResult::ValueEmbedded { value_buf, len }) => {
                Ok(Some(value_buf[0..len].to_vec().into_boxed_slice()))
            }
            Some(BTreeGetResult::ValueLinkedList { pg_idx, len }) => {
                let mut value_buf = vec![0u8; len as usize].into_boxed_slice();
                bll::read(&self.flux, pg_idx, &mut value_buf).await?;
                Ok(Some(value_buf))
            }
            _ => Ok(None),
        }
    }

    pub async fn upsert(&mut self, path: &KeyPath, value: WriteValue<'_>) -> Result<()> {
        // this function sucks so badly, it makes me want to die

        self.ops
            .validate_write(path)
            .context("write validation failed")?;

        let len = path.as_ref().len();

        if len == 0 {
            bail!("path is empty")
        }

        let mut key_iter = path.as_ref().into_iter().peekable();
        let mut path_buf = KeyPathBuf::new();
        let mut i: usize = 0;
        let mut lalloc: Option<&mut TxnMutRootLalloc> = None;

        let (mut trie_val, mut trie_children) = match self.roots.root.as_mut() {
            Some(cur_mem_root) => (&mut cur_mem_root.value, &mut cur_mem_root.children),
            None => {
                let (front, buf, back, _) = read_root_w_retry(
                    self.db,
                    &path_buf,
                    self.db.meta.root1(),
                    self.db.meta.root2(),
                    Duration::from_millis(0),
                )
                .await?;

                self.roots.root = Some(KeyTrieNode::new(
                    match self.ops.root.as_ref().unwrap().value() {
                        LockType::Read | LockType::ReadChildWrite | LockType::ReadRecursive => {
                            TxnRoot::Cache(TxnCacheRoot { buf })
                        }
                        LockType::Write => {
                            let lalloc = Lalloc::from(buf.as_ref());
                            let lalloc = TxnMutRootLalloc {
                                fb: FrontBack::new(front, back),
                                buf: buf.as_ref().to_vec().into_boxed_slice(),
                                lalloc,
                                dirty: false,
                            };
                            TxnRoot::Mut(TxnMutRoot { buf, lalloc })
                        }
                    },
                ));

                let root = self.roots.root.as_mut().unwrap();
                (&mut root.value, &mut root.children)
            }
        };

        while i < len - 1 {
            let key = key_iter.next().unwrap();
            path_buf.push(key);
            i += 1;

            if !trie_children.contains_key(key) {
                let mut ret: Option<BTreeGetResult> = None;
                btree::get(key, trie_val.as_ref(), &self.flux, &mut ret).await?;

                match ret {
                    Some(BTreeGetResult::BTree { pg_idx_1, pg_idx_2 }) => {
                        let (front_idx, buf, back_idx, _) = read_root_w_retry(
                            self.db,
                            &path_buf,
                            pg_idx_1,
                            pg_idx_2,
                            Duration::from_millis(0),
                        )
                        .await?;

                        if lalloc.is_some() || {
                            matches!(
                                self.ops.get(&path_buf).map(|n| n.value),
                                Some(LockType::Write)
                            )
                        } {
                            let lalloc = Lalloc::from(buf.as_ref());
                            let lalloc = TxnMutRootLalloc {
                                fb: FrontBack::new(front_idx, back_idx),
                                buf: buf.as_ref().to_vec().into_boxed_slice(),
                                lalloc,
                                dirty: false,
                            };
                            trie_children.insert(
                                key.to_vec().into_boxed_slice(),
                                KeyTrieNode::new(TxnRoot::Mut(TxnMutRoot { buf, lalloc })),
                            );
                        } else {
                            trie_children.insert(
                                key.to_vec().into_boxed_slice(),
                                KeyTrieNode::new(TxnRoot::Cache(TxnCacheRoot { buf })),
                            );
                        }
                    }
                    _ => bail!("expected further traversal"),
                }
            }

            let next = trie_children.get_mut(key).unwrap();
            lalloc = match trie_val {
                TxnRoot::Cache(_) | TxnRoot::New(_) => lalloc,
                TxnRoot::Mut(txn_mut_root) => Some(&mut txn_mut_root.lalloc),
            };
            trie_val = &mut next.value;
            trie_children = &mut next.children;
        }

        let key = key_iter.next().unwrap();

        let (root_buf, lalloc) = match trie_val {
            TxnRoot::Cache(txn_cache_root) => (txn_cache_root.buf.as_mut(), lalloc.unwrap()),
            TxnRoot::Mut(txn_mut_root) => (txn_mut_root.buf.as_mut(), &mut txn_mut_root.lalloc),
            TxnRoot::New(txn_new_root) => (txn_new_root.buf.as_mut(), lalloc.unwrap()),
        };

        lalloc.dirty = true;

        // TODO: need to handle btree insertion and whatnot

        let mut ctx = LallocCtx {
            galloc: &self.db.galloc,
            meta: &self.db.meta,
            pio: &self.db.pio,
            defer_guard: &mut self.defer_guard,
            root: lalloc,
        };
        let upsert_value = value
            .to_leaf_val(key, &mut ctx, &mut self.flux, &mut trie_children)
            .await?;

        btree::upsert(
            key,
            UpsertValue::Value((upsert_value, trie_children)),
            root_buf,
            &mut self.flux,
            &mut ctx,
        )
        .await?;

        Ok(())
    }

    pub async fn delete(&self, _path: impl AsRef<KeyPath>) -> Result<()> {
        todo!()
    }

    pub async fn scan(
        &self,
        _root: &KeyPath,
        _start: Option<&[u8]>,
        _end: Option<&[u8]>,
    ) -> impl Iterator<Item = (KeyPathBuf, Vec<u8>)> {
        todo!();
        #[allow(unreachable_code)]
        std::iter::empty()
    }

    pub async fn commit(&mut self) -> Result<()> {
        let dirty_write_keys = self
            .roots
            .dfs_iter()
            .filter_map(|(k, v)| match v {
                TxnRoot::Cache(_) => None,
                TxnRoot::Mut(txn_mut_root) => {
                    if txn_mut_root.lalloc.dirty {
                        Some(k)
                    } else {
                        None
                    }
                }
                TxnRoot::New(_) => None,
            })
            .collect::<BTreeSet<_>>();

        let dirty_lca_key = lca(dirty_write_keys.iter().map(|k| k.as_ref()));

        let dirty_keys = collect_intermediary_decendants(
            dirty_lca_key.as_ref(),
            dirty_write_keys.iter().map(|k| k.as_ref()),
        );

        {
            let wlock_keys = dirty_keys.difference(&dirty_write_keys);
            let wlocks: Vec<_> = wlock_keys
                .into_iter()
                .map(|k| self.db.write_locks.get(k.clone()))
                .collect();
            let mut wgaurds = LockVec(Vec::with_capacity(wlocks.len()));

            // reverse is important here for bottom up lock ordering
            for wlock in wlocks.iter().rev() {
                wgaurds.0.push(wlock.lock().await);
            }

            let dirty_sub = self
                .roots
                .remove(dirty_lca_key.as_ref(), &|_| false)
                .unwrap();

            let (mut lca, mut children) = self
                .get_dirty_lca(dirty_lca_key.as_ref(), dirty_sub)
                .await?;

            Self::prune_dirty_sub(&mut children);
            self.upsert_dirty_to_lca(&mut lca, children).await?;

            self.flux.flush_and_clear().await?;
            self.db.pio.sync().await?;

            self.write_root(lca).await?;
            self.db.pio.sync().await?
        }

        self.defer_guard.flush();
        self.roots.root = None;

        Ok(())
    }

    async fn write_root(&mut self, root: TxnMutRoot<P>) -> Result<()> {
        let TxnMutRoot {
            mut buf,
            mut lalloc,
        } = root;

        {
            let (mut ctx, flux) = self.to_lalloc_ctx_and_flux(&mut lalloc);
            write_fl_and_reset(buf.as_mut(), &mut ctx, flux).await?;
        }

        // update version
        {
            let new_root_header = from_bytes_mut::<BNodeRootHeader>(buf.as_mut());
            let cur_root_header = from_bytes::<BNodeRootHeader>(&lalloc.buf);
            new_root_header
                .version
                .set(cur_root_header.version.get() + 1);
        }

        self.db
            .pio
            .write_with_options(lalloc.fb.back(), buf, &WriteOptions::overwrite())
            .await?;

        Ok(())
    }

    async fn get_dirty_lca(
        &mut self,
        key_path: &KeyPath,
        dirty_sub: KeyTrieNode<TxnRoot<P>>,
    ) -> Result<(TxnMutRoot<P>, KeyTrieNodeChildren<TxnRoot<P>>)> {
        let KeyTrieNode { value, children } = dirty_sub;
        if let TxnRoot::Mut(root) = value {
            return Ok((root, children));
        }

        let (mut pg1, mut pg2) = (ROOT_PAGE_IDX_1, ROOT_PAGE_IDX_2);

        let mut key_buf = KeyPathBuf::new();
        for key in key_path {
            let (_, root, _, _) = read_root_w_retry(
                &self.db,
                key_buf.as_ref(),
                pg1,
                pg2,
                Duration::from_millis(200),
            )
            .await?;

            let mut ret: Option<BTreeGetResult> = None;
            btree::get(key, root.as_ref(), &self.flux, &mut ret).await?;

            match ret {
                Some(BTreeGetResult::BTree { pg_idx_1, pg_idx_2 }) => {
                    pg1 = pg_idx_1;
                    pg2 = pg_idx_2;
                }
                _ => panic!("least common ancestor node must exist"),
            }

            key_buf.push(key);
        }

        let b1 = self.db.pio.read(pg1).await.unchecked()?;
        let b2 = self.db.pio.read(pg2).await.unchecked()?;
        let (front, buf, back, _) = order_front_back(pg1, b1, pg2, b2, btree_header_version)?;
        let lalloc = Lalloc::from(buf.as_ref());
        let mut lalloc_buf = buf.as_ref().to_vec().into_boxed_slice();
        lalloc_buf.copy_from_slice(buf.as_ref());

        Ok((
            TxnMutRoot {
                buf,
                lalloc: TxnMutRootLalloc {
                    fb: FrontBack::new(front, back),
                    buf: lalloc_buf,
                    lalloc,
                    dirty: true,
                },
            },
            children,
        ))
    }

    fn prune_dirty_sub(children: &mut KeyTrieNodeChildren<TxnRoot<P>>) -> bool {
        children.retain(|_key, value| match value.value {
            TxnRoot::Cache(_) => Self::prune_dirty_sub(&mut value.children),
            TxnRoot::Mut(ref mutable) => {
                Self::prune_dirty_sub(&mut value.children) || mutable.lalloc.dirty
            }
            TxnRoot::New(_) => false,
        });
        children.is_empty()
    }

    async fn upsert_dirty_to_lca(
        &mut self,
        txn_root: &mut TxnMutRoot<P>,
        children: KeyTrieNodeChildren<TxnRoot<P>>,
    ) -> Result<()> {
        for (key, value) in children {
            let child = match value.value {
                TxnRoot::Cache(_) => {
                    let mut ret: Option<BTreeGetResult> = None;
                    btree::get(&key, txn_root.buf.as_ref(), &mut self.flux, &mut ret).await?;
                    match ret {
                        Some(BTreeGetResult::BTree { pg_idx_1, pg_idx_2 }) => {
                            let b1 = self.db.pio.read(pg_idx_1).await.unchecked()?;
                            let b2 = self.db.pio.read(pg_idx_2).await.unchecked()?;
                            let (front, buf, back, _) =
                                order_front_back(pg_idx_1, b1, pg_idx_2, b2, btree_header_version)?;
                            let lalloc =
                                TxnMutRootLalloc::new(FrontBack::new(front, back), buf.as_ref());
                            TxnMutRoot { buf, lalloc }
                        }
                        _ => bail!("there must be a btree here"),
                    }
                }
                TxnRoot::Mut(txn_mut_root) => txn_mut_root,
                TxnRoot::New(_) => continue,
            };

            let pgs = {
                let TxnMutRoot {
                    mut buf,
                    lalloc: mut txn_lalloc,
                } = child;

                // update version
                {
                    let new_root_header = from_bytes_mut::<BNodeRootHeader>(buf.as_mut());
                    let cur_root_header = from_bytes::<BNodeRootHeader>(&txn_lalloc.buf);
                    new_root_header
                        .version
                        .set(cur_root_header.version.get() + 1);
                }

                let (mut ctx, flux) = self.to_lalloc_ctx_and_flux(&mut txn_lalloc);
                write_fl_and_reset(buf.as_mut(), &mut ctx, flux).await?;
                let pg_idx = crate::lalloc::lalloc(&mut ctx).await?;

                flux.register(buf, pg_idx);

                (pg_idx, txn_lalloc.fb.front())
            };

            {
                let (mut ctx, flux) = self.to_lalloc_ctx_and_flux(&mut txn_root.lalloc);
                btree::upsert(
                    &key,
                    UpsertValue::BTreeReplace(pgs),
                    txn_root.buf.as_mut(),
                    flux,
                    &mut ctx,
                )
                .await?;
            }
        }

        Ok(())
    }
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use std::{
        fs::File,
        io::{Read, Seek, SeekFrom, Write},
    };

    use crate::{
        meta::{MAGIC, MagicType},
        test::TmpDir,
        uint::InPgIdx,
        util::update_checksum_rapidhash_v3,
    };

    use function_name::named;

    use super::*;

    #[named]
    #[tokio::test]
    async fn magic_check() -> Result<()> {
        fn corrput_magic(page_size: PgIdx, file: &mut File, loc: InPgIdx) -> Result<()> {
            let mut buf = vec![0u8; page_size as usize];

            file.seek(SeekFrom::Start((loc * page_size) as u64))?;
            file.read_exact(&mut buf)?;

            let bad_magic = MagicType::to_le_bytes(MAGIC + 1);
            buf[0..size_of::<MagicType>()].copy_from_slice(&bad_magic);
            update_checksum_rapidhash_v3(&mut buf);

            file.seek(SeekFrom::Start((loc * page_size) as u64))?;
            file.write_all(&buf)?;

            Ok(())
        }

        let tmp = TmpDir::new(function_name!()).unwrap();
        let db = tmp.db().await?;
        let page_size = db.inner.pio.page_size();
        db.try_close()?;

        corrput_magic(page_size, &mut tmp.file_raw()?, 0)?;
        corrput_magic(page_size, &mut tmp.file_raw()?, 1)?;

        let err = tmp.db().await.unwrap_err();

        assert!(
            err.to_string()
                .contains("file is not an archia db file or magic number is corrupted")
        );

        Ok(())
    }

    #[named]
    #[tokio::test]
    async fn test_simple_get_set() -> Result<()> {
        let tmp = TmpDir::new(function_name!())?;
        let db = tmp.db().await?;

        {
            let mut txn = db.txn().write(key_path![])?.begin().await;
            txn.upsert(key_path![b"a"], WriteValue::BTree).await?;
            txn.upsert(key_path![b"a", b"b"], WriteValue::Data(b"1"))
                .await?;
            txn.commit().await?;
        }

        {
            let txn = db.txn().read(key_path![b"a"])?.begin().await;
            let ret = txn.read(key_path![b"a", b"b"]).await?;
            assert_eq!(ret.unwrap().as_ref(), b"1");
        }

        Ok(())
    }
}
