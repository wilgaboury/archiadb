use anyhow::Result;

use crate::{
    bnode::{
        BNodeHeader, BNodeKind, BNodeRootHeader, get_page_ptr, get_value_leaf, in_pg_len,
        in_pg_size_of,
    },
    lalloc::{FreeListHeader, idxs_per_fl_page, read_fl_idx},
    meta::Meta,
    uint::{PgIdx, PgIdxDisk},
    util::{ChecksumDisk, btree_header_version, from_bytes, meta_header_version, order_front_back},
};

#[repr(u8)]
#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub(crate) enum PageVisitKind {
    BTreeRoot { is_canonical: bool },
    BTreeInner,
    BTreeLeaf,
    FreeList,
    ValueList,
    Meta { is_canonical: bool },
}

pub(crate) enum PageVisitData<'a> {
    Full {
        kind: PageVisitKind, // find a way to signify cannonical vs non-cannonical
        idx: PgIdx,
        buf: &'a [u8],
    },
    Free(PgIdx),
}

impl<'a> PageVisitData<'a> {
    pub(crate) fn idx(&self) -> PgIdx {
        match self {
            PageVisitData::Full { idx, .. } => *idx,
            PageVisitData::Free(idx) => *idx,
        }
    }
}

pub(crate) async fn visit_pages_db<R, B, C, T>(
    user_data: &mut T,
    read: &mut R,
    callback: &mut C,
) -> Result<()>
where
    R: AsyncFnMut(PgIdx, &mut T) -> Result<B>,
    B: AsRef<[u8]>,
    C: FnMut(PageVisitData, &mut T),
{
    let m1 = read(0, user_data).await?;
    let m2 = read(1, user_data).await?;
    let (mc_idx, meta_buf, _, _) = order_front_back(0, &m1, 1, &m2, meta_header_version)?;
    callback(
        PageVisitData::Full {
            kind: PageVisitKind::Meta {
                is_canonical: mc_idx == 0,
            },
            idx: 0,
            buf: m1.as_ref(),
        },
        user_data,
    );
    callback(
        PageVisitData::Full {
            kind: PageVisitKind::Meta {
                is_canonical: mc_idx == 1,
            },
            idx: 1,
            buf: m2.as_ref(),
        },
        user_data,
    );

    let meta = from_bytes::<Meta>(meta_buf.as_ref());
    visit_pages_btree_root(
        meta.root1.get(),
        meta.root2.get(),
        user_data,
        read,
        callback,
    )
    .await?;

    Ok(())
}

pub(crate) async fn visit_pages_btree_root<R, B, C, T>(
    root_idx_1: PgIdx,
    root_idx_2: PgIdx,
    user_data: &mut T,
    read: &mut R,
    callback: &mut C,
) -> Result<()>
where
    R: AsyncFnMut(PgIdx, &mut T) -> Result<B>,
    B: AsRef<[u8]>,
    C: FnMut(PageVisitData, &mut T),
{
    let r1 = read(root_idx_1, user_data).await?;
    let r2 = read(root_idx_2, user_data).await?;
    let (root_idx, root_buf, _, _) =
        order_front_back(root_idx_1, &r1, root_idx_2, &r2, btree_header_version)?;

    callback(
        PageVisitData::Full {
            kind: PageVisitKind::BTreeRoot {
                is_canonical: root_idx == root_idx_1,
            },
            idx: root_idx_1,
            buf: r1.as_ref(),
        },
        user_data,
    );
    callback(
        PageVisitData::Full {
            kind: PageVisitKind::BTreeRoot {
                is_canonical: root_idx == root_idx_2,
            },
            idx: root_idx_2,
            buf: r2.as_ref(),
        },
        user_data,
    );
    let root = from_bytes::<BNodeRootHeader>(root_buf.as_ref());

    if root.arena.is_valid() {
        let start = root.arena.start.get() + root.arena.next.get();
        let end = root.arena.start.get() + root.arena.len.get();
        for i in start..end {
            callback(PageVisitData::Free(i), user_data)
        }
    }

    let mut next = root.free.get();
    let idxs_per = idxs_per_fl_page(root_buf.as_ref().len() as PgIdx);
    while next != 0 {
        let fl_buf = read(next, user_data).await?;
        callback(
            PageVisitData::Full {
                kind: PageVisitKind::FreeList,
                idx: next,
                buf: fl_buf.as_ref(),
            },
            user_data,
        );

        for i in 0..idxs_per {
            let fl_idx = read_fl_idx(fl_buf.as_ref(), i);
            if fl_idx != 0 {
                callback(PageVisitData::Free(fl_idx), user_data);
            } else {
                break;
            }
        }

        next = from_bytes::<FreeListHeader>(fl_buf.as_ref()).next.get();
    }

    for i in 0..root.node.len.get() {
        let pg_idx = get_page_ptr(root_buf.as_ref(), i);
        visit_pages_btree_node(pg_idx, user_data, read, callback).await?;
    }

    Ok(())
}

pub(crate) async fn visit_pages_btree_node<R, B, C, T>(
    pg_idx: PgIdx,
    user_data: &mut T,
    read: &mut R,
    callback: &mut C,
) -> Result<()>
where
    R: AsyncFnMut(PgIdx, &mut T) -> Result<B>,
    B: AsRef<[u8]>,
    C: FnMut(PageVisitData, &mut T),
{
    let buf = read(pg_idx, user_data).await?;

    let page_kind = match from_bytes::<BNodeHeader>(buf.as_ref()).kind {
        BNodeKind::Root => panic!("cannot be called on root"),
        BNodeKind::Inner => PageVisitKind::BTreeInner,
        BNodeKind::Leaf => PageVisitKind::BTreeLeaf,
    };
    callback(
        PageVisitData::Full {
            kind: page_kind,
            idx: pg_idx,
            buf: buf.as_ref(),
        },
        user_data,
    );

    let header = from_bytes::<BNodeHeader>(buf.as_ref());

    match header.kind {
        BNodeKind::Root => panic!("cannot be called on root"),
        BNodeKind::Inner => {
            for i in 0..header.len.get() {
                let pg_idx = get_page_ptr(buf.as_ref(), i);
                Box::pin(visit_pages_btree_node(pg_idx, user_data, read, callback)).await?;
            }
        }
        BNodeKind::Leaf => {
            for i in 0..header.len.get() {
                let value = get_value_leaf(buf.as_ref(), i);
                match value {
                    crate::bnode::LeafValueGetResult::Btree { pg_idx_1, pg_idx_2 } => {
                        Box::pin(visit_pages_btree_root(
                            pg_idx_1, pg_idx_2, user_data, read, callback,
                        ))
                        .await?;
                    }
                    crate::bnode::LeafValueGetResult::ValueEmbedded { .. } => {
                        // no-op
                    }
                    crate::bnode::LeafValueGetResult::ValueLinkedList { mut pg_idx, .. } => {
                        let chunk_size = (in_pg_len(buf.as_ref())
                            - in_pg_size_of::<PgIdxDisk>()
                            - in_pg_size_of::<ChecksumDisk>())
                            as usize;
                        while pg_idx != 0 {
                            callback(
                                PageVisitData::Full {
                                    kind: PageVisitKind::ValueList,
                                    idx: pg_idx,
                                    buf: buf.as_ref(),
                                },
                                user_data,
                            );
                            let buf = read(pg_idx, user_data).await?;
                            pg_idx = from_bytes::<PgIdxDisk>(&buf.as_ref()[chunk_size..]).get();
                        }
                    }
                }
            }
        }
    }

    Ok(())
}
