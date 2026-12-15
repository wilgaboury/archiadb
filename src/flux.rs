use std::collections::HashMap;

use anyhow::Result;

use crate::{
    bio::{BlockIo, PageReadError, PageReadResultExt},
    lalloc::LallocCtx,
    uint::PgIdx,
};

/// Answers this question: was a given page allocated during the current transaction?
///
/// This is important for page writes and creates a conditional that should be encapsulated/reused:
/// 1. if yes, it can be safely written to it's current index.
/// 2. if no, it must allocate an index for COW.
///
/// Another way of describing the purpose is to dedup COW allocations during
/// a transaction, which may edit the same page multiple times.
///
/// These allocations/pages are "in flux" because they are not yet persisted to disk.
pub(crate) struct Flux<B: BlockIo> {
    pub(crate) bio: B,
    pub(crate) map: HashMap<PgIdx, *mut FluxMapValue<B>>,
}

pub(crate) struct FluxMapValue<B: BlockIo> {
    pub(crate) state: FluxMapValueState,
    pub(crate) buf: B::Buf,
}

pub(crate) enum FluxMapValueState {
    None,
    Shared { count: usize },
    Owned,
}

pub(crate) enum FluxBuf<B: BlockIo> {
    Disk(PgIdx, B::Buf),
    Alloc(FluxBufAlloc<B>),
}

pub(crate) struct FluxBufAlloc<B: BlockIo> {
    idx: u64,
    ptr: *mut FluxMapValue<B>,
}

impl<B: BlockIo> Drop for FluxBufAlloc<B> {
    fn drop(&mut self) {
        let value = unsafe { &mut *self.ptr };
        match &mut value.state {
            FluxMapValueState::None => panic!("shared flux page should never be in none state"),
            FluxMapValueState::Shared { count } => {
                *count -= 1;
                if *count == 0 {
                    let boxed = unsafe { Box::from_raw(self.ptr) };
                    drop(boxed)
                }
            }
            FluxMapValueState::Owned => panic!("shared flux page should never be in owned state"),
        }
    }
}

pub(crate) struct FluxBufMut<B: BlockIo> {
    idx: u64,
    ptr: *mut FluxMapValue<B>,
}

impl<B: BlockIo> FluxBufMut<B> {
    pub(crate) fn idx(&self) -> PgIdx {
        self.idx
    }
}

impl<B: BlockIo> Drop for FluxBufMut<B> {
    fn drop(&mut self) {
        let value = unsafe { &mut *self.ptr };
        match &mut value.state {
            FluxMapValueState::None => {
                let boxed = unsafe { Box::from_raw(self.ptr) };
                drop(boxed)
            }
            FluxMapValueState::Shared { .. } => {
                panic!("mutable flux page should never be in shared state")
            }
            FluxMapValueState::Owned => value.state = FluxMapValueState::None,
        }
    }
}

impl<B: BlockIo> Flux<B> {
    pub(crate) fn new(bio: B) -> Self {
        Flux {
            bio,
            map: HashMap::new(),
        }
    }

    pub(crate) fn is_allocated(&self, idx: PgIdx) -> bool {
        self.map.contains_key(&idx)
    }

    pub(crate) fn buf_mut(&mut self, idx: PgIdx) -> FluxBufMut<B> {
        let buf = self.bio.buf();
        let ptr = Box::into_raw(Box::new(FluxMapValue {
            state: FluxMapValueState::Owned,
            buf,
        }));
        self.map.insert(idx, ptr);
        FluxBufMut { idx, ptr }
    }

    pub(crate) async fn read(&self, idx: u64) -> Result<FluxBuf<B>> {
        match self.map.get(&idx) {
            None => Ok(FluxBuf::Disk(idx, self.bio.read(idx).await.checked()?)),
            Some(ptr) => {
                let value = unsafe { &mut **ptr };

                match &mut value.state {
                    FluxMapValueState::None => {
                        value.state = FluxMapValueState::Shared { count: 2 };
                        Ok(FluxBuf::Alloc(FluxBufAlloc { idx, ptr: *ptr }))
                    }
                    FluxMapValueState::Shared { count } => {
                        *count += 1;
                        Ok(FluxBuf::Alloc(FluxBufAlloc { idx, ptr: *ptr }))
                    }
                    FluxMapValueState::Owned => panic!("cannot create immutable ref to owend page"),
                }
            }
        }
    }

    pub(crate) fn read_mem(&self, idx: u64) -> Option<FluxBuf<B>> {
        match self.map.get(&idx) {
            None => None,
            Some(ptr) => {
                let value = unsafe { &mut **ptr };

                match &mut value.state {
                    FluxMapValueState::None => {
                        value.state = FluxMapValueState::Shared { count: 2 };
                        Some(FluxBuf::Alloc(FluxBufAlloc { idx, ptr: *ptr }))
                    }
                    FluxMapValueState::Shared { count } => {
                        *count += 1;
                        Some(FluxBuf::Alloc(FluxBufAlloc { idx, ptr: *ptr }))
                    }
                    FluxMapValueState::Owned => panic!("cannot create immutable ref to owend page"),
                }
            }
        }
    }

    pub(crate) async fn read_mut<F>(&mut self, idx: u64, alloc: F) -> Result<FluxBufMut<B>>
    where
        F: AsyncFnOnce() -> Result<PgIdx>,
    {
        match self.map.get(&idx) {
            None => {
                let buf = self
                    .bio
                    .read(idx)
                    .await
                    .map_err(PageReadError::into_anyhow)?;
                let ptr = Box::into_raw(Box::new(FluxMapValue {
                    state: FluxMapValueState::Owned,
                    buf,
                }));
                let idx = alloc().await?;
                self.map.insert(idx, ptr);
                Ok(FluxBufMut { idx, ptr })
            }
            Some(ptr) => {
                let value = unsafe { &mut **ptr };

                match &mut value.state {
                    FluxMapValueState::None => {
                        value.state = FluxMapValueState::Owned;
                        Ok(FluxBufMut { idx, ptr: *ptr })
                    }
                    FluxMapValueState::Shared { count } => {
                        if *count == 1 {
                            value.state = FluxMapValueState::Owned;
                            Ok(FluxBufMut { idx, ptr: *ptr })
                        } else {
                            panic!("cannot create mutable ref to already shared page")
                        }
                    }
                    FluxMapValueState::Owned => {
                        panic!("cannot create mutable ref to already owned page")
                    }
                }
            }
        }
    }

    pub(crate) fn read_mem_mut<F>(&mut self, idx: u64) -> Option<FluxBufMut<B>>
    where
        F: AsyncFnOnce() -> Result<PgIdx>,
    {
        match self.map.get(&idx) {
            None => None,
            Some(ptr) => {
                let value = unsafe { &mut **ptr };

                match &mut value.state {
                    FluxMapValueState::None => {
                        value.state = FluxMapValueState::Owned;
                        Some(FluxBufMut { idx, ptr: *ptr })
                    }
                    FluxMapValueState::Shared { count } => {
                        if *count == 1 {
                            value.state = FluxMapValueState::Owned;
                            Some(FluxBufMut { idx, ptr: *ptr })
                        } else {
                            panic!("cannot create mutable ref to already shared page")
                        }
                    }
                    FluxMapValueState::Owned => {
                        panic!("cannot create mutable ref to already owned page")
                    }
                }
            }
        }
    }

    // TODO: implement separate flush and clear commads so that this structure can be flushed when transaction data takes up too much memory

    pub(crate) async fn flush_and_clear(&mut self) -> Result<()> {
        let mut futs = Vec::with_capacity(self.map.len());
        for (k, v) in self.map.drain() {
            if let Some(buf) = Self::dealloc(v) {
                futs.push(self.bio.write(k, buf));
            } else {
                // NOTE: in future this could be replaced with buffer copy
                panic!("could not take buffer for deallocation")
            }
        }

        for fut in futs {
            fut.await?;
        }

        Ok(())
    }

    pub(crate) fn remove(&mut self, pg_idx: PgIdx) -> bool {
        if let Some(ptr) = self.map.remove(&pg_idx) {
            Self::dealloc(ptr);
            true
        } else {
            false
        }
    }

    fn dealloc(ptr: *mut FluxMapValue<B>) -> Option<B::Buf> {
        let value = unsafe { &mut *ptr };

        match &mut value.state {
            FluxMapValueState::None => {
                let boxed = unsafe { Box::from_raw(ptr) };
                Some(boxed.buf)
            }
            FluxMapValueState::Shared { count } => {
                *count -= 1;
                if *count == 0 {
                    let boxed = unsafe { Box::from_raw(ptr) };
                    Some(boxed.buf)
                } else {
                    None
                }
            }
            FluxMapValueState::Owned => {
                value.state = FluxMapValueState::None;
                None
            }
        }
    }

    pub(crate) fn free<'a, 'd>(&mut self, pg_idx: PgIdx, ctx: &mut LallocCtx<'a, 'd, B>) {
        if self.remove(pg_idx) {
            ctx.root.lalloc.free_in_mem_page(pg_idx);
        } else {
            ctx.root
                .lalloc
                .free_on_disk_pg(&mut ctx.defer_guard, pg_idx);
        }
    }
}

impl<B: BlockIo> Drop for Flux<B> {
    fn drop(&mut self) {
        for (_k, ptr) in self.map.drain() {
            Self::dealloc(ptr);
        }
    }
}

impl<B: BlockIo> AsRef<[u8]> for FluxBuf<B> {
    fn as_ref(&self) -> &[u8] {
        match self {
            FluxBuf::Disk(_pg_idx, buf) => buf.as_ref(),
            FluxBuf::Alloc(alloc) => {
                let value = unsafe { &mut *alloc.ptr };
                value.buf.as_mut()
            }
        }
    }
}

impl<B: BlockIo> AsRef<[u8]> for FluxBufMut<B> {
    fn as_ref(&self) -> &[u8] {
        let value = unsafe { &mut *self.ptr };
        value.buf.as_mut()
    }
}

impl<B: BlockIo> AsMut<[u8]> for FluxBufMut<B> {
    fn as_mut(&mut self) -> &mut [u8] {
        let value = unsafe { &mut *self.ptr };
        value.buf.as_mut()
    }
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use anyhow::Result;

    use crate::{
        bio::{BlockIo, BlockIoMemory},
        flux::Flux,
        uring::MIN_PAGE_SIZE,
    };

    #[tokio::test]
    async fn verify_basic_workflow() -> Result<()> {
        let bio = BlockIoMemory::new(MIN_PAGE_SIZE);
        bio.alloc(2).await?;

        let mut buf = bio.buf();
        buf.fill(0x01);
        bio.write(0, buf).await?;

        let mut buf = bio.buf();
        buf.fill(0x02);
        bio.write(1, buf).await?;

        let mut flux = Flux::new(bio.clone());

        {
            let buf = flux.read(0).await?;
            assert!(buf.as_ref().iter().all(|b| *b == 0x01));
        }

        {
            let buf = flux.read(1).await?;
            assert!(buf.as_ref().iter().all(|b| *b == 0x02));
        }

        {
            let mut buf = flux.buf_mut(0);
            buf.as_mut().fill(0x03);
        }

        let buf = bio.read(0).await?;
        assert!(buf.iter().all(|b| *b == 0x01));

        {
            let mut buf = flux
                .read_mut(0, async || panic!("already allocated"))
                .await?;
            assert!(buf.as_ref().iter().all(|b| *b == 0x03));
            buf.as_mut().fill(0x04);
        }

        flux.flush_and_clear().await?;

        let buf = bio.read(0).await?;
        assert!(buf.iter().all(|b| *b == 0x04));

        Ok(())
    }
}
