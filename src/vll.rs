use anyhow::Result;

use crate::{
    bnode::in_pg_size_of,
    flux::Flux,
    lalloc::{LallocCtx, lalloc},
    page::PageKind,
    pio::PageIo,
    uint::{PgIdx, PgIdxDisk},
    util::{ChecksumDisk, from_bytes, from_bytes_mut},
};

#[repr(C, packed)]
pub(crate) struct VllHeader {
    pub(crate) kind: PageKind,
    pub(crate) next: PgIdxDisk,
}

impl VllHeader {
    pub(crate) fn init(&mut self, next: PgIdx) {
        self.kind = PageKind::FreeList;
        self.next.set(next);
    }
}

pub(crate) async fn create<'a, 'b, B: PageIo>(
    ctx: &mut LallocCtx<'a, 'b, B>,
    flux: &mut Flux<B>,
    value: &[u8],
) -> Result<u64> {
    let chunk_size = (ctx.meta.page_size()
        - in_pg_size_of::<VllHeader>()
        - in_pg_size_of::<ChecksumDisk>()) as usize;

    let mut prev_pg_idx: PgIdx = 0;
    for chunk in value.chunks(chunk_size).rev() {
        let mut buf = flux.buf_mut(lalloc(ctx).await?);
        let mbuf = buf.as_mut();
        let start = size_of::<VllHeader>();
        mbuf[start..start + chunk.len()].copy_from_slice(chunk);
        from_bytes_mut::<VllHeader>(mbuf).init(prev_pg_idx);
        prev_pg_idx = buf.idx();
    }
    Ok(prev_pg_idx)
}

pub(crate) async fn read<B: PageIo>(flux: &Flux<B>, mut pg_idx: u64, buf: &mut [u8]) -> Result<()> {
    let chunk_size = (flux.pio.page_size()
        - in_pg_size_of::<VllHeader>()
        - in_pg_size_of::<ChecksumDisk>()) as usize;
    let mut empty = buf.len();
    while empty > 0 {
        let pg = flux.read(pg_idx).await?;
        let cp_len = std::cmp::min(chunk_size, empty);
        let cp_start = buf.len() - empty;
        let from_start = size_of::<VllHeader>();
        buf[cp_start..cp_start + cp_len]
            .copy_from_slice(&pg.as_ref()[from_start..from_start + cp_len]);
        empty -= cp_len;
        pg_idx = from_bytes::<VllHeader>(pg.as_ref()).next.get();
    }
    Ok(())
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use anyhow::Result;
    use rand::{Rng, RngCore, SeedableRng, rngs::StdRng};

    use crate::{
        defer::Defer,
        flux::Flux,
        pio::{PageIoMemory, PageIoRapidHashV3},
        test::init_basic_mem_db,
        uint::PgIdx,
        uring::MIN_PAGE_SIZE,
        vll,
    };

    #[tokio::test]
    async fn fuzz_block_linked_list() -> Result<()> {
        const PIO_SIZE: PgIdx = 2000;
        const ITERS: usize = 100;
        const MIN_VAL_SIZE: PgIdx = 2 * MIN_PAGE_SIZE;
        const MAX_VAL_SIZE: PgIdx = 8 * MIN_PAGE_SIZE;

        let mut rng = StdRng::seed_from_u64(88369992);

        for _i in 0..ITERS {
            let pio = PageIoRapidHashV3::new(PageIoMemory::new(MIN_PAGE_SIZE));
            let defer = Defer::new();
            let mut test_ctx = init_basic_mem_db(&pio, PIO_SIZE, &defer).await?;
            let mut flux = Flux::new(pio.clone());

            let size = rng.gen_range(MIN_VAL_SIZE..=MAX_VAL_SIZE);
            let mut buffer = vec![0u8; size as usize];
            rng.fill_bytes(&mut buffer);

            let mut ctx = test_ctx.ctx();
            let pg_idx = vll::create(&mut ctx, &mut flux, &buffer).await?;
            let mut read_buffer = vec![0u8; size as usize];
            vll::read(&mut flux, pg_idx, &mut read_buffer).await?;
            assert_eq!(buffer, read_buffer);
        }

        Ok(())
    }
}
