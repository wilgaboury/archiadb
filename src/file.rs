use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    slice,
};

use anyhow::{Result, bail};

use crate::{
    bnode::in_pg_size_of,
    file::OpenOption::OpenOrCreate,
    meta::{FmtVerDisk, MagicTypeDisk},
    replicate::Replicas,
    uint::{InPgIdx, InPgIdxDisk},
    uring::{MAX_PAGE_SIZE, MIN_PAGE_SIZE},
};

#[derive(Debug)]
pub struct DbFile {
    path: PathBuf,
    file: File,
}

#[derive(Debug, PartialEq, Eq)]
pub enum OpenOption {
    OpenOrCreate,
    JustOpen,
}

impl DbFile {
    pub fn open<P: AsRef<Path>>(path: P, open_option: OpenOption) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(open_option == OpenOrCreate)
            .open(path.as_ref())?;

        file.try_lock()?; // prevent multiple processes from operating on the same file

        if file.metadata()?.len() > 0 {
            return Ok(Self {
                path: path.as_ref().to_path_buf(),
                file,
            });
        }

        todo!("init")
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn file(&self) -> &File {
        &self.file
    }

    pub(crate) fn probe_pio_metadata(&mut self) -> Result<(InPgIdx, Replicas)> {
        let offset = in_pg_size_of::<MagicTypeDisk>() + in_pg_size_of::<FmtVerDisk>();
        let end = offset + in_pg_size_of::<InPgIdxDisk>() + in_pg_size_of::<u8>();
        if self.file.metadata()?.len() < end {
            bail!("File is too small to contain metadata needed for opening")
        }

        let mut page_size_raw = InPgIdxDisk::new(0);
        let mut replicas_raw = 0u8;
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.read_exact(page_size_raw.as_mut_slice())?;
        self.file
            .seek(SeekFrom::Current(in_pg_size_of::<u8>() as i64))?;
        self.file.read_exact(slice::from_mut(&mut replicas_raw))?;

        let page_size = page_size_raw.get();
        let replicas = Replicas::try_from(replicas_raw)?;

        if page_size < MIN_PAGE_SIZE || page_size % MIN_PAGE_SIZE != 0 || page_size > MAX_PAGE_SIZE
        {
            bail!("Invalid page size in metadata");
        }

        Ok((page_size, replicas))
    }
}

impl Drop for DbFile {
    fn drop(&mut self) {
        self.file.sync_all().expect("Failed to sync file on drop");
    }
}
