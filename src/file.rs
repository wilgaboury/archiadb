use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    slice,
};

use anyhow::{Result, anyhow, bail};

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
    JustOpen,
    JustCreate,
    OpenOrCreate,
}

impl DbFile {
    pub fn open<P: AsRef<Path>>(path: P, open_option: OpenOption) -> Result<Self> {
        let mut options = OpenOptions::new();
        options.read(true);
        options.write(true);
        match open_option {
            OpenOption::JustOpen => {
                // no-op
            }
            OpenOption::JustCreate => {
                options.create_new(true);
            }
            OpenOrCreate => {
                options.create(true);
            }
        }
        let file = options.open(path.as_ref())?;

        file.try_lock()?; // prevent multiple processes from operating on the same file

        if file.metadata()?.len() > 0 {
            if open_option == OpenOption::JustCreate {
                bail!("file is not empty, failed to just create")
            }

            return Ok(Self {
                path: path.as_ref().to_path_buf(),
                file,
            });
        }

        if open_option == OpenOption::JustOpen {
            bail!("file is empty or not found, failed to just open, must initialize")
        }

        let init_path = init_path(path.as_ref())?;
        if let Err(e) = fs::remove_file(&init_path) {
            if e.kind() != io::ErrorKind::NotFound {
                return Err(anyhow!(e));
            }
        }

        let init_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&init_path)?;

        init_file.try_lock()?;

        // TODO: actually init file contents
        init_file.sync_all()?;

        fs::rename(init_path, &path)?;
        fsync_parent_dir(&path)?;

        Ok(Self {
            path: path.as_ref().to_path_buf(),
            file: init_file,
        })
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

fn init_path(path: &Path) -> Result<PathBuf> {
    let name = path
        .file_name()
        .ok_or_else(|| anyhow!("database path must point to file"))?;
    let mut new_name = OsString::from(".");
    new_name.push(name);
    new_name.push(".init");
    Ok(path.with_file_name(new_name))
}

pub fn fsync_parent_dir<P: AsRef<Path>>(path: P) -> io::Result<()> {
    let parent = path
        .as_ref()
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    #[cfg(unix)]
    {
        File::open(parent)?.sync_all()
    }

    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

        std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(parent)?
            .sync_all()
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = parent;
        Ok(())
    }
}
