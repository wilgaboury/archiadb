use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use anyhow::{Result, anyhow, bail};
use bon::Builder;

use crate::{
    file::OpenOption::OpenOrCreate,
    meta::Meta,
    replicate::{Replicas, logical_to_physical_intern},
    uint::{InPgIdx, PgIdx},
    uring::{MIN_PAGE_SIZE, choose_page_size},
    util::{from_bytes, from_bytes_mut, update_checksum},
};

#[derive(Debug)]
pub struct DbFile {
    path: PathBuf,
    file: File,
}

#[derive(Debug)]
pub enum OpenOption {
    JustOpen,
    JustCreate(CreateOptions),
    OpenOrCreate(CreateOptions),
}

#[derive(Builder, Debug)]
pub struct CreateOptions {
    replicas: Replicas,
    stripe: u64,
}

impl CreateOptions {
    fn replicated() -> Self {
        Self {
            replicas: Replicas::TWO,
            stripe: 512,
        }
    }
}

impl Default for CreateOptions {
    fn default() -> Self {
        Self {
            replicas: Replicas::ONE,
            stripe: 1,
        }
    }
}

pub struct ProbeMetadata {
    pub page_size: InPgIdx,
    pub replicas: Replicas,
    pub stripe: PgIdx,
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
            OpenOption::JustCreate(_) => {
                options.create_new(true);
            }
            OpenOrCreate(_) => {
                options.create(true);
            }
        }
        let file = options.open(path.as_ref())?;

        file.try_lock()?; // prevent multiple processes from operating on the same file

        if file.metadata()?.len() > 0 {
            if matches!(open_option, OpenOption::JustCreate(_)) {
                bail!("file is not empty, failed to just create")
            }

            return Ok(Self {
                path: path.as_ref().to_path_buf(),
                file,
            });
        }

        let create_options = match open_option {
            OpenOption::JustOpen => {
                bail!("file is empty or not found, failed to just open, must initialize")
            }
            OpenOption::JustCreate(create_options) => create_options,
            OpenOrCreate(create_options) => create_options,
        };

        let init_path = init_path(path.as_ref())?;
        if let Err(e) = fs::remove_file(&init_path) {
            if e.kind() != io::ErrorKind::NotFound {
                return Err(anyhow!(e));
            }
        }

        let mut init_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&init_path)?;

        init_file.try_lock()?;

        {
            let page_size = choose_page_size(&file)?;

            for lidx in 0..2 {
                for ridx in 0..create_options.replicas as PgIdx {
                    let idx = logical_to_physical_intern(
                        lidx,
                        ridx,
                        create_options.replicas as PgIdx,
                        create_options.stripe,
                    );

                    let mut buf = vec![0u8; page_size as usize].into_boxed_slice();
                    from_bytes_mut::<Meta>(&mut buf).init(
                        page_size,
                        create_options.replicas,
                        create_options.stripe,
                    );
                    update_checksum(&mut buf);
                    init_file.seek(SeekFrom::Start(idx * page_size))?;
                    init_file.write_all(&buf)?;
                }
            }
        }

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

    pub(crate) fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        let mut file = OpenOptions::new().read(true).open(&self.path)?;

        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(buf)?;

        Ok(())
    }

    pub(crate) fn probe_metadata(&self) -> Result<ProbeMetadata> {
        // let mut file = OpenOptions::new().read(true).open(&self.path)?;

        // let offset = in_pg_size_of::<MagicTypeDisk>() + in_pg_size_of::<FmtVerDisk>();
        // let end = offset
        //     + in_pg_size_of::<InPgIdxDisk>()
        //     + in_pg_size_of::<u8>()
        //     + in_pg_size_of::<PgIdxDisk>();

        // if self.file.metadata()?.len() < end {
        //     bail!("File is too small to contain metadata needed for opening")
        // }

        // let mut page_size_raw = InPgIdxDisk::new(0);
        // let mut replicas_raw = 0u8;
        // let mut stripe_raw = PgIdxDisk::new(0);
        // file.seek(SeekFrom::Start(offset))?;
        // file.read_exact(page_size_raw.as_mut_slice())?;
        // file.seek(SeekFrom::Current(in_pg_size_of::<InPgIdxDisk>() as i64))?;
        // file.read_exact(slice::from_mut(&mut replicas_raw))?;
        // file.seek(SeekFrom::Current(in_pg_size_of::<u8>() as i64))?;
        // file.read_exact(stripe_raw.as_mut_slice())?;

        // let page_size = page_size_raw.get();
        // let replicas = Replicas::try_from(replicas_raw)?;
        // let stripe = stripe_raw.get();

        // if page_size < MIN_PAGE_SIZE || page_size % MIN_PAGE_SIZE != 0 || page_size > MAX_PAGE_SIZE
        // {
        //     bail!("Invalid page size in metadata");
        // }

        let mut buf = vec![0u8; MIN_PAGE_SIZE as usize].into_boxed_slice();
        self.read_at(0, &mut buf)?;
        let meta = from_bytes::<Meta>(&buf);

        Ok(ProbeMetadata {
            page_size: meta.pg_size.get(),
            replicas: Replicas::try_from(meta.replicas)?,
            stripe: meta.stripe.get(),
        })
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
