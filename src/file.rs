use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow, bail};
use bon::Builder;

use crate::{
    file::OpenOption::OpenOrCreate,
    meta::Meta,
    replicate::{Replicas, logical_to_physical_intern},
    uint::{InPgIdx, PgIdx},
    uring::{MAX_PAGE_SIZE, MIN_PAGE_SIZE},
    util::{choose_page_size, from_bytes, from_bytes_mut, update_checksum},
};

#[derive(Debug)]
pub(crate) struct DbFile {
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
    pub(crate) fn open<P: AsRef<Path>>(path: P, open_option: OpenOption) -> Result<Self> {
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

        let (init_path, mut init_file) = create_hidden_init_file(&path)?;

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
        sync_parent_dir(&path)?;

        Ok(Self {
            path: path.as_ref().to_path_buf(),
            file: init_file,
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    pub(crate) fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;

            self.file.read_exact_at(buf, offset)?;
        }

        #[cfg(not(unix))]
        {
            let mut file = OpenOptions::new().read(true).open(&self.path)?;

            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(buf)?;
        }

        Ok(())
    }

    pub(crate) fn probe_metadata(&self) -> Result<ProbeMetadata> {
        // TODO: in case of issue with first block we could iterate over possible page sizes in an attempt to checksum validate the second page, then use data from there

        let mut buf = vec![0u8; MIN_PAGE_SIZE as usize].into_boxed_slice();
        self.read_at(0, &mut buf)?;
        let meta = from_bytes::<Meta>(&buf);

        let page_size = meta.pg_size.get();

        if page_size < MIN_PAGE_SIZE || page_size > MAX_PAGE_SIZE || page_size % MIN_PAGE_SIZE != 0
        {
            bail!("probe found invalid page size")
        }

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

pub(crate) fn sync_parent_dir<P: AsRef<Path>>(path: P) -> io::Result<()> {
    let parent = path
        .as_ref()
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));

    sync_dir(parent)
}

pub(crate) fn sync_dir<P: AsRef<Path>>(dir: P) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(dir)?.sync_all()
    }

    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;

        std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(dir)?
            .sync_all()
    }

    #[cfg(not(any(unix, windows)))]
    {
        eprintln!("directory sync not supported on this platform");
        let _ = dir;
        Ok(())
    }
}

pub(crate) fn create_hidden_init_file<P: AsRef<Path>>(path: P) -> Result<(PathBuf, File)> {
    let name = path
        .as_ref()
        .file_name()
        .ok_or_else(|| anyhow!("database path must point to file"))?;
    let mut new_name = OsString::from(".");
    new_name.push(name);
    new_name.push(".init_");

    let start = Instant::now();
    let mut i = 0;
    loop {
        new_name.push(format!("{}", i));
        let open_path = path.as_ref().with_file_name(&new_name);
        if let Ok(file) = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&open_path)
        {
            if file.try_lock().is_ok() {
                return Ok((open_path, file));
            }
        }

        if Instant::now().duration_since(start) >= Duration::from_millis(500) {
            bail!("timed out trying to create temp file")
        }

        i += 1;
    }
}

#[coverage(off)]
#[cfg(test)]
mod tests {
    use anyhow::Result;

    fn test() -> Result<()> {
        Ok(())
    }
}
