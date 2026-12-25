use std::{cell::RefCell, fs::File, io, marker::PhantomData, path::{Component,Path,PathBuf}, rc::Rc};
#[cfg(unix)]
use std::os::{fd::{AsRawFd,FromRawFd},unix::ffi::OsStrExt};
use ox_native::MetadataExt;

#[cfg(windows)]
fn open_directory(path: &Path, flags: i32) -> io::Result<File> {
    use ox_native::OpenOptionsExt;
    let file = std::fs::OpenOptions::new().read(true).custom_flags(ox_native::O_DIRECTORY | flags).open(path)?;
    let metadata = file.metadata()?;
    if metadata.is_dir() { Ok(file) } else { Err(io::ErrorKind::NotADirectory.into()) }
}

#[cfg(unix)]
fn open_directory(parent: libc::c_int, name: &std::ffi::CStr, flags: libc::c_int) -> io::Result<File> {
    loop {
        let fd = unsafe { libc::openat(parent, name.as_ptr(), flags) };
        if fd >= 0 {
            return Ok(unsafe { File::from_raw_fd(fd) });
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

#[derive(Clone,Debug,PartialEq,Eq,serde::Serialize,serde::Deserialize)]
pub(crate) struct Identity {pub device:u64,pub inode:u64}
impl Identity {
    fn from_file(file:&File)->io::Result<Self>{let m=ox_native::file_metadata(file)?;Ok(Self{device:m.dev(),inode:m.ino()})}
    pub(crate) fn capture(path:&Path)->io::Result<Self>{Self::from_file(&Directory::open(path.to_path_buf())?.file)}
    pub(crate) fn capture_child(parent:&Path,expected:&Self,child:&Path)->io::Result<Self> {
        let relative=child.strip_prefix(parent).map_err(|_|io::Error::other("child outside admitted root"))?;
        let mut directory=Directory::open(parent.to_path_buf())?;
        #[cfg(windows)]
        let mut current=directory.path.clone();
        if Self::from_file(&directory.file)?!=*expected {return Err(io::Error::other("admitted parent directory replaced"));}
        for part in relative.components() {
            let Component::Normal(name)=part else {return Err(io::Error::other("non-canonical child directory"));};
            #[cfg(windows)]
            {
                current.push(name);
                directory.file=open_directory(&current,ox_native::O_NOFOLLOW)?;
            }
            #[cfg(unix)]
            {
            let name=std::ffi::CString::new(name.as_bytes()).map_err(|_|io::Error::other("NUL in child cwd"))?;
            let flags=libc::O_RDONLY|libc::O_DIRECTORY|libc::O_CLOEXEC|libc::O_NOFOLLOW|libc::O_NONBLOCK;
            directory.file=open_directory(directory.file.as_raw_fd(),&name,flags)?;
            }
        }
        Self::from_file(&directory.file)
    }
}
pub(crate) struct Directory {path:PathBuf,file:File}
impl Directory {
    pub(crate) fn capture(path:PathBuf)->io::Result<(Self,Identity)> {
        let directory=Self::open(path)?;
        let identity=Identity::from_file(&directory.file)?;
        Ok((directory,identity))
    }
    #[cfg(windows)]
    fn open(path:PathBuf)->io::Result<Self>{
        if !path.is_absolute(){return Err(io::Error::other("execution cwd must be absolute"));}
        let file=open_directory(&path,0)?;
        Ok(Self{path,file})
    }
    #[cfg(unix)]
    fn open(path:PathBuf)->io::Result<Self>{
        if !path.is_absolute(){return Err(io::Error::other("execution cwd must be absolute"));}
        let flags=libc::O_RDONLY|libc::O_DIRECTORY|libc::O_CLOEXEC|libc::O_NONBLOCK;
        let mut file=open_directory(libc::AT_FDCWD,c"/",flags)?;
        for component in path.components(){match component {
            Component::RootDir|Component::CurDir=>{},
            Component::Normal(name)=>{
                let name=std::ffi::CString::new(name.as_bytes()).map_err(|_|io::Error::other("NUL in cwd"))?;
                file=open_directory(file.as_raw_fd(),&name,flags)?;
            }
            _=>return Err(io::Error::other("non-canonical execution cwd")),
        }}
        Ok(Self{path,file})
    }
}
thread_local! { static CWD: RefCell<Option<Directory>> = const { RefCell::new(None) }; }
pub fn current_dir() -> io::Result<PathBuf> {
    CWD.with(|slot|slot.borrow().as_ref().map(|d|d.path.clone())).map(Ok).unwrap_or_else(std::env::current_dir)
}
pub fn current_directory()->io::Result<(PathBuf,File)>{
    CWD.with(|slot|{
        let slot=slot.borrow();
        if let Some(directory)=slot.as_ref(){return Ok((directory.path.clone(),directory.file.try_clone()?));}
        let directory=Directory::open(ox_native::canonicalize(std::env::current_dir()?)?)?;
        Ok((directory.path,directory.file))
    })
}
pub struct CwdScope { previous:Option<Directory>, _thread:PhantomData<Rc<()>> }
impl CwdScope {
    pub(crate) fn enter_admitted(path:&Path)->io::Result<Self> {
        let directory=Directory::open(path.to_path_buf())?;
        Ok(Self::enter_directory(directory))
    }
    pub(crate) fn enter_directory(directory:Directory)->Self {
        Self {previous:CWD.with(|slot|slot.replace(Some(directory))),_thread:PhantomData}
    }
    pub(crate) fn here(path:PathBuf)->io::Result<Self> {
        #[cfg(windows)]
        let file=open_directory(&path,0)?;
        #[cfg(unix)]
        let file=open_directory(libc::AT_FDCWD,c".",libc::O_RDONLY|libc::O_DIRECTORY|libc::O_CLOEXEC|libc::O_NONBLOCK)?;
        Ok(Self::enter_directory(Directory{path,file}))
    }
    pub fn enter(path:impl AsRef<Path>) -> io::Result<Self> {
        let path=path.as_ref();
        if path.as_os_str().is_empty() { return Err(io::Error::other("empty execution cwd")); }
        let path=ox_native::canonicalize(if path.is_absolute() { path.to_path_buf() } else { current_dir()?.join(path) })?;
        let directory=Directory::open(path)?;
        Ok(Self { previous:CWD.with(|slot|slot.replace(Some(directory))),_thread:PhantomData })
    }
}
impl Drop for CwdScope {
    fn drop(&mut self) { CWD.with(|slot|slot.replace(self.previous.take())); }
}

