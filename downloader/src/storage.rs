use crate::torrent::Torrent;
use anyhow::{Context, anyhow};
use std::collections::HashMap;
use std::fs::File;
use std::io::IoSlice;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};

/// The open file handles of every torrent's storage and recheck, the least recently used
/// closed first. One budget for the whole process rather than one per torrent: what runs out
/// is the process's descriptors, which peer sockets need too, and a torrent of tens of
/// thousands of files would take them all if it kept every file open (Linux's soft limit is
/// often 1024, the hard one 4096).
///
/// A handle in the pool is found under a read lock, so the disk threads don't queue on each
/// other for it; the write lock is only for opening and closing.
pub struct FilePool {
    open: RwLock<HashMap<(u64, usize), Entry>>,
    capacity: usize,
    /// counts opens: an entry's `used` is the count when it was last used, its age
    clock: AtomicU64,
    next_owner: AtomicU64,
}

struct Entry {
    file: Arc<File>,
    used: AtomicU64,
}

/// A quarter of the descriptor limit (which `Session::new` raises to the hard one), at least
/// 32; the rest is for sockets. Where the limit is generous (macOS allows 122880), that keeps
/// every file of even a many-thousand-file torrent open, since an open per access is what
/// makes a pool slow.
static POOL: LazyLock<Arc<FilePool>> = LazyLock::new(|| {
    let limit = rlimit::getrlimit(rlimit::Resource::NOFILE).map_or(1024, |(soft, _)| soft);
    Arc::new(FilePool::new((limit / 4).clamp(32, 1 << 16) as usize))
});

impl FilePool {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "a pool holds a file");
        FilePool {
            open: RwLock::new(HashMap::with_capacity(capacity)),
            capacity,
            clock: AtomicU64::new(0),
            next_owner: AtomicU64::new(0),
        }
    }

    pub fn global() -> Arc<FilePool> {
        POOL.clone()
    }

    fn get(&self, key: (u64, usize)) -> Option<Arc<File>> {
        let open = self.open.read().unwrap();
        let entry = open.get(&key)?;
        entry.used.store(self.clock.load(Ordering::Relaxed), Ordering::Relaxed);
        Some(entry.file.clone())
    }

    /// Adds a handle just opened. A full pool first closes its least recently used sixteenth,
    /// so the scan for them is rare.
    fn insert(&self, key: (u64, usize), file: Arc<File>) {
        let mut closed = vec![];
        let mut open = self.open.write().unwrap();
        if open.len() >= self.capacity && !open.contains_key(&key) {
            let mut ages: Vec<(u64, (u64, usize))> = open
                .iter()
                .map(|(&key, entry)| (entry.used.load(Ordering::Relaxed), key))
                .collect();
            let n = (self.capacity / 16).max(1);
            ages.select_nth_unstable(n - 1);
            closed.extend(ages[..n].iter().filter_map(|(_, key)| open.remove(key)));
        }
        let used = AtomicU64::new(self.clock.fetch_add(1, Ordering::Relaxed) + 1);
        open.insert(key, Entry { file, used });
        drop(open);
        // closed outside the lock; one still in use closes once that use is done
        drop(closed);
    }

    #[cfg(test)]
    pub fn open_files(&self) -> usize {
        self.open.read().unwrap().len()
    }
}

/// One torrent's files under its download root, opened from the pool as they're used.
/// Padding and symlinks have no bytes on disk: they're never opened.
pub struct PooledFiles {
    pool: Arc<FilePool>,
    owner: u64,
    root: PathBuf,
    write: bool,
}

impl PooledFiles {
    pub fn new(pool: Arc<FilePool>, root: &Path, write: bool) -> Self {
        let owner = pool.next_owner.fetch_add(1, Ordering::Relaxed);
        PooledFiles {
            pool,
            owner,
            root: root.to_path_buf(),
            write,
        }
    }

    /// The handle of `torrent`'s file `index`, opened if the pool doesn't hold it; `None` for
    /// one without bytes on disk.
    pub fn get(&self, torrent: &Torrent, index: usize) -> anyhow::Result<Option<Arc<File>>> {
        let entry = &torrent.files[index];
        if entry.attr.virtual_file() {
            return Ok(None);
        }
        let key = (self.owner, index);
        if let Some(file) = self.pool.get(key) {
            return Ok(Some(file));
        }
        let path = self.root.join(&entry.path);
        let file = File::options()
            .read(true)
            .write(self.write)
            .open(&path)
            .with_context(|| format!("opening {}", path.display()))?;
        let file = Arc::new(file);
        self.pool.insert(key, file.clone());
        Ok(Some(file))
    }
}

impl Drop for PooledFiles {
    fn drop(&mut self) {
        let mut open = self.pool.open.write().unwrap();
        open.retain(|&(owner, _), _| owner != self.owner);
    }
}

/// Reads and writes a torrent's pieces across its files.
pub struct TorrentStorage {
    torrent: Arc<Torrent>,
    files: PooledFiles,
}

impl std::fmt::Debug for TorrentStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TorrentStorage")
            .field("torrent", &self.torrent.name)
            .field("root", &self.files.root)
            .finish()
    }
}

impl TorrentStorage {
    /// Storage for files already laid down under `root`, out of the process's pool of handles.
    pub fn new(torrent: Arc<Torrent>, root: &Path) -> TorrentStorage {
        Self::with_pool(torrent, root, FilePool::global())
    }

    pub fn with_pool(torrent: Arc<Torrent>, root: &Path, pool: Arc<FilePool>) -> TorrentStorage {
        TorrentStorage {
            torrent,
            files: PooledFiles::new(pool, root, true),
        }
    }

    /// The byte range of `piece` in the conceptual single file all the torrent's files form.
    fn piece_range(&self, piece: u32) -> anyhow::Result<Range<u64>> {
        let piece_size = self
            .torrent
            .nth_piece_size(piece)
            .ok_or_else(|| anyhow!("piece index out of range"))?;
        let start = piece as u64 * self.torrent.piece_size as u64;
        Ok(start..start + piece_size as u64)
    }

    /// Writes a whole piece; `data` must be exactly the piece's size.
    #[cfg(test)]
    pub fn write_piece(&self, piece: u32, data: &[u8]) -> anyhow::Result<()> {
        let range = self.piece_range(piece)?;
        if data.len() as u64 != range.end - range.start {
            anyhow::bail!(
                "{} bytes for piece {piece}, which is {}",
                data.len(),
                range.end - range.start
            );
        }
        self.write_at(piece, 0, &[data])
    }

    /// Writes `parts`, one after another, from `begin` bytes into `piece`: one vectored write
    /// per file they lie in, with nothing copied together first. They mustn't run past the
    /// piece's end.
    pub fn write_at<B: AsRef<[u8]>>(&self, piece: u32, begin: u32, parts: &[B]) -> anyhow::Result<()> {
        let piece_range = self.piece_range(piece)?;
        let len: u64 = parts.iter().map(|part| part.as_ref().len() as u64).sum();
        let start = piece_range.start + begin as u64;
        if start + len > piece_range.end {
            anyhow::bail!("{len} bytes at {begin} run past the end of piece {piece}");
        }
        let mut parts = parts.iter().map(AsRef::as_ref);
        // what's left to write of the part the last file ended in
        let mut part: &[u8] = &[];
        for (file, within) in self.torrent.file_segments(start..start + len) {
            let mut left = (within.end - within.start) as usize;
            let mut slices = vec![];
            while left > 0 {
                if part.is_empty() {
                    part = parts.next().expect("the parts are as long as the range");
                    continue;
                }
                let (now, rest) = part.split_at(part.len().min(left));
                slices.push(IoSlice::new(now));
                left -= now.len();
                part = rest;
            }
            if let Some(file) = self.files.get(&self.torrent, file)? {
                write_all_vectored_at(&file, &mut slices, within.start)?;
            }
        }
        Ok(())
    }

    pub fn read_piece(&self, piece: u32) -> anyhow::Result<Box<[u8]>> {
        self.read_range(self.piece_range(piece)?)
    }

    /// One block of a piece, as a peer would request it: `begin` and `length` are relative to
    /// the piece. Reads only those bytes. A request reaching past the end of the piece is an
    /// error rather than being clamped -- BEP 3 has no notion of a short block on the wire.
    #[cfg(test)]
    pub fn read_block(&self, piece: u32, begin: u32, length: u32) -> anyhow::Result<Box<[u8]>> {
        self.read_range(self.block_range(piece, begin, length)?)
    }

    /// Where in the torrent the block lies.
    pub fn block_range(&self, piece: u32, begin: u32, length: u32) -> anyhow::Result<Range<u64>> {
        let piece_range = self.piece_range(piece)?;
        let start = piece_range.start + begin as u64;
        let end = start + length as u64;
        if end > piece_range.end {
            anyhow::bail!("block {begin}+{length} runs past the end of piece {piece}");
        }
        Ok(start..end)
    }

    /// The bytes of `range` of the torrent, which mustn't run past its end.
    pub fn read_range(&self, range: Range<u64>) -> anyhow::Result<Box<[u8]>> {
        let mut buf = Vec::with_capacity((range.end - range.start) as usize);
        for (file, within) in self.torrent.file_segments(range) {
            let end = buf.len() + (within.end - within.start) as usize;
            let Some(file) = self.files.get(&self.torrent, file)? else {
                buf.resize(end, 0);
                continue;
            };
            while buf.len() < end {
                let at = within.end - (end - buf.len()) as u64;
                match rustix::io::pread(&*file, rustix::buffer::spare_capacity(&mut buf), at) {
                    Ok(0) => anyhow::bail!(
                        "the file ends before {} bytes at {}",
                        within.end - within.start,
                        within.start
                    ),
                    Ok(_) => {}
                    Err(rustix::io::Errno::INTR) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            // a file longer than the torrent has it gave more than was asked of it
            buf.truncate(end);
        }
        Ok(buf.into_boxed_slice())
    }

    /// Fills `buf` from `start` in the torrent; what no file on disk holds (padding) is zeros.
    fn read_into(&self, start: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let mut at = 0;
        for (file, within) in self.torrent.file_segments(start..start + buf.len() as u64) {
            let part = &mut buf[at..at + (within.end - within.start) as usize];
            match self.files.get(&self.torrent, file)? {
                Some(file) => file.read_exact_at(part, within.start)?,
                None => part.fill(0),
            }
            at += part.len();
        }
        Ok(())
    }

    /// Whether `piece` as it is on disk matches its hashes (`Torrent::valid_piece`), read a
    /// `CHECK_CHUNK` at a time: checking a piece takes that much memory, not the piece's size.
    pub fn check_piece(&self, piece: u32) -> anyhow::Result<bool> {
        let range = self.piece_range(piece)?;
        let mut check = self.torrent.check(piece);
        let mut buf = vec![0u8; ((range.end - range.start) as usize).min(CHECK_CHUNK)];
        let mut at = range.start;
        while at < range.end {
            let chunk = &mut buf[..((range.end - at) as usize).min(CHECK_CHUNK)];
            self.read_into(at, chunk)?;
            chunk.chunks(crate::merkle::BLOCK).for_each(|block| check.feed(block));
            at += chunk.len() as u64;
        }
        Ok(check.finish())
    }
}

/// How much of a piece `check_piece` reads at once: a whole number of 16 KiB blocks.
const CHECK_CHUNK: usize = 1024 * 1024;

/// Buffers in one vectored write: systems take 1024 (`IOV_MAX`), and a piece of 32 MiB is
/// 2048 blocks.
const MAX_VECTORED: usize = 512;

/// `write_all_at` for a list of buffers: `pwritev` until all of them are written.
fn write_all_vectored_at(file: &File, mut parts: &mut [IoSlice<'_>], mut offset: u64) -> std::io::Result<()> {
    while !parts.is_empty() {
        match rustix::io::pwritev(file, &parts[..parts.len().min(MAX_VECTORED)], offset) {
            Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
            Ok(written) => {
                offset += written as u64;
                IoSlice::advance_slices(&mut parts, written);
            }
            Err(rustix::io::Errno::INTR) => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// How `relocate` got a torrent's data to its new folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Relocated {
    /// there was nothing on disk to move, or it was there already
    Nothing,
    /// renamed, on the same volume: nothing is left behind
    Renamed,
    /// copied across volumes; the original is still there, for `remove_data` once the torrent
    /// points at the copy
    Copied,
}

/// Renames what is at `from` on disk, a file or a folder, to `to` (both relative to `root`),
/// for a torrent whose files were renamed that way (`Torrent::rename`). Nothing there yet is
/// nothing to do: a file that hasn't been created will be, under its new name. Something at
/// `to` already is refused, since a rename would replace it without a word. Blocking.
pub fn rename(root: &Path, from: &Path, to: &Path) -> std::io::Result<()> {
    use crate::torrent::disk_key;
    let (was, will_be) = (root.join(from), root.join(to));
    if was.symlink_metadata().is_err() {
        return Ok(());
    }
    // a name that differs only in what the disk doesn't tell apart is the entry itself
    if disk_key(from) != disk_key(to) && will_be.symlink_metadata().is_ok() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!("{} is there already", will_be.display()),
        ));
    }
    std::fs::rename(was, will_be)
}

/// The folders `relocate` copies into as though they were on another volume, which a test
/// can't otherwise arrange.
#[cfg(test)]
pub(crate) static COPIED_INTO: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

/// Puts `torrent`'s data (`from/<top level>`, a file or a folder and everything in it) at
/// `to/<top level>`. Renamed where it can be; across volumes it's copied, every file flushed
/// to disk, and the original kept. A copy that fails or is `cancelled` part-way is deleted
/// again, so either the copy is whole or there's none and the original is as it was.
/// `progress` hears the bytes copied so far and the total. Blocking.
pub fn relocate(
    torrent: &Torrent,
    from: &Path,
    to: &Path,
    cancelled: &std::sync::atomic::AtomicBool,
    progress: impl Fn(u64, u64),
) -> anyhow::Result<Relocated> {
    let item = torrent.top_level();
    let (source, target) = (from.join(&item), to.join(&item));
    if source.symlink_metadata().is_err() {
        return Ok(Relocated::Nothing);
    }
    let to_real = to
        .canonicalize()
        .with_context(|| format!("couldn't find the folder {}", to.display()))?;
    let from_real = from.canonicalize()?;
    if from_real == to_real {
        return Ok(Relocated::Nothing);
    }
    if to_real.starts_with(source.canonicalize()?) {
        anyhow::bail!("{} is inside the torrent's own folder", to.display());
    }
    if target.symlink_metadata().is_ok() {
        anyhow::bail!("{} already has something named {}", to.display(), item.display());
    }
    #[cfg(test)]
    let across = COPIED_INTO.lock().unwrap().iter().any(|dir| dir == to);
    #[cfg(not(test))]
    let across = false;
    if !across {
        match std::fs::rename(&source, &target) {
            Ok(()) => {
                sync_dir(to);
                sync_dir(from);
                return Ok(Relocated::Renamed);
            }
            Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {}
            Err(e) => return Err(e).with_context(|| format!("couldn't move it into {}", to.display())),
        }
    }
    let total = tree_size(&source)?;
    let mut copied = 0;
    let copy = copy_tree(&source, &target, &mut |n| {
        if cancelled.load(Ordering::Relaxed) {
            anyhow::bail!("the move was called off");
        }
        copied += n;
        progress(copied, total);
        Ok(())
    });
    if let Err(e) = copy {
        if let Err(cleanup) = remove_data(&target) {
            tracing::warn!("couldn't delete the partial copy at {}: {cleanup}", target.display());
        }
        return Err(e.context(format!("couldn't copy it to {}", to.display())));
    }
    sync_dir(to);
    Ok(Relocated::Copied)
}

/// Deletes a file, or a folder and everything in it. Blocking.
pub fn remove_data(path: &Path) -> std::io::Result<()> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(path),
        Ok(_) => std::fs::remove_file(path),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Best effort: a rename or a new entry survives a power loss once its directory is synced.
fn sync_dir(dir: &Path) {
    if let Ok(dir) = File::open(dir) {
        let _ = dir.sync_all();
    }
}

fn tree_size(path: &Path) -> anyhow::Result<u64> {
    let meta = path.symlink_metadata()?;
    if !meta.is_dir() {
        return Ok(if meta.is_file() { meta.len() } else { 0 });
    }
    let mut total = 0;
    for entry in std::fs::read_dir(path)? {
        total += tree_size(&entry?.path())?;
    }
    Ok(total)
}

/// Copies a file, a symlink, or a folder and everything in it, to `target`, which mustn't
/// exist. `copied` hears each stretch of bytes written and can stop the copy by failing.
fn copy_tree(source: &Path, target: &Path, copied: &mut dyn FnMut(u64) -> anyhow::Result<()>) -> anyhow::Result<()> {
    let meta = source.symlink_metadata()?;
    if meta.is_symlink() {
        std::os::unix::fs::symlink(std::fs::read_link(source)?, target)?;
    } else if meta.is_dir() {
        std::fs::create_dir(target).with_context(|| format!("making {}", target.display()))?;
        for entry in std::fs::read_dir(source)? {
            let entry = entry?;
            copy_tree(&entry.path(), &target.join(entry.file_name()), copied)?;
        }
        std::fs::set_permissions(target, meta.permissions())?;
        sync_dir(target);
    } else {
        copy_file(source, target, meta.len(), copied).with_context(|| format!("copying {}", source.display()))?;
        std::fs::set_permissions(target, meta.permissions())?;
    }
    Ok(())
}

/// Copies a file in chunks, so a big one reports as it goes. A chunk of zeros is skipped
/// rather than written: a download that's partway is mostly a sparse file, and the copy
/// stays as sparse.
fn copy_file(
    source: &Path,
    target: &Path,
    len: u64,
    copied: &mut dyn FnMut(u64) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    const CHUNK: usize = 1 << 20;
    let from = File::open(source)?;
    let to = File::options().write(true).create_new(true).open(target)?;
    let mut buf = vec![0u8; CHUNK];
    let mut at = 0u64;
    while at < len {
        let n = ((len - at) as usize).min(CHUNK);
        from.read_exact_at(&mut buf[..n], at)?;
        if buf[..n].iter().any(|&b| b != 0) {
            to.write_all_at(&buf[..n], at)?;
        }
        at += n as u64;
        copied(n as u64)?;
    }
    to.set_len(len)?;
    to.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::metadata::build_torrent_file;
    use crate::torrent::parse_torrent;
    use rayon::prelude::*;

    /// A three-file torrent (sizes 10, 25, 15 = 50 bytes, 16-byte pieces) whose files hold
    /// the bytes 0..50 in order, so any range read must come back as that arithmetic sequence.
    fn storage(name: &str) -> TorrentStorage {
        storage_in(name, FilePool::global())
    }

    fn storage_in(name: &str, pool: Arc<FilePool>) -> TorrentStorage {
        let sizes = [10usize, 25, 15];
        let total: usize = sizes.iter().sum();
        let content: Vec<u8> = (0..total as u8).collect();
        let pieces: Vec<u8> = content
            .chunks(16)
            .flat_map(|c| <sha1::Sha1 as sha1::Digest>::digest(c).to_vec())
            .collect();

        let mut info = b"d5:filesl".to_vec();
        for (i, size) in sizes.iter().enumerate() {
            info.extend_from_slice(
                format!("d6:lengthi{size}e4:pathl{}:f{i}.binee", format!("f{i}.bin").len()).as_bytes(),
            );
        }
        info.extend_from_slice(format!("e4:name7:storage12:piece lengthi16e6:pieces{}:", pieces.len()).as_bytes());
        info.extend_from_slice(&pieces);
        info.push(b'e');
        let mut torrent = parse_torrent(&build_torrent_file(&info, &["wss://unused.test".to_string()])).unwrap();

        let dir = std::env::temp_dir().join(format!("downloader-storage-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut offset = 0;
        for (i, crate::TorrentFile { len: size, path, .. }) in torrent.files.iter_mut().enumerate() {
            *path = dir.join(format!("f{i}.bin"));
            std::fs::write(&*path, &content[offset..offset + *size as usize]).unwrap();
            offset += *size as usize;
        }
        TorrentStorage::with_pool(Arc::new(torrent), Path::new(""), pool)
    }

    /// A pool of two handles serves a torrent of three files, closing the least recently
    /// used, and closes the torrent's handles when its storage goes.
    #[test]
    fn keeps_no_more_files_open_than_the_pool_holds() {
        let pool = Arc::new(FilePool::new(2));
        let storage = storage_in("pool", pool.clone());
        let other = storage_in("pool-other", pool.clone());
        for _ in 0..2 {
            for piece in 0..4 {
                let start = piece * 16;
                let expected: Vec<u8> = (start..(start + 16).min(50)).collect();
                assert_eq!(&*storage.read_piece(piece as u32).unwrap(), &expected[..]);
                assert!(pool.open_files() <= 2);
            }
        }
        storage.write_piece(0, &[1; 16]).unwrap();
        assert_eq!(&*other.read_block(0, 0, 2).unwrap(), &[0, 1]);
        assert_eq!(&*storage.read_block(0, 0, 2).unwrap(), &[1, 1]);
        assert_eq!(pool.open_files(), 2);
        drop(storage);
        assert_eq!(pool.open_files(), 1, "only the other torrent's file is left open");
    }

    #[test]
    fn reads_blocks_across_file_boundaries() {
        let storage = storage("blocks");
        // piece 0 is bytes 0..16: 10 from the first file, 6 from the second
        assert_eq!(
            &*storage.read_block(0, 0, 16).unwrap(),
            &(0..16).collect::<Vec<u8>>()[..]
        );
        assert_eq!(&*storage.read_block(0, 8, 4).unwrap(), &[8, 9, 10, 11]);
        // piece 2 is bytes 32..48, entirely inside the second file until 35, then the third
        assert_eq!(&*storage.read_block(2, 2, 4).unwrap(), &[34, 35, 36, 37]);
        // the last piece is 2 bytes
        assert_eq!(&*storage.read_block(3, 0, 2).unwrap(), &[48, 49]);
        assert_eq!(&*storage.read_piece(3).unwrap(), &[48, 49]);
    }

    /// A file on disk that isn't the length the torrent has it: longer, a read takes none of
    /// what's past its end as the next file's bytes; shorter, the read fails.
    #[test]
    fn reads_no_more_of_a_file_than_the_torrent_has_of_it() {
        let storage = storage("lengths");
        let first = storage.torrent.files[0].path.clone();
        let mut longer = std::fs::read(&first).unwrap();
        longer.extend([0xEE; 40]);
        std::fs::write(&first, &longer).unwrap();
        assert_eq!(
            &*storage.read_block(0, 0, 16).unwrap(),
            &(0..16).collect::<Vec<u8>>()[..]
        );

        std::fs::write(&first, &longer[..4]).unwrap();
        assert!(storage.read_block(0, 0, 16).is_err());
        assert_eq!(&*storage.read_block(1, 0, 4).unwrap(), &[16, 17, 18, 19]);
    }

    #[test]
    fn rejects_blocks_past_the_end_of_a_piece() {
        let storage = storage("bounds");
        assert!(storage.read_block(0, 8, 9).is_err());
        assert!(storage.read_block(3, 0, 3).is_err(), "the last piece is only 2 bytes");
        assert!(storage.read_block(4, 0, 1).is_err(), "there is no piece 4");
        assert!(
            storage.write_piece(3, &[0; 3]).is_err(),
            "more than the last piece holds"
        );
        assert!(storage.write_piece(0, &[0; 15]).is_err(), "less than a whole piece");
        assert!(
            storage.read_block(0, 16, 0).is_ok(),
            "an empty block at the very end is in range"
        );
    }

    #[test]
    fn writes_pieces_past_4_gib() {
        const MIB: u64 = 1 << 20;
        let sizes = [MIB, 5 << 30, MIB];
        let mut info = b"d5:filesl".to_vec();
        for (i, size) in sizes.iter().enumerate() {
            info.extend_from_slice(format!("d6:lengthi{size}e4:pathl6:f{i}.binee").as_bytes());
        }
        info.extend_from_slice(format!("e4:name3:big12:piece lengthi{}e6:pieces{}:", 4 * MIB, 1281 * 20).as_bytes());
        info.extend_from_slice(&[0; 1281 * 20]);
        info.push(b'e');
        let mut torrent = parse_torrent(&build_torrent_file(&info, &[])).unwrap();

        let dir = std::env::temp_dir().join(format!("downloader-storage-big-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (i, crate::TorrentFile { len: size, path, .. }) in torrent.files.iter_mut().enumerate() {
            *path = dir.join(format!("f{i}.bin"));
            let file = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&*path)
                .unwrap();
            // sparse, so this costs no disk space
            file.set_len(*size).unwrap();
        }
        let last = dir.join("f2.bin");
        let storage = TorrentStorage::new(Arc::new(torrent), Path::new(""));

        // the last piece starts at 5 GiB: the final MiB of f1, then all of f2
        let piece: Vec<u8> = (0..2 * MIB).map(|i| (i / MIB) as u8 + 1).collect();
        storage.write_piece(1280, &piece).unwrap();
        assert_eq!(std::fs::read(&last).unwrap(), vec![2; MIB as usize]);
        assert_eq!(&*storage.read_block(1280, MIB as u32 - 1, 2).unwrap(), &[1, 2]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// BEP 47: `a` (10 bytes), 6 bytes of padding, `b` (10 bytes), 16-byte pieces. The
    /// padding has no file: it reads as zeros and writes go nowhere.
    #[test]
    fn padding_is_zeros_and_never_written() {
        let info = b"d5:filesld6:lengthi10e4:pathl1:aeed4:attr1:p6:lengthi6e4:pathl4:.pad1:6eed6:lengthi10e4:pathl1:beee4:name1:t12:piece lengthi16e6:pieces40:0123456789012345678901234567890123456789e";
        let mut torrent = parse_torrent(&build_torrent_file(info, &[])).unwrap();
        let dir = std::env::temp_dir().join(format!("downloader-storage-pad-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (i, crate::TorrentFile { len: size, path, .. }) in torrent.files.iter_mut().enumerate() {
            *path = dir.join(format!("f{i}"));
            if i == 1 {
                continue;
            }
            let file = File::options()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&*path)
                .unwrap();
            file.set_len(*size).unwrap();
        }
        let storage = TorrentStorage::new(Arc::new(torrent), Path::new(""));
        storage.write_piece(0, &[7; 16]).unwrap();
        storage.write_piece(1, &[9; 10]).unwrap();
        assert_eq!(std::fs::read(dir.join("f0")).unwrap(), [7; 10]);
        assert!(!dir.join("f1").exists());
        assert_eq!(std::fs::read(dir.join("f2")).unwrap(), [9; 10]);
        assert_eq!(&*storage.read_block(0, 8, 8).unwrap(), &[7, 7, 0, 0, 0, 0, 0, 0]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A torrent `data/` of files `f0.bin`, `f1.bin`, ... of `sizes`, written under
    /// `dir/from` with bytes that aren't all zero (so a copy can't pass by skipping them), and
    /// an empty `dir/to` to move them to.
    fn laid_down(dir: &Path, sizes: &[u64]) -> Torrent {
        let mut info = b"d5:filesl".to_vec();
        for (i, size) in sizes.iter().enumerate() {
            info.extend_from_slice(format!("d6:lengthi{size}e4:pathl6:f{i}.binee").as_bytes());
        }
        let total: u64 = sizes.iter().sum();
        let pieces = total.div_ceil(1 << 20) as usize;
        info.extend_from_slice(format!("e4:name4:data12:piece lengthi{}e6:pieces{}:", 1 << 20, pieces * 20).as_bytes());
        info.extend(std::iter::repeat_n(0, pieces * 20));
        info.push(b'e');
        let torrent = parse_torrent(&build_torrent_file(&info, &[])).unwrap();
        let _ = std::fs::remove_dir_all(dir);
        std::fs::create_dir_all(dir.join("from/data")).unwrap();
        std::fs::create_dir_all(dir.join("to")).unwrap();
        for (i, size) in sizes.iter().enumerate() {
            let bytes: Vec<u8> = (0..*size).map(|b| (b % 251) as u8 + i as u8).collect();
            std::fs::write(dir.join(format!("from/data/f{i}.bin")), bytes).unwrap();
        }
        torrent
    }

    fn scratch(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("downloader-storage-{name}-{}", std::process::id()))
    }

    #[test]
    fn relocating_on_one_volume_renames() {
        let dir = scratch("rename");
        let torrent = laid_down(&dir, &[10, 20]);
        let before = std::fs::read(dir.join("from/data/f1.bin")).unwrap();
        let moved = relocate(
            &torrent,
            &dir.join("from"),
            &dir.join("to"),
            &Default::default(),
            |_, _| {},
        );
        assert_eq!(moved.unwrap(), Relocated::Renamed);
        assert!(!dir.join("from/data").exists());
        assert_eq!(std::fs::read(dir.join("to/data/f1.bin")).unwrap(), before);

        assert_eq!(
            relocate(
                &torrent,
                &dir.join("to"),
                &dir.join("to"),
                &Default::default(),
                |_, _| {}
            )
            .unwrap(),
            Relocated::Nothing,
            "it's there already"
        );
        assert_eq!(
            relocate(
                &torrent,
                &dir.join("from"),
                &dir.join("to"),
                &Default::default(),
                |_, _| {}
            )
            .unwrap(),
            Relocated::Nothing,
            "there's nothing left where it was"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn relocating_refuses_to_overwrite_or_to_go_inside_itself() {
        let dir = scratch("refuse");
        let torrent = laid_down(&dir, &[10]);
        std::fs::create_dir_all(dir.join("to/data")).unwrap();
        let from = dir.join("from");
        let error = relocate(&torrent, &from, &dir.join("to"), &Default::default(), |_, _| {}).unwrap_err();
        assert!(
            format!("{error:#}").contains("already has something named data"),
            "{error:#}"
        );
        std::fs::create_dir_all(from.join("data/deeper")).unwrap();
        let error = relocate(
            &torrent,
            &from,
            &from.join("data/deeper"),
            &Default::default(),
            |_, _| {},
        )
        .unwrap_err();
        assert!(
            format!("{error:#}").contains("inside the torrent's own folder"),
            "{error:#}"
        );
        let error = relocate(&torrent, &from, &dir.join("nowhere"), &Default::default(), |_, _| {}).unwrap_err();
        assert!(format!("{error:#}").contains("couldn't find the folder"), "{error:#}");
        assert_eq!(
            std::fs::read(from.join("data/f0.bin")).unwrap().len(),
            10,
            "the original is untouched"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Across volumes the data is copied whole, holes and all, and the original is kept for
    /// the caller to delete once the torrent points at the copy.
    #[test]
    fn relocating_across_volumes_copies() {
        let dir = scratch("copy");
        let torrent = laid_down(&dir, &[3 << 20, 5]);
        let sparse = dir.join("from/data/f0.bin");
        let mut bytes = std::fs::read(&sparse).unwrap();
        bytes[1 << 20..2 << 20].fill(0);
        std::fs::write(&sparse, &bytes).unwrap();
        let to = dir.join("to");
        COPIED_INTO.lock().unwrap().push(to.clone());
        let heard = std::sync::Mutex::new(vec![]);
        let moved = relocate(&torrent, &dir.join("from"), &to, &Default::default(), |n, of| {
            heard.lock().unwrap().push((n, of))
        });
        assert_eq!(moved.unwrap(), Relocated::Copied);
        assert_eq!(std::fs::read(to.join("data/f0.bin")).unwrap(), bytes);
        assert_eq!(
            std::fs::read(to.join("data/f1.bin")).unwrap(),
            std::fs::read(dir.join("from/data/f1.bin")).unwrap()
        );
        let heard = heard.into_inner().unwrap();
        assert_eq!(heard.last(), Some(&((3 << 20) + 5, (3 << 20) + 5)));
        assert!(heard.len() >= 4, "a chunk at a time: {heard:?}");
        remove_data(&dir.join("from/data")).unwrap();
        assert!(!dir.join("from/data").exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A copy that stops part-way, called off or failing on a file it can't read, leaves no
    /// partial copy behind and the original as it was.
    #[test]
    fn a_copy_that_fails_part_way_is_undone() {
        let dir = scratch("copy-fails");
        let torrent = laid_down(&dir, &[3 << 20, 5]);
        let (from, to) = (dir.join("from"), dir.join("to"));
        COPIED_INTO.lock().unwrap().push(to.clone());
        let original = std::fs::read(from.join("data/f0.bin")).unwrap();

        let cancelled = std::sync::atomic::AtomicBool::new(false);
        let error = relocate(&torrent, &from, &to, &cancelled, |n, _| {
            if n >= 1 << 20 {
                cancelled.store(true, Ordering::Relaxed);
            }
        })
        .unwrap_err();
        assert!(format!("{error:#}").contains("called off"), "{error:#}");
        assert!(!to.join("data").exists(), "the partial copy is gone");
        assert_eq!(std::fs::read(from.join("data/f0.bin")).unwrap(), original);

        if !crate::test_support::file_modes_bind_us() {
            std::fs::remove_dir_all(dir).unwrap();
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let unreadable = from.join("data/f1.bin");
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o000)).unwrap();
        let failed = relocate(&torrent, &from, &to, &Default::default(), |_, _| {});
        std::fs::set_permissions(&unreadable, std::fs::Permissions::from_mode(0o644)).unwrap();
        let error = failed.unwrap_err();
        assert!(format!("{error:#}").contains("f1.bin"), "{error:#}");
        assert!(!to.join("data").exists(), "the partial copy is gone");
        assert_eq!(std::fs::read(from.join("data/f0.bin")).unwrap(), original);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// Throughput of a torrent of many small files and of one of a few big ones: every piece
    /// written in random order, and again, every 16 KiB block read in random order, then a
    /// recheck.
    /// `cargo test --release -p downloader --lib storage::test::throughput -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn throughput() {
        for (name, files, file_len, piece) in [
            ("many", 20_000usize, 20_000u64, 256 << 10),
            ("some", 800, 500_000, 256 << 10),
            ("few", 4, 256 << 20, 1 << 20),
        ] {
            let total = files as u64 * file_len;
            let pieces = total.div_ceil(piece);
            let mut info = b"d5:filesl".to_vec();
            for i in 0..files {
                let segment = format!("f{i}");
                info.extend_from_slice(format!("d6:lengthi{file_len}e4:pathl{}:{segment}ee", segment.len()).as_bytes());
            }
            let content: Vec<u8> = (0..piece).map(|i| (i * 7 % 251) as u8).collect();
            let hashes: Vec<u8> = (0..pieces)
                .flat_map(|p| {
                    let len = (total - p * piece).min(piece) as usize;
                    <sha1::Sha1 as sha1::Digest>::digest(&content[..len]).to_vec()
                })
                .collect();
            info.extend_from_slice(
                format!("e4:name5:bench12:piece lengthi{piece}e6:pieces{}:", hashes.len()).as_bytes(),
            );
            info.extend_from_slice(&hashes);
            info.push(b'e');
            let torrent = parse_torrent(&build_torrent_file(&info, &[])).unwrap();
            let dir = std::env::temp_dir().join(format!("downloader-storage-bench-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(dir.join("bench")).unwrap();
            for file in &torrent.files {
                File::create(dir.join(&file.path)).unwrap().set_len(file.len).unwrap();
            }
            let torrent = Arc::new(torrent);
            let storage = bench_storage(&torrent, &dir);

            let mut order: Vec<u32> = (0..pieces as u32).collect();
            rand::seq::SliceRandom::shuffle(&mut order[..], &mut rand::rng());
            let start = std::time::Instant::now();
            for &p in &order {
                let len = torrent.nth_piece_size(p).unwrap();
                storage.write_piece(p, &content[..len]).unwrap();
            }
            let write = start.elapsed();
            rand::seq::SliceRandom::shuffle(&mut order[..], &mut rand::rng());
            let start = std::time::Instant::now();
            for &p in &order {
                let len = torrent.nth_piece_size(p).unwrap();
                storage.write_piece(p, &content[..len]).unwrap();
            }
            let rewrite = start.elapsed();
            let mut blocks: Vec<(u32, u32)> = (0..pieces as u32)
                .flat_map(|p| {
                    let len = torrent.nth_piece_size(p).unwrap() as u32;
                    (0..len).step_by(16384).map(move |b| (p, b))
                })
                .collect();
            rand::seq::SliceRandom::shuffle(&mut blocks[..], &mut rand::rng());
            let start = std::time::Instant::now();
            blocks.par_iter().for_each(|&(p, b)| {
                let len = (torrent.nth_piece_size(p).unwrap() as u32 - b).min(16384);
                storage.read_block(p, b, len).unwrap();
            });
            let read = start.elapsed();
            let start = std::time::Instant::now();
            assert!(crate::check::check_files(&torrent, &dir, |_| {}).all());
            let check = start.elapsed();
            let mib = total as f64 / (1 << 20) as f64;
            println!(
                "{name}: {files} files, {mib:.0} MiB: write {:.0} MiB/s, again {:.0} MiB/s, read {:.0} MiB/s, recheck {:.0} MiB/s",
                mib / write.as_secs_f64(),
                mib / rewrite.as_secs_f64(),
                mib / read.as_secs_f64(),
                mib / check.as_secs_f64()
            );
            drop(storage);
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    fn bench_storage(torrent: &Arc<Torrent>, dir: &std::path::Path) -> TorrentStorage {
        TorrentStorage::new(torrent.clone(), dir)
    }

    /// Parts that end nowhere near the files' ends, starting part-way into a piece, land as
    /// the same bytes one buffer would have, in every file they lie in.
    #[test]
    fn parts_written_into_a_piece_land_in_their_place() {
        let storage = storage("vectored");
        // piece 0 is file one's 10 bytes and 6 of file two's
        storage.write_piece(0, &[0; 16]).unwrap();
        storage.write_at(0, 2, &[&[1u8; 3][..], &[2; 7], &[3; 2]]).unwrap();
        let mut expected = vec![0u8; 2];
        expected.extend([1; 3]);
        expected.extend([2; 7]);
        expected.extend([3; 2]);
        expected.extend([0; 2]);
        assert_eq!(*storage.read_piece(0).unwrap(), expected);
        assert!(
            storage.write_at(0, 10, &[[0u8; 7]]).is_err(),
            "a byte past the piece's end"
        );
    }

    /// More buffers than one vectored write takes are all written, in order.
    #[test]
    fn more_buffers_than_one_vectored_write_takes() {
        let bytes: Vec<u8> = (0..3 * MAX_VECTORED + 7).map(|i| i as u8).collect();
        let mut parts: Vec<IoSlice> = bytes.chunks(1).map(IoSlice::new).collect();
        let path = std::env::temp_dir().join(format!("downloader-vectored-{}", std::process::id()));
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        write_all_vectored_at(&file, &mut parts, 5).unwrap();
        let mut back = vec![0u8; bytes.len()];
        file.read_exact_at(&mut back, 5).unwrap();
        assert_eq!(back, bytes);
        std::fs::remove_file(path).unwrap();
    }
}
