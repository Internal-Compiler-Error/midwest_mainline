//! Where a torrent's files are on disk when that isn't where the torrent's own names put
//! them: a file, a folder or the top level renamed by the user. Only `TorrentFile::path`
//! changes; the torrent's own spelling (`raw_path`, which web seeds are asked by) and what the
//! file would be called unless renamed (`own_path`) stay, so the files that were renamed can
//! be told from the rest, which is what the resume file keeps.

use super::Torrent;
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

/// A path as the disk tells paths apart, for whether two are the same file there. On macOS's
/// and Windows' case-insensitive disks, paths differing only in case are the same, and on
/// macOS's also ones differing only in Unicode normalization (NFC and NFD).
pub(crate) fn disk_key(path: &Path) -> String {
    use unicode_normalization::UnicodeNormalization;
    let path = path.to_string_lossy();
    if cfg!(target_os = "macos") {
        path.to_lowercase().nfd().collect()
    } else if cfg!(target_os = "windows") {
        path.to_lowercase()
    } else {
        path.into_owned()
    }
}

/// Whether `path` is `at` or under it, as the disk tells paths apart.
fn within(path: &Path, at: &Path) -> bool {
    let (path, at) = (disk_key(path), disk_key(at));
    path == at
        || path
            .strip_prefix(&at)
            .is_some_and(|rest| rest.starts_with(std::path::MAIN_SEPARATOR))
}

/// `name` if it can be one part of a path, else why not, in words for the user.
fn one_name(name: &str) -> Result<&str, String> {
    if name.is_empty() {
        return Err("A name can't be empty.".into());
    }
    if name == "." || name == ".." {
        return Err(format!("{name} isn't a name a file or folder can have."));
    }
    if name.contains(['/', '\\', '\0']) {
        return Err("A name can't have a slash in it; to put it elsewhere, move the torrent.".into());
    }
    if name.len() > 255 {
        return Err("That name is longer than a file's can be (255 bytes).".into());
    }
    Ok(name)
}

/// Whether `path` could be a file's under a download root: relative, and made of plain
/// names, so it can't lead out of the root.
fn stays_inside(path: &Path) -> bool {
    let mut parts = path.components().peekable();
    parts.peek().is_some() && parts.all(|part| matches!(part, Component::Normal(_)))
}

impl Torrent {
    /// The files that aren't where the torrent's own names put them: each one's index, and
    /// where it is, relative to the download root.
    pub fn renamed(&self) -> BTreeMap<usize, PathBuf> {
        let moved = self
            .files
            .iter()
            .enumerate()
            .filter(|(_, file)| file.path != file.own_path);
        moved.map(|(index, file)| (index, file.path.clone())).collect()
    }

    /// Puts files where `names` (a `renamed` of this torrent, from a resume file) says they
    /// are. An entry that names no file, leads out of the download root, or is where another
    /// file is, is left out: that file is then looked for under its own name, which a recheck
    /// sorts out, where refusing the lot would lose the torrent.
    pub fn place(&mut self, names: &BTreeMap<usize, PathBuf>) {
        for (&index, path) in names {
            let free = |torrent: &Torrent| {
                let others = torrent.files.iter().enumerate().filter(|(other, _)| *other != index);
                !others
                    .into_iter()
                    .any(|(_, other)| within(path, &other.path) || within(&other.path, path))
            };
            if index < self.files.len() && stays_inside(path) && free(self) {
                self.files[index].path = path.clone();
            } else {
                tracing::warn!(
                    "{}: file {index} can't be at {}, so it's taken to be under its own name",
                    self.name,
                    path.display()
                );
            }
        }
    }

    /// Renames the file or folder at `from` (relative to the download root, as it is on disk
    /// now) to `name`, in the folder it is in: every file there or under it is from then on
    /// at the new path, which is returned. The top level is a folder like any other.
    ///
    /// Refused, in words for the user, when nothing of the torrent is at `from`, when `name`
    /// isn't one part of a path (so nothing leaves the folder it's in, let alone the download
    /// root), or when one of the torrent's other files is at the new path already.
    pub fn rename(&mut self, from: &Path, name: &str) -> Result<PathBuf, String> {
        let name = one_name(name)?;
        let inside = |path: &Path| path == from || path.starts_with(from);
        if !stays_inside(from) || !self.files.iter().any(|file| inside(&file.path)) {
            return Err(format!("There is nothing of this torrent at {}.", from.display()));
        }
        let to = from.with_file_name(name);
        if to == from {
            return Ok(to);
        }
        // a name differing only in what the disk doesn't tell apart is the same entry, renamed
        let taken = |other: &Path| within(&to, other) || within(other, &to);
        if self.files.iter().any(|file| !inside(&file.path) && taken(&file.path)) {
            return Err(format!("{} is another of this torrent's files.", to.display()));
        }
        for file in self.files.iter_mut().filter(|file| inside(&file.path)) {
            let rest = file.path.strip_prefix(from).expect("it is inside");
            file.path = match rest.as_os_str().is_empty() {
                true => to.clone(),
                false => to.join(rest),
            };
        }
        Ok(to)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    /// `album/disc 1/a.flac`, `album/disc 1/b.flac`, `album/cover.jpg`
    fn album() -> Torrent {
        let mut info = b"d5:filesl".to_vec();
        info.extend_from_slice(b"d6:lengthi10e4:pathl6:disc 16:a.flacee");
        info.extend_from_slice(b"d6:lengthi20e4:pathl6:disc 16:b.flacee");
        info.extend_from_slice(b"d6:lengthi5e4:pathl9:cover.jpgee");
        info.extend_from_slice(b"e4:name5:album12:piece lengthi16384e6:pieces20:01234567890123456789e");
        crate::torrent::parse_torrent(&crate::metadata::build_torrent_file(&info, &[])).unwrap()
    }

    fn paths(torrent: &Torrent) -> Vec<&str> {
        torrent.files.iter().map(|file| file.path.to_str().unwrap()).collect()
    }

    #[test]
    fn a_file_a_folder_and_the_top_level_are_renamed_the_same_way() {
        let mut torrent = album();
        assert_eq!(
            paths(&torrent),
            ["album/disc 1/a.flac", "album/disc 1/b.flac", "album/cover.jpg"]
        );
        assert!(torrent.renamed().is_empty());

        assert_eq!(
            torrent.rename(Path::new("album/cover.jpg"), "front.jpg").unwrap(),
            Path::new("album/front.jpg")
        );
        assert_eq!(
            torrent.rename(Path::new("album/disc 1"), "cd1").unwrap(),
            Path::new("album/cd1")
        );
        assert_eq!(
            paths(&torrent),
            ["album/cd1/a.flac", "album/cd1/b.flac", "album/front.jpg"]
        );

        assert_eq!(
            torrent.rename(Path::new("album"), "Album (2026)").unwrap(),
            Path::new("Album (2026)")
        );
        assert_eq!(
            paths(&torrent),
            [
                "Album (2026)/cd1/a.flac",
                "Album (2026)/cd1/b.flac",
                "Album (2026)/front.jpg"
            ]
        );
        assert_eq!(torrent.top_level(), Path::new("Album (2026)"));
        // what the torrent calls them, which is what a web seed is asked for, is as it was
        assert_eq!(torrent.files[0].raw_path, ["album", "disc 1", "a.flac"]);
        assert_eq!(torrent.files[0].own_path, Path::new("album/disc 1/a.flac"));
    }

    #[test]
    fn what_was_renamed_is_what_a_resume_file_puts_back() {
        let mut torrent = album();
        torrent.rename(Path::new("album/disc 1/b.flac"), "second.flac").unwrap();
        let renamed = torrent.renamed();
        assert_eq!(
            renamed,
            BTreeMap::from([(1, PathBuf::from("album/disc 1/second.flac"))])
        );

        let mut again = album();
        again.place(&renamed);
        assert_eq!(again, torrent);
        // back under its own name, nothing is renamed any more
        torrent.rename(Path::new("album/disc 1/second.flac"), "b.flac").unwrap();
        assert!(torrent.renamed().is_empty());
    }

    #[test]
    fn a_name_that_is_taken_or_leads_elsewhere_is_refused_and_nothing_changes() {
        let mut torrent = album();
        let before = torrent.clone();
        let refused =
            |torrent: &mut Torrent, from: &str, name: &str| torrent.rename(Path::new(from), name).unwrap_err();

        assert!(refused(&mut torrent, "album/disc 1/a.flac", "b.flac").contains("another of this torrent's files"));
        assert!(refused(&mut torrent, "album/disc 1", "cover.jpg").contains("another of this torrent's files"));
        assert!(refused(&mut torrent, "album/cover.jpg", "disc 1").contains("another of this torrent's files"));
        assert!(refused(&mut torrent, "album/cover.jpg", "../cover.jpg").contains("slash"));
        assert!(refused(&mut torrent, "album/cover.jpg", "..").contains("isn't a name"));
        assert!(refused(&mut torrent, "album/cover.jpg", "").contains("empty"));
        assert!(refused(&mut torrent, "album/cover.jpg", &"n".repeat(256)).contains("longer"));
        assert!(refused(&mut torrent, "album/nothing.txt", "x").contains("nothing of this torrent"));
        assert!(
            refused(&mut torrent, "album/disc", "x").contains("nothing of this torrent"),
            "not a whole name"
        );
        assert!(refused(&mut torrent, "../album", "x").contains("nothing of this torrent"));
        assert_eq!(torrent, before);

        // the same name is no change, and one that differs only in case is the same entry
        assert_eq!(
            torrent.rename(Path::new("album/cover.jpg"), "cover.jpg").unwrap(),
            Path::new("album/cover.jpg")
        );
        assert_eq!(
            torrent.rename(Path::new("album/cover.jpg"), "Cover.JPG").unwrap(),
            Path::new("album/Cover.JPG")
        );
    }

    #[test]
    fn a_resume_files_names_that_cannot_be_are_left_out() {
        let mut torrent = album();
        torrent.place(&BTreeMap::from([
            (0, PathBuf::from("album/one.flac")),
            (1, PathBuf::from("../outside.flac")),
            (2, PathBuf::from("album/one.flac")),
            (9, PathBuf::from("album/no such file")),
        ]));
        assert_eq!(
            paths(&torrent),
            ["album/one.flac", "album/disc 1/b.flac", "album/cover.jpg"]
        );
    }
}
