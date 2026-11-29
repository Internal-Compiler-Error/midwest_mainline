//! How the user sorts their torrents: each has at most one category and any number of tags.
//!
//! Both are just names a torrent carries (in its resume file, see `ResumeData::labels`).
//! `Settings::categories` can give a category a default folder, which is where a torrent
//! added with it goes unless told otherwise, and keeps a category listed while no torrent
//! has it. A torrent's category needn't be one of those: one whose settings entry is gone
//! (or whose settings file was lost) keeps the name, and `Session::categories` lists it.
//! Putting a torrent in a category later doesn't move its files.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::PathBuf;

/// The longest a category's or a tag's name gets, in characters.
pub const MAX_NAME: usize = 100;

/// A torrent's category and tags.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Labels {
    pub category: Option<String>,
    /// in order, each once
    pub tags: BTreeSet<String>,
}

/// What `Settings::categories` holds for a category.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Category {
    /// where a torrent added with this category goes unless the caller says where; `None` is
    /// `Settings::download_dir`
    pub dir: Option<PathBuf>,
}

/// A category as a front end lists it: every one the settings define or a torrent has.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CategoryInfo {
    pub name: String,
    pub dir: Option<PathBuf>,
    /// how many of the session's torrents have it
    pub torrents: usize,
}

/// A category's or a tag's name as it's kept: without the space around it. An error is a
/// sentence for the user: an empty name, one over `MAX_NAME` characters, or one with a
/// control character (a line break in a name would break every list it's shown in).
pub fn name(given: &str) -> Result<String, String> {
    let name = given.trim();
    if name.is_empty() {
        return Err("A name can't be empty.".to_string());
    }
    if name.chars().count() > MAX_NAME {
        return Err(format!("A name can be {MAX_NAME} characters at most."));
    }
    if name.chars().any(char::is_control) {
        return Err("A name can't have line breaks or other control characters.".to_string());
    }
    Ok(name.to_string())
}

/// `name` for each of `given`, as a set.
pub fn names<S: AsRef<str>>(given: impl IntoIterator<Item = S>) -> Result<BTreeSet<String>, String> {
    given.into_iter().map(|tag| name(tag.as_ref())).collect()
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn names_are_trimmed_and_checked() {
        assert_eq!(name("  Linux ISOs "), Ok("Linux ISOs".to_string()));
        assert!(name("   ").is_err());
        assert!(name("a\nb").is_err());
        assert!(name(&"x".repeat(MAX_NAME)).is_ok());
        assert!(name(&"x".repeat(MAX_NAME + 1)).is_err());
        assert_eq!(
            names(["b", " a ", "b"]),
            Ok(BTreeSet::from(["a".to_string(), "b".to_string()]))
        );
        assert!(names(["a", ""]).is_err());
    }
}
