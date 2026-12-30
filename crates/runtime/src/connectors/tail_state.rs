// SPDX-License-Identifier: AGPL-3.0-or-later

//! The checkpoint of a file tail source: which byte of which file (device and inode) is final.
//!
//! It is one protobuf file per source, replaced atomically (write a temporary file, fsync, rename,
//! fsync the directory), so a crash leaves the old or the new content, never a torn one.

use prost::Message as _;
use std::collections::HashMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use tributary_proto::runtime::prv::{TailCheckpoint, TailFile};

/// A file's identity on one machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct FileId {
    pub(crate) device: u64,
    pub(crate) inode: u64,
}

/// Why the checkpoint could not be read or written.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StateError {
    #[error("checkpoint {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("checkpoint {path} is not valid: {source}")]
    Corrupt {
        path: PathBuf,
        source: prost::DecodeError,
    },
}

/// The checkpoint file of source `id` under `dir`.
pub(crate) fn path_of(dir: &Path, id: &str) -> PathBuf {
    dir.join(format!("{id}.tail"))
}

/// Reads the offsets; a missing file is an empty checkpoint (first start).
pub(crate) fn load(path: &Path) -> Result<HashMap<FileId, u64>, StateError> {
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(source) => {
            return Err(StateError::Io {
                path: path.to_owned(),
                source,
            })
        }
    };
    let cp = TailCheckpoint::decode(bytes.as_slice()).map_err(|source| StateError::Corrupt {
        path: path.to_owned(),
        source,
    })?;
    Ok(cp
        .files
        .into_iter()
        .map(|f| {
            (
                FileId {
                    device: f.device,
                    inode: f.inode,
                },
                f.offset,
            )
        })
        .collect())
}

/// Replaces the checkpoint with `offsets`, durably.
pub(crate) fn save(path: &Path, offsets: &HashMap<FileId, u64>) -> Result<(), StateError> {
    let io = |source| StateError::Io {
        path: path.to_owned(),
        source,
    };
    let mut files: Vec<TailFile> = offsets
        .iter()
        .map(|(id, &offset)| TailFile {
            device: id.device,
            inode: id.inode,
            offset,
        })
        .collect();
    files.sort_by_key(|f| (f.device, f.inode));
    let bytes = TailCheckpoint { files }.encode_to_vec();
    replace_file(path, &bytes).map_err(io)
}

/// Replaces `path` with `bytes`, durably: a temporary file is written and synced, renamed over
/// the target, and the directory is synced, so a crash leaves the old or the new content.
pub(crate) fn replace_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    std::fs::rename(&tmp, path)?;
    if let Some(dir) = path.parent() {
        std::fs::File::open(dir).and_then(|d| d.sync_all())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_saved_checkpoint_loads_back_and_a_missing_one_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(dir.path(), "tail1");
        assert!(load(&path).unwrap().is_empty());
        let offsets = HashMap::from([
            (
                FileId {
                    device: 1,
                    inode: 10,
                },
                100,
            ),
            (
                FileId {
                    device: 1,
                    inode: 11,
                },
                0,
            ),
        ]);
        save(&path, &offsets).unwrap();
        assert_eq!(load(&path).unwrap(), offsets);
        save(&path, &HashMap::new()).unwrap();
        assert!(load(&path).unwrap().is_empty());
    }

    #[test]
    fn a_torn_file_is_an_error_not_an_empty_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(dir.path(), "tail1");
        std::fs::write(&path, [0xff, 0xff, 0xff]).unwrap();
        assert!(matches!(load(&path), Err(StateError::Corrupt { .. })));
    }
}
