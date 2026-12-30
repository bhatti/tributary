// SPDX-License-Identifier: AGPL-3.0-or-later

//! The checkpoint of an object store source: the object versions that are final downstream. One
//! protobuf file per source, replaced atomically like the tail checkpoint.

use super::tail_state::replace_file;
use prost::Message as _;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use tributary_proto::runtime::prv::ObjectCheckpoint;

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
    dir.join(format!("{id}.objects"))
}

/// Reads the delivered set; a missing file is an empty set (first start).
pub(crate) fn load(path: &Path) -> Result<HashSet<String>, StateError> {
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashSet::new()),
        Err(source) => {
            return Err(StateError::Io {
                path: path.to_owned(),
                source,
            })
        }
    };
    ObjectCheckpoint::decode(bytes.as_slice())
        .map(|c| c.delivered.into_iter().collect())
        .map_err(|source| StateError::Corrupt {
            path: path.to_owned(),
            source,
        })
}

/// Replaces the checkpoint with `delivered`, durably.
pub(crate) fn save(path: &Path, delivered: &HashSet<String>) -> Result<(), StateError> {
    let mut delivered: Vec<String> = delivered.iter().cloned().collect();
    delivered.sort();
    replace_file(path, &ObjectCheckpoint { delivered }.encode_to_vec()).map_err(|source| {
        StateError::Io {
            path: path.to_owned(),
            source,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_saved_set_loads_back_and_a_missing_one_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(dir.path(), "replay");
        assert!(load(&path).unwrap().is_empty());
        let set: HashSet<String> = ["a\0v1".to_owned(), "b/c\0v2".to_owned()].into();
        save(&path, &set).unwrap();
        assert_eq!(load(&path).unwrap(), set);
    }

    #[test]
    fn a_torn_file_is_an_error_not_an_empty_set() {
        let dir = tempfile::tempdir().unwrap();
        let path = path_of(dir.path(), "replay");
        std::fs::write(&path, [0xff, 0xff, 0xff]).unwrap();
        assert!(matches!(load(&path), Err(StateError::Corrupt { .. })));
    }
}
