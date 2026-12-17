// Copyright (c) 2026, Decisym, LLC
// Licensed under the BSD 3-Clause License (see LICENSE file in the project root).
//
//! Polymorphic HDT handle that picks the best backend for a given file.
//!
//! [`HdtAny`] holds either an [`HdtHybrid`] (mmap + persisted op-index cache)
//! or a fully in-memory [`Hdt`]. The hybrid form is preferred because it
//! shares mapped pages across processes and avoids reparsing dictionaries on
//! every load, but it cannot be built for every HDT file — most notably,
//! files that contain zero triples cannot have a wavelet-tree based op-index
//! (the underlying QWT library panics on empty data), and a file in a
//! read-only directory without a usable cache can't get one. For those cases
//! [`HdtAny::open_with_threshold`] transparently falls back to the in-memory
//! variant so the caller doesn't have to handle the asymmetry.
//!
//! The fallback relies on the `hdt` crate returning every failure caused by
//! the cache file as [`Error::Cache`], and on [`Hdt::read_from_path`] loading
//! the HDT file without a usable cache file.
//!
//! Prototype scope: this exposes the small subset of the [`HdtGeneric`] query
//! surface that the SPARQL evaluator in [`crate::sparql`] needs today — header
//! and size accessors, dictionary lookups, and the `triples_*_with_pattern`
//! family. It is deliberately *not* a full mirror of `HdtGeneric`; if a
//! caller needs lower-level access to `dict` / `triples` they should match on
//! the variant directly.
//!
//! [`HdtGeneric`]: hdt::HdtGeneric

use std::path::Path;
use std::sync::Arc;

use hdt::four_sect_dict::{ExtractError, IdKind};
use hdt::hdt::Error;
use hdt::header::Header;
use hdt::triples::{Id, TripleId};
use hdt::{Cardinality, Hdt, HdtHybrid};

type StringTriple = [Arc<str>; 3];

/// Formats `e` followed by its chain of sources, which for an
/// [`Error::Cache`] holds what actually went wrong.
fn error_chain(e: &dyn std::error::Error) -> String {
    let mut message = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

/// Default file-size threshold (in bytes) below which
/// [`HdtAny::open_with_threshold`] skips the hybrid backend and loads the
/// HDT fully in memory. 1 MiB is well above the size at which cache-build
/// cost outweighs query speedup, while leaving a comfortable margin so that
/// realistic working datasets still pick up the hybrid backend.
pub const DEFAULT_SMALL_FILE_THRESHOLD: usize = 1 << 20;

/// Either flavor of an HDT graph loaded from a file.
///
/// Construct with [`HdtAny::open_with_threshold`]. The variant chosen depends on whether
/// the file admits a hybrid cache; callers that don't care about the backend
/// should treat this type as opaque and use the forwarded query methods.
#[derive(Debug)]
pub enum HdtAny {
    /// Hybrid (mmap + cache) representation. Preferred for non-empty files.
    Hybrid(HdtHybrid),
    /// Fully in-memory representation. Used for small files, and as a
    /// fallback for files where the hybrid cache cannot be created or used
    /// (e.g. zero-triple HDTs).
    InMemory(Hdt),
}

impl HdtAny {
    /// Load an HDT from `path`, choosing the backend by file size.
    ///
    /// Files smaller than `threshold` bytes are loaded fully in memory via
    /// [`Hdt::read_from_path`], which still reads the sidecar cache (or
    /// writes it, where it can) for the wavelet tree. Files at or above the
    /// threshold try the hybrid backend first and fall back to an in-memory
    /// load if it fails with any cache error ([`Error::Cache`]): a cache that
    /// can't be read, written or matched to the file, or an empty HDT, which
    /// can't have one. The in-memory load doesn't need the cache. All other
    /// errors propagate.
    ///
    /// `threshold = None` uses [`DEFAULT_SMALL_FILE_THRESHOLD`] (1 MiB).
    /// Pass `Some(0)` to force the hybrid path for any non-empty file, or
    /// `Some(usize::MAX)` to force in-memory.
    ///
    /// File-size lookup uses [`std::fs::metadata`]; if the metadata call
    /// fails (e.g. transient FS error) the function defers to the hybrid
    /// path so that the subsequent open surfaces the real error rather than
    /// a misleading routing decision.
    pub fn open_with_threshold(path: &Path, threshold: Option<usize>) -> Result<Self, Error> {
        let threshold = threshold.unwrap_or(DEFAULT_SMALL_FILE_THRESHOLD);

        let size_below_threshold = std::fs::metadata(path)
            .is_ok_and(|m| usize::try_from(m.len()).unwrap_or(usize::MAX) < threshold);

        if size_below_threshold {
            log::debug!(
                "HdtAny::open_with_threshold using in-memory backend for {} (size below {threshold} byte threshold)",
                path.display(),
            );
            return Ok(Self::InMemory(Self::read_in_memory(path)?));
        }

        match Hdt::new_hybrid_cache(path) {
            Ok(h) => Ok(Self::Hybrid(h)),
            Err(e) if Self::is_hybrid_recoverable(&e) => {
                log::warn!(
                    "hybrid HDT load not viable for {}, falling back to in-memory: {}",
                    path.display(),
                    error_chain(&e)
                );
                Ok(Self::InMemory(Self::read_in_memory(path)?))
            }
            Err(e) => Err(e),
        }
    }

    /// In-memory load. Uses [`Hdt::read_from_path`] which itself falls back
    /// to [`Hdt::read`] when the cache machinery cannot be used (e.g. empty
    /// HDTs), so this single helper covers both the small-file shortcut and
    /// the recoverable-error fallback.
    fn read_in_memory(path: &Path) -> Result<Hdt, Error> {
        Hdt::read_from_path(path)
    }

    /// Whether the in-memory backend can succeed where the hybrid one failed
    /// with `e`: true for every cache error, since the in-memory backend
    /// doesn't need the cache.
    const fn is_hybrid_recoverable(e: &Error) -> bool {
        matches!(e, Error::Cache(_))
    }

    /// True if this handle is using the hybrid (mmap+cache) backend.
    #[must_use]
    pub const fn is_hybrid(&self) -> bool {
        matches!(self, Self::Hybrid(_))
    }

    #[must_use]
    pub const fn header(&self) -> &Header {
        match self {
            Self::Hybrid(h) => h.header(),
            Self::InMemory(h) => h.header(),
        }
    }

    #[must_use]
    pub fn size_in_bytes(&self) -> usize {
        match self {
            Self::Hybrid(h) => h.size_in_bytes(),
            Self::InMemory(h) => h.size_in_bytes(),
        }
    }

    /// Resolve a string term to its dictionary id; returns `0` when absent.
    #[must_use]
    pub fn string_to_id(&self, s: &str, kind: IdKind) -> Id {
        match self {
            Self::Hybrid(h) => h.dict.string_to_id(s, kind),
            Self::InMemory(h) => h.dict.string_to_id(s, kind),
        }
    }

    /// Resolve a dictionary id back to a string term.
    pub fn id_to_string(&self, id: Id, kind: IdKind) -> Result<String, ExtractError> {
        match self {
            Self::Hybrid(h) => h.dict.id_to_string(id, kind),
            Self::InMemory(h) => h.dict.id_to_string(id, kind),
        }
    }

    pub fn triples_all(&self) -> Box<dyn Iterator<Item = StringTriple> + '_> {
        match self {
            Self::Hybrid(h) => Box::new(h.triples_all()),
            Self::InMemory(h) => Box::new(h.triples_all()),
        }
    }

    pub fn triples_with_pattern<'a>(
        &'a self,
        sp: Option<&str>,
        pp: Option<&str>,
        op: Option<&str>,
    ) -> Box<dyn Iterator<Item = StringTriple> + 'a> {
        match self {
            Self::Hybrid(h) => h.triples_with_pattern(sp, pp, op),
            Self::InMemory(h) => h.triples_with_pattern(sp, pp, op),
        }
    }

    /// Forwards to [`HdtGeneric::cardinality`](hdt::HdtGeneric::cardinality).
    pub fn cardinality(&self, sp: Option<&str>, pp: Option<&str>, op: Option<&str>) -> Cardinality {
        match self {
            Self::Hybrid(h) => h.cardinality(sp, pp, op),
            Self::InMemory(h) => h.cardinality(sp, pp, op),
        }
    }

    /// Forwards to
    /// [`HdtGeneric::cardinality_with_id_pattern`](hdt::HdtGeneric::cardinality_with_id_pattern).
    pub fn cardinality_with_id_pattern(&self, pattern: TripleId) -> Cardinality {
        match self {
            Self::Hybrid(h) => h.cardinality_with_id_pattern(pattern),
            Self::InMemory(h) => h.cardinality_with_id_pattern(pattern),
        }
    }

    /// Forwards to
    /// [`HdtGeneric::triples_with_arc_pattern`](hdt::HdtGeneric::triples_with_arc_pattern).
    pub fn triples_with_arc_pattern<'a>(
        &'a self,
        sp: Option<Arc<str>>,
        pp: Option<Arc<str>>,
        op: Option<Arc<str>>,
    ) -> Box<dyn Iterator<Item = StringTriple> + 'a> {
        match self {
            Self::Hybrid(h) => h.triples_with_arc_pattern(sp, pp, op),
            Self::InMemory(h) => h.triples_with_arc_pattern(sp, pp, op),
        }
    }

    pub fn triple_ids_with_pattern<'a>(
        &'a self,
        sp: Option<&str>,
        pp: Option<&str>,
        op: Option<&str>,
    ) -> Box<dyn Iterator<Item = TripleId> + 'a> {
        match self {
            Self::Hybrid(h) => h.triple_ids_with_pattern(sp, pp, op),
            Self::InMemory(h) => h.triple_ids_with_pattern(sp, pp, op),
        }
    }

    pub fn triple_ids_with_id_pattern(
        &self,
        pattern: TripleId,
    ) -> Box<dyn Iterator<Item = TripleId> + '_> {
        match self {
            Self::Hybrid(h) => h.triple_ids_with_id_pattern(pattern),
            Self::InMemory(h) => h.triple_ids_with_id_pattern(pattern),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    /// Number of triples in `tests/resources/apple.hdt`.
    const APPLE_TRIPLES: usize = 9;

    fn init() {
        let _ = env_logger::builder().is_test(true).try_init();
    }

    /// Copies `tests/resources/apple.hdt` into a new temporary directory, so
    /// that the cache file the loaders write lands there and not in the
    /// source tree.
    fn apple_hdt() -> std::io::Result<(tempfile::TempDir, PathBuf)> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("apple.hdt");
        std::fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/resources/apple.hdt"),
            &path,
        )?;
        Ok((dir, path))
    }

    #[test]
    fn forced_hybrid_threshold_picks_hybrid_for_non_empty() -> anyhow::Result<()> {
        init();
        let (_dir, path) = apple_hdt()?;
        // threshold=Some(0) forces the hybrid path for any non-empty file,
        // independently of the small-file default.
        let any = HdtAny::open_with_threshold(&path, Some(0))?;
        assert!(any.is_hybrid(), "forced threshold should select hybrid");
        // Sanity: query surface forwards.
        assert_eq!(
            any.triples_with_pattern(None, None, None).count(),
            APPLE_TRIPLES
        );
        let [subject, _, _] = any.triples_all().next().expect("apple.hdt has triples");
        assert_ne!(0, any.string_to_id(&subject, IdKind::Subject));
        Ok(())
    }

    #[test]
    fn default_threshold_picks_in_memory_for_small_file() -> anyhow::Result<()> {
        init();
        let (_dir, path) = apple_hdt()?;
        // apple.hdt is a few KiB, well below the 1 MiB default threshold,
        // so the default policy should route it to the in-memory backend.
        let any = HdtAny::open_with_threshold(&path, None)?;
        assert!(
            !any.is_hybrid(),
            "small file under default threshold should use in-memory"
        );
        assert_eq!(
            any.triples_with_pattern(None, None, None).count(),
            APPLE_TRIPLES
        );
        Ok(())
    }

    /// A cache error in the hybrid backend, here a missing cache that can't
    /// be written, falls back to the in-memory backend.
    #[cfg(unix)]
    #[test]
    fn cache_errors_fall_back_to_in_memory() -> anyhow::Result<()> {
        use hdt::triples::HybridCacheError;
        use std::fs::Permissions;
        use std::os::unix::fs::PermissionsExt;

        /// Makes a directory writable again when dropped, so that its
        /// `TempDir` can remove it.
        struct WritableOnDrop<'a>(&'a Path);
        impl Drop for WritableOnDrop<'_> {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(self.0, Permissions::from_mode(0o755));
            }
        }

        init();
        let (dir, path) = apple_hdt()?;
        let _writable_on_drop = WritableOnDrop(dir.path());
        std::fs::set_permissions(dir.path(), Permissions::from_mode(0o555))?;
        if std::fs::File::create(dir.path().join("probe")).is_ok() {
            return Ok(()); // running as root: the directory can't be made read-only
        }
        assert!(matches!(
            Hdt::new_hybrid_cache(&path),
            Err(Error::Cache(HybridCacheError::Unwritable { .. }))
        ));
        let any = HdtAny::open_with_threshold(&path, Some(0))?;
        assert!(
            !any.is_hybrid(),
            "a cache error should fall back to in-memory"
        );
        assert_eq!(
            any.triples_with_pattern(None, None, None).count(),
            APPLE_TRIPLES
        );
        Ok(())
    }

    #[test]
    fn empty_hdt_loads_via_in_memory() -> anyhow::Result<()> {
        init();
        let dir = tempfile::tempdir()?;
        let nt = dir.path().join("empty.nt");
        std::fs::write(&nt, "")?;
        let path = dir.path().join("empty.hdt");
        crate::create::write_hdt_to_path(&Hdt::read_nt(&nt)?, &path)?;
        // Even with the threshold forced to 0 (which would prefer hybrid),
        // empty HDTs hit the EmptyHdt fallback and end up in-memory.
        let any = HdtAny::open_with_threshold(&path, Some(0))?;
        assert!(!any.is_hybrid(), "empty HDT should fall back to in-memory");
        assert_eq!(any.triples_all().count(), 0);
        assert_eq!(any.triples_with_pattern(None, None, None).count(), 0);
        Ok(())
    }
}
