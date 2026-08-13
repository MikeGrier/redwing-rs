// Copyright (c) 2026 Michael J. Grier

//! Content digests over a [`Branch`]'s visible byte stream.
//!
//! [`digest`] hashes the entire visible content of a branch and returns a
//! [`Digest`] tagging the resulting value with the [`DigestAlgorithm`] and
//! [`Canonicalization`] used to produce it.  The stream is read in chunks, so
//! no full materialization of the branch is required.
//!
//! Two independent choices shape the result:
//!
//! - **Canonicalization** ([`Canonicalization`]) normalizes the byte stream
//!   before it reaches the hash function.  Today the only variant is
//!   [`Canonicalization::Identity`], which passes bytes through unchanged;
//!   the enum exists so future canonical forms can be added without a
//!   breaking change.
//! - **Algorithm** ([`DigestAlgorithm`]) selects the hash function.  Today the
//!   variants are the 64- and 128-bit XXH3 hashes.
//!
//! Because the digest is computed over *content*, two branches with identical
//! visible bytes produce equal digests regardless of how they were built (base
//! vs. a deep chain of edits).
//!
//! ```
//! use redwing::{digest, make_thicket_from_bytes, Canonicalization, DigestAlgorithm};
//!
//! let branch = make_thicket_from_bytes(b"hello".to_vec()).main();
//! let d = digest(&*branch, DigestAlgorithm::Xxh3_64, Canonicalization::Identity).unwrap();
//! assert_eq!(d.to_hex().len(), 16);
//! ```

use std::io;

use xxhash_rust::xxh3::Xxh3;

use crate::{branch::Branch, error::BranchError};

/// Size of each block read from the branch while streaming into the hasher.
/// A single source of truth so callers and tests never duplicate the literal.
pub(crate) const CHUNK_SIZE: usize = 8192;

/// The hash function used to produce a [`Digest`].
///
/// Adding new variants is a non-breaking change; the enum is marked
/// `#[non_exhaustive]` so external exhaustive matches are discouraged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DigestAlgorithm {
    /// 64-bit XXH3 (seed 0).  Produces an 8-byte [`DigestValue::U64`].
    Xxh3_64,
    /// 128-bit XXH3 (seed 0).  Produces a 16-byte [`DigestValue::U128`].
    Xxh3_128,
}

/// The canonical form applied to the byte stream before hashing.
///
/// A canonicalization is a deterministic transform of the visible bytes into
/// the exact sequence that is fed to the hash function.  Today the only
/// variant is [`Canonicalization::Identity`]; the enum exists so additional
/// canonical forms can be introduced later without a breaking change.  It is
/// marked `#[non_exhaustive]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Canonicalization {
    /// Feed the bytes to the hash function unchanged.
    Identity,
}

/// A hash value produced by [`digest`], with its width determined by the
/// [`DigestAlgorithm`] that produced it.
///
/// Marked `#[non_exhaustive]` so new widths can be added alongside new
/// algorithms without breaking external matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DigestValue {
    /// A 64-bit value.
    U64(u64),
    /// A 128-bit value.
    U128(u128),
}

impl DigestValue {
    /// The big-endian byte representation of this value (8 bytes for
    /// [`DigestValue::U64`], 16 for [`DigestValue::U128`]).
    #[must_use]
    pub fn to_bytes(self) -> Vec<u8> {
        match self {
            DigestValue::U64(v) => v.to_be_bytes().to_vec(),
            DigestValue::U128(v) => v.to_be_bytes().to_vec(),
        }
    }
}

/// The result of hashing a branch: a [`DigestValue`] tagged with the
/// [`DigestAlgorithm`] and [`Canonicalization`] that produced it.
///
/// Two digests are equal only when their algorithm, canonicalization, and
/// value all match, so a `Digest` can be compared directly without separately
/// tracking how it was computed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Digest {
    algorithm: DigestAlgorithm,
    canonicalization: Canonicalization,
    value: DigestValue,
}

impl Digest {
    /// The algorithm that produced this digest.
    #[must_use]
    pub fn algorithm(&self) -> DigestAlgorithm {
        self.algorithm
    }

    /// The canonicalization applied before hashing.
    #[must_use]
    pub fn canonicalization(&self) -> Canonicalization {
        self.canonicalization
    }

    /// The raw hash value.
    #[must_use]
    pub fn value(&self) -> DigestValue {
        self.value
    }

    /// The big-endian byte representation of the hash value.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        self.value.to_bytes()
    }

    /// The lowercase, zero-padded hex encoding of the hash value.
    ///
    /// The string is 16 characters wide for a 64-bit digest and 32 for a
    /// 128-bit digest.
    #[must_use]
    pub fn to_hex(&self) -> String {
        match self.value {
            DigestValue::U64(v) => format!("{v:016x}"),
            DigestValue::U128(v) => format!("{v:032x}"),
        }
    }
}

/// A byte sink that canonicalizers feed their output into.
///
/// This decouples [`Canonicalizer`] from the concrete hash function: a
/// canonicalizer only knows how to emit canonical bytes, and any
/// [`DigestAlgorithm`]'s hasher supplies the sink.  Adding a non-XXH3 algorithm
/// therefore requires no change to the canonicalization plumbing.
trait ByteSink {
    /// Absorb `bytes` into the sink.
    fn write(&mut self, bytes: &[u8]);
}

impl ByteSink for Xxh3 {
    fn write(&mut self, bytes: &[u8]) {
        self.update(bytes);
    }
}

/// A streaming transform from raw branch bytes to the exact bytes fed to the
/// hash function.
///
/// A canonicalizer may buffer across chunk boundaries; [`Canonicalizer::finish`]
/// flushes any remaining state after the last chunk.  Implementations must be
/// deterministic: identical input must always yield identical hashed output.
trait Canonicalizer {
    /// Feed one chunk of raw branch bytes, forwarding the canonical form to
    /// `sink`.
    fn push(&mut self, chunk: &[u8], sink: &mut dyn ByteSink);

    /// Flush any buffered state after the final chunk.
    fn finish(&mut self, sink: &mut dyn ByteSink);
}

/// Pass-through canonicalizer: hashes the raw bytes unchanged.
struct IdentityCanonicalizer;

impl Canonicalizer for IdentityCanonicalizer {
    fn push(&mut self, chunk: &[u8], sink: &mut dyn ByteSink) {
        sink.write(chunk);
    }

    fn finish(&mut self, _sink: &mut dyn ByteSink) {}
}

fn make_canonicalizer(canonicalization: Canonicalization) -> Box<dyn Canonicalizer> {
    match canonicalization {
        Canonicalization::Identity => Box::new(IdentityCanonicalizer),
    }
}

/// Compute a [`Digest`] over the entire visible byte stream of `src`.
///
/// The stream is read in chunks and fed through the selected
/// [`Canonicalization`] into the selected [`DigestAlgorithm`], so no full
/// materialization of the branch occurs.  The result depends only on the
/// visible content, the algorithm, and the canonicalization — not on how the
/// branch was constructed.
///
/// # Errors
///
/// - Any error returned by `src.read_at`.
/// - `UnexpectedEof` if `read_at` returns `Ok(0)` before the branch's
///   `byte_len()` bytes have been read (a contract violation by the source).
pub fn digest(
    src: &dyn Branch,
    algorithm: DigestAlgorithm,
    canonicalization: Canonicalization,
) -> io::Result<Digest> {
    let mut hasher = Xxh3::new();
    let mut canon = make_canonicalizer(canonicalization);

    let mut buf = [0u8; CHUNK_SIZE];
    let len = src.byte_len();
    let mut offset: u64 = 0;
    while offset < len {
        let want = (len - offset).min(CHUNK_SIZE as u64) as usize;
        let mut filled = 0usize;
        while filled < want {
            let n = src.read_at(offset + filled as u64, &mut buf[filled..want])?;
            if n == 0 {
                return Err(BranchError::UnexpectedEof.into());
            }
            filled += n;
        }
        canon.push(&buf[..want], &mut hasher);
        offset += want as u64;
    }
    canon.finish(&mut hasher);

    let value = match algorithm {
        DigestAlgorithm::Xxh3_64 => DigestValue::U64(hasher.digest()),
        DigestAlgorithm::Xxh3_128 => DigestValue::U128(hasher.digest128()),
    };
    Ok(Digest {
        algorithm,
        canonicalization,
        value,
    })
}

#[cfg(test)]
#[path = "tests/digest.rs"]
mod tests;
