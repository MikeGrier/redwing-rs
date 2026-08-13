// Copyright (c) 2026 Michael J. Grier
use std::{io, sync::Arc};

use xxhash_rust::xxh3::{xxh3_128, xxh3_64};

use super::{digest, Canonicalization, DigestAlgorithm, DigestValue};
use crate::{branch::ReadSeek, branch_error, Branch, BranchError};

// ── helpers ───────────────────────────────────────────────────────────────

fn thicket(data: &[u8]) -> Arc<dyn Branch> {
    crate::make_thicket_from_bytes(data.to_vec()).main()
}

fn d64(b: &dyn Branch) -> super::Digest {
    digest(b, DigestAlgorithm::Xxh3_64, Canonicalization::Identity).unwrap()
}

fn d128(b: &dyn Branch) -> super::Digest {
    digest(b, DigestAlgorithm::Xxh3_128, Canonicalization::Identity).unwrap()
}

// ── correctness against the reference one-shot hash ─────────────────────────

#[test]
fn xxh3_64_matches_oneshot_reference() {
    let data = b"Hello, world!";
    let branch = thicket(data);
    assert_eq!(d64(&*branch).value(), DigestValue::U64(xxh3_64(data)));
}

#[test]
fn xxh3_128_matches_oneshot_reference() {
    let data = b"Hello, world!";
    let branch = thicket(data);
    assert_eq!(d128(&*branch).value(), DigestValue::U128(xxh3_128(data)));
}

#[test]
fn empty_branch_matches_oneshot_reference() {
    let branch = thicket(b"");
    assert_eq!(d64(&*branch).value(), DigestValue::U64(xxh3_64(b"")));
    assert_eq!(d128(&*branch).value(), DigestValue::U128(xxh3_128(b"")));
}

#[test]
fn large_multi_chunk_branch_matches_oneshot_reference() {
    // Exceeds the internal 8 KiB chunk to exercise the streaming loop.
    let data: Vec<u8> = (0..40_000u32).map(|i| (i % 251) as u8).collect();
    let branch = thicket(&data);
    assert_eq!(d64(&*branch).value(), DigestValue::U64(xxh3_64(&data)));
    assert_eq!(d128(&*branch).value(), DigestValue::U128(xxh3_128(&data)));
}

// ── content-addressed semantics ─────────────────────────────────────────────

#[test]
fn identical_content_from_different_structures_matches() {
    let base = thicket(b"abcXYZ");

    // Build the same bytes via a chain of edits on a fork.
    let edited = thicket(b"abc").fork();
    edited.append(b"Z").unwrap();
    edited.insert_before(3, b"XY").unwrap();

    assert_eq!(crate::materialize(&*edited).unwrap(), b"abcXYZ");
    assert_eq!(d64(&*base), d64(&*edited));
    assert_eq!(d128(&*base), d128(&*edited));
}

#[test]
fn different_content_matches_respective_references() {
    let a = thicket(b"aaaa");
    let b = thicket(b"aaab");
    assert_eq!(d64(&*a).value(), DigestValue::U64(xxh3_64(b"aaaa")));
    assert_eq!(d64(&*b).value(), DigestValue::U64(xxh3_64(b"aaab")));
    assert_eq!(d128(&*a).value(), DigestValue::U128(xxh3_128(b"aaaa")));
    assert_eq!(d128(&*b).value(), DigestValue::U128(xxh3_128(b"aaab")));
}

#[test]
fn digest_is_deterministic() {
    let branch = thicket(b"repeatable");
    assert_eq!(d64(&*branch), d64(&*branch));
    assert_eq!(d128(&*branch), d128(&*branch));
}

// ── tagging & encoding ──────────────────────────────────────────────────────

#[test]
fn digest_records_algorithm_and_canonicalization() {
    let branch = thicket(b"x");
    let d = d64(&*branch);
    assert_eq!(d.algorithm(), DigestAlgorithm::Xxh3_64);
    assert_eq!(d.canonicalization(), Canonicalization::Identity);
}

#[test]
fn equal_values_across_algorithms_are_not_equal_digests() {
    // Even if the numeric widths differed, the algorithm tag keeps the two
    // Digest values distinct.
    let branch = thicket(b"x");
    assert_ne!(d64(&*branch), d128(&*branch));
}

#[test]
fn to_hex_width_and_bytes_match_value() {
    let branch = thicket(b"width-check");

    let a = d64(&*branch);
    assert_eq!(a.to_hex().len(), 16);
    assert_eq!(a.to_bytes().len(), 8);
    assert!(a.to_hex().chars().all(|c| c.is_ascii_hexdigit()));

    let b = d128(&*branch);
    assert_eq!(b.to_hex().len(), 32);
    assert_eq!(b.to_bytes().len(), 16);
}

#[test]
fn to_bytes_is_big_endian() {
    assert_eq!(
        DigestValue::U64(0x0102_0304_0506_0708).to_bytes(),
        vec![1, 2, 3, 4, 5, 6, 7, 8]
    );
    assert_eq!(
        DigestValue::U128(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10).to_bytes(),
        (1u8..=16).collect::<Vec<u8>>()
    );
}

// ── hex zero-padding ────────────────────────────────────────────────────────

#[test]
fn to_hex_preserves_leading_zero_bytes() {
    let d = super::Digest {
        algorithm: DigestAlgorithm::Xxh3_64,
        canonicalization: Canonicalization::Identity,
        value: DigestValue::U64(0x0000_0000_0000_00ff),
    };
    assert_eq!(d.to_hex(), "00000000000000ff");

    let d = super::Digest {
        algorithm: DigestAlgorithm::Xxh3_128,
        canonicalization: Canonicalization::Identity,
        value: DigestValue::U128(0x1),
    };
    assert_eq!(d.to_hex(), "00000000000000000000000000000001");
}

// ── chunk-boundary edge cases ───────────────────────────────────────────────

/// The internal read loop uses a fixed chunk; hash inputs at, just below, and
/// just above that boundary (and twice it) must all match the one-shot
/// reference.  Boundary values are derived from the implementation constant so
/// the intent survives any change to the chunk size.
#[test]
fn chunk_boundary_sizes_match_reference() {
    let c = super::CHUNK_SIZE;
    for &len in &[1, c - 1, c, c + 1, 2 * c, 2 * c + 1] {
        let data: Vec<u8> = (0..len).map(|i| (i % 256) as u8).collect();
        let branch = thicket(&data);
        assert_eq!(
            d64(&*branch).value(),
            DigestValue::U64(xxh3_64(&data)),
            "64-bit mismatch at len {len}"
        );
        assert_eq!(
            d128(&*branch).value(),
            DigestValue::U128(xxh3_128(&data)),
            "128-bit mismatch at len {len}"
        );
    }
}

#[test]
fn single_byte_branch_matches_reference() {
    let branch = thicket(b"Z");
    assert_eq!(d64(&*branch).value(), DigestValue::U64(xxh3_64(b"Z")));
    assert_eq!(d128(&*branch).value(), DigestValue::U128(xxh3_128(b"Z")));
}

// ── digest reflects mutations ───────────────────────────────────────────────

#[test]
fn digest_changes_after_edit_and_matches_content() {
    let branch = thicket(b"before").fork();
    assert_eq!(d64(&*branch).value(), DigestValue::U64(xxh3_64(b"before")));
    branch.overwrite(0, b"BEFORE").unwrap();
    assert_eq!(d64(&*branch).value(), DigestValue::U64(xxh3_64(b"BEFORE")));
}

#[test]
fn digest_after_truncate_to_zero_equals_empty_branch() {
    let branch = thicket(b"discard me").fork();
    branch.truncate(0).unwrap();
    assert_eq!(d64(&*branch), d64(&*thicket(b"")));
    assert_eq!(d128(&*branch), d128(&*thicket(b"")));
}

#[test]
fn digest_after_delete_matches_fresh_branch_of_same_content() {
    let edited = thicket(b"aXXXb").fork();
    edited.delete(1, 3).unwrap();
    assert_eq!(crate::materialize(&*edited).unwrap(), b"ab");
    assert_eq!(d64(&*edited), d64(&*thicket(b"ab")));
    assert_eq!(d128(&*edited), d128(&*thicket(b"ab")));
}

// ── negative cases: misbehaving byte sources ────────────────────────────────

/// A `Branch` that violates the read contract in a configurable way, used to
/// exercise `digest`'s error paths.  Only `byte_len` and `read_at` are ever
/// called by `digest`; the remaining methods are unreachable in these tests.
struct BadSource {
    len: u64,
    kind: BadKind,
}

enum BadKind {
    /// Always returns `Ok(0)`, never making progress.
    ShortRead,
    /// Returns a hard I/O error on the first read.
    IoError,
}

impl Branch for BadSource {
    fn byte_len(&self) -> u64 {
        self.len
    }

    fn read_at(&self, _offset: u64, _buf: &mut [u8]) -> io::Result<usize> {
        match self.kind {
            BadKind::ShortRead => Ok(0),
            BadKind::IoError => Err(io::Error::other("boom")),
        }
    }

    fn as_reader(&self) -> Box<dyn ReadSeek + '_> {
        unreachable!("digest does not call as_reader")
    }
    fn overwrite(&self, _: u64, _: &[u8]) -> io::Result<()> {
        unreachable!()
    }
    fn insert_before(&self, _: u64, _: &[u8]) -> io::Result<()> {
        unreachable!()
    }
    fn delete(&self, _: u64, _: u64) -> io::Result<()> {
        unreachable!()
    }
    fn append(&self, _: &[u8]) -> io::Result<()> {
        unreachable!()
    }
    fn truncate(&self, _: u64) -> io::Result<()> {
        unreachable!()
    }
    fn fork(&self) -> Arc<dyn Branch> {
        unreachable!()
    }
}

#[test]
fn short_read_before_end_reports_unexpected_eof() {
    let src = BadSource {
        len: 4,
        kind: BadKind::ShortRead,
    };
    let err = digest(&src, DigestAlgorithm::Xxh3_64, Canonicalization::Identity).unwrap_err();
    assert_eq!(branch_error(&err), Some(BranchError::UnexpectedEof));
}

#[test]
fn read_error_is_propagated() {
    let src = BadSource {
        len: 4,
        kind: BadKind::IoError,
    };
    let err = digest(&src, DigestAlgorithm::Xxh3_128, Canonicalization::Identity).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::Other);
    // Not a domain error — it originated in the source, not `redwing`.
    assert_eq!(branch_error(&err), None);
}

#[test]
fn zero_length_bad_source_never_reads() {
    // A `byte_len` of 0 must short-circuit before any `read_at`, so even a
    // source that would error on read succeeds and yields the empty digest.
    let src = BadSource {
        len: 0,
        kind: BadKind::IoError,
    };
    let d = digest(&src, DigestAlgorithm::Xxh3_64, Canonicalization::Identity).unwrap();
    assert_eq!(d.value(), DigestValue::U64(xxh3_64(b"")));
}

