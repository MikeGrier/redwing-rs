# redwing

A copy-on-write, branching byte-stream library backed by a piece table and a
per-branch delta log.

`redwing` lets you read a byte stream losslessly, layer non-destructive edits on
top of an immutable base, and fork independent branches that share unchanged
bytes cheaply. The cluster of a base byte stream and all branches derived from
it is called a **thicket**.

## Features

- **Copy-on-write branching** — `fork` any branch to get an independent,
  writable view. Unchanged bytes are shared; only edits are recorded.
- **Non-destructive edits** — `overwrite`, `insert_before`, `delete`, `splice`,
  `append`, and `truncate` are layered as a delta log over an immutable base.
- **Lazy reads** — `read_at` and an `as_reader` (`Read + Seek`) adapter copy no
  bytes until asked; `materialize` is an explicit, named full allocation.
- **Content digests** — hash a branch's visible bytes with `digest` (XXH3 64-
  and 128-bit variants) through a selectable canonicalization.
- **Structured errors** — fallible operations return `std::io::Result`, with a
  `BranchError` recoverable via `branch_error`.

## Quick start

```rust
use redwing::{digest, make_thicket_from_bytes, Branch, Canonicalization, DigestAlgorithm};

// Create the first branch of a thicket from in-memory bytes.
let main = make_thicket_from_bytes(b"hello world".to_vec()).main();

// Fork an independent, writable branch and edit it.
let edit = main.fork();
edit.overwrite(0, b"HELLO").unwrap();
assert_eq!(redwing::materialize(&*edit).unwrap(), b"HELLO world");

// The parent is untouched.
assert_eq!(redwing::materialize(&*main).unwrap(), b"hello world");

// Hash a branch's content.
let d = digest(&*edit, DigestAlgorithm::Xxh3_64, Canonicalization::Identity).unwrap();
println!("{}", d.to_hex());
```

## Threading model

`redwing` is **single-threaded**. All `Branch` methods take `&self` and mutate
through interior mutability; the concrete branch types are intentionally neither
`Send` nor `Sync`. To cross a thread boundary, `materialize` on the source
thread, send the resulting `Vec<u8>`, and rebuild a thicket on the destination
thread with `make_thicket_from_bytes`.

## License

Licensed under the [MIT License](../../LICENSE).
