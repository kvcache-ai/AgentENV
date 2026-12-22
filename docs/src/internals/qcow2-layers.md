# Read-only QCOW2 layers in OverlayBD

`LSMTReadOnlyFile::open` recognizes the `QFI\xfb` signature independently of the file name. It builds one in-memory LSMT index from the active QCOW2 v2/v3 header and L1/L2 tables. It does not read or copy payload while opening. Keep the underlying files immutable for the lifetime of the view. Encrypted, dirty/corrupt, or external-data-file images fail to open; the library never repairs an image or opens paths named in a backing header on its own.

For images with internal snapshots, OverlayBD reads the active disk state at open time, including writes made after the most recent snapshot. It does not select historical snapshots or treat them as additional layers. No extra `image.json` fields are required.

## Mixed-format stacks

Format handling lives in `storage/overlaybd/src/lsmt/file/format.rs`. Each layer is probed from its first 4 KiB and loaded independently into an index, a virtual size, and UUID (nil for QCOW2). Format tags are used only during open and validation; neither the runtime stack nor restacking retains them. Layers are then merged regardless of format, so native sealed LSMT layers can sit above a QCOW2 chain (for example `[qcow2_base, qcow2_child, lsmt_snapshot]`), and a native writable `upper` provides copy-on-write without mutating any QCOW2 source.

`open_files_ro` applies these checks:

- A QCOW2 differencing layer may start a partial stack. If a layer is supplied immediately below it, it must be QCOW2 with the same virtual size.
- A QCOW2 base disk must be the bottom layer. Its unallocated clusters read as zero, which a hole above another layer cannot express.
- In mixed stacks, a declared `parent_uuid` must match the layer directly below only when both layers are native LSMT. QCOW2 has no LSMT UUID, so the first native layer above it is accepted regardless of `parent_uuid`. Pure native stacks keep their existing unchecked behavior.

Only all-native stacks use the premerged index cache; any non-native layer bypasses it. Compaction reads the merged index and writes a new native LSMT layer without modifying the QCOW2 inputs. A compacted suffix preserves holes and explicit zeros. Reattach it above the omitted parents to recover the full disk. The pack planner reads native layers only. `commit` and `commit_preserving_metadata` reject QCOW2 sources; use `flatten` or `merge_files_ro` to export them as native LSMT.

## Index mapping

| QCOW2 L2 cluster state | LSMT read semantics |
| --- | --- |
| Standard allocated data cluster | Map the virtual range directly to the original file's cluster offset. |
| Unallocated (`0`) | Leave a hole: inherit from an older layer, or return zero at the base. |
| Explicit zero (`bit 0` set, v3) | Emit an explicit zero mapping (`NO_PHYSICAL_OFFSET`), masking parent data. |
| Extended L2 (v3, clusters ≥ 16 KiB) | Map each of 32 subclusters as allocated, explicitly zero, or inherited. Compressed entries still describe a whole cluster. |
| Compressed (`bit 62` set) | Decode the requested cluster on demand (raw DEFLATE or ZSTD). |

After merging, tag 0 denotes the newest file. `segment.offset` and `moffset` are both in **512-byte units**. Ordinary clusters retain their physical offsets. For compressed layers, `Qcow2File` marks a decoded address range after the source file. One unmapped 512-byte sector separates the two ranges so that compaction cannot combine raw and compressed reads. The adapter checks each mapped offset against that range to decide whether to decompress. Each read decodes only the touched slots, without a persistent decompression cache. No L1/L2 access is needed after opening. Use `open_file_ro` instead of `open_file_index` for compressed layers: the index alone cannot address decoded bytes in the original file.

## Verification

- Self-contained unit tests: `cargo test -p overlaybd --lib qcow2`
- Opt-in QEMU chain & COW oracle test: `cargo test -p overlaybd --test qcow2_chain -- --ignored`
