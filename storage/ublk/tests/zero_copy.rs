//! Privileged data-integrity test for ublk devices in zero-copy and copy mode.
//!
//! It serves a real ublk device and needs `/dev/ublk-control` plus
//! `CAP_SYS_ADMIN` (run through `make test-ublk`). It skips otherwise.

use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use overlaybd::backend::local::LocalFile;
use overlaybd::config::{GlobalConfig, ImageConfig, LayerConfig, UpperConfig, UpperMode};
use overlaybd::helper::prepare_runtime_upper;
use overlaybd::index_file::{create_file_rw, LayerInfo};
use overlaybd::virtual_file::VirtualFile;
use overlaybd::zfile::{CompressArgs, CompressOptions, ZFileBuilder};
use storage_util::io_ring::{spawn_io_ring_worker, IoRingHandle};
use tempfile::TempDir;
use uvm_ublk::{ublk_caps, OverlaybdTarget, UVMUblkCtrlBuilder, UVMUblkDev, UVMUblkDevBuilder};

const MIB: usize = 1 << 20;
const DEVICE_SIZE: usize = 48 * MIB;
/// Largest request the test devices accept; reads below go up to this size.
const MAX_IO: usize = MIB;
const IO_ENGINE_LIBAIO: u32 = 2;

type CtrlRing = IoRingHandle<io_uring::squeue::Entry128>;

fn ublk_usable() -> bool {
    uvm_ublk::ublk_available()
        && std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/ublk-control")
            .is_ok()
        && linux_cap::has_effective_capabilities(&[linux_cap::CAP_SYS_ADMIN]).unwrap_or(false)
}

/// Deterministic, incompressible bytes that differ per `seed` and position.
fn pattern(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 32) as u8
        })
        .collect()
}

/// [`pattern`] with the second half of every 4 KiB a copy of the first, so
/// it compresses about 2:1 and a ZFile batch holds enough blocks to go to
/// the decompression pool.
fn compressible_pattern(seed: u64, len: usize) -> Vec<u8> {
    let mut bytes = pattern(seed, len);
    for block in bytes.as_chunks_mut::<4096>().0 {
        let (head, tail) = block.split_at_mut(2048);
        tail.copy_from_slice(head);
    }
    bytes
}

/// A sealed raw layer holding `writes`, and what it contributes to `model`.
async fn raw_layer(
    dir: &Path,
    name: &str,
    writes: &[(usize, usize, u64)],
    compressible: bool,
    model: &mut [u8],
) -> PathBuf {
    let data: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::new(dir.join(format!("{name}.data"))).unwrap());
    let index: Arc<dyn VirtualFile> =
        Arc::new(LocalFile::new(dir.join(format!("{name}.index"))).unwrap());
    let lsmt = create_file_rw(LayerInfo::new(data, Some(index), DEVICE_SIZE as u64))
        .await
        .unwrap();
    for &(offset, len, seed) in writes {
        let bytes = if compressible {
            compressible_pattern(seed, len)
        } else {
            pattern(seed, len)
        };
        lsmt.write_at(offset as u64, &bytes).await.unwrap();
        model[offset..offset + len].copy_from_slice(&bytes);
    }
    let path = dir.join(name);
    let dest: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(&path).unwrap());
    lsmt.commit(dest).await.unwrap();
    path
}

/// Compress the sealed layer at `raw` into a ZFile.
async fn compress_layer(raw: &Path, dest: &Path) {
    let bytes = std::fs::read(raw).unwrap();
    let dest: Arc<dyn VirtualFile> = Arc::new(LocalFile::new(dest).unwrap());
    let args = CompressArgs::new(CompressOptions::new(
        CompressOptions::LZ4,
        CompressOptions::DEFAULT_BLOCK_SIZE,
        0,
    ));
    let mut builder = ZFileBuilder::new(dest, &args).await.unwrap();
    builder.write(&bytes).await.unwrap();
    builder.finish().await.unwrap();
    builder.close().await.unwrap();
}

struct Fixture {
    dir: TempDir,
    /// Lower layer files, bottom first.
    lowers: Vec<PathBuf>,
    /// What the lowers read as.
    model: Vec<u8>,
}

impl Fixture {
    /// A raw bottom layer and a compressed layer above it. The two overlap,
    /// and both leave holes, so reads cross between zero-copy file reads,
    /// decompressed data and zero fill, also within one request.
    async fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let mut model = vec![0u8; DEVICE_SIZE];
        let raw = raw_layer(
            dir.path(),
            "raw",
            &[
                (0, 5 * MIB, 1),
                (6 * MIB + 4096, 3 * MIB, 2),
                (16 * MIB, 8 * MIB + 512, 3),
                (40 * MIB, 4096, 4),
            ],
            false,
            &mut model,
        )
        .await;
        let zraw = raw_layer(
            dir.path(),
            "zfile-raw",
            &[
                (4 * MIB + 8192, MIB, 5),
                (12 * MIB, 6 * MIB, 6),
                (30 * MIB + 512, 2 * MIB, 7),
            ],
            true,
            &mut model,
        )
        .await;
        let zfile = dir.path().join("zfile");
        compress_layer(&zraw, &zfile).await;
        Self {
            dir,
            lowers: vec![raw, zfile],
            model,
        }
    }

    fn global_config(&self, name: &str, io_engine: u32) -> PathBuf {
        let mut global = GlobalConfig {
            enable_audit: false,
            log_path: String::new(),
            audit_path: String::new(),
            credential_file_path: String::new(),
            nr_io_rings: 1,
            io_engine,
            ..GlobalConfig::default()
        };
        global.cache_config.cache_dir =
            self.dir.path().join("cache").to_string_lossy().into_owned();
        let path = self.dir.path().join(format!("{name}-global.json"));
        std::fs::write(&path, serde_json::to_vec(&global).unwrap()).unwrap();
        path
    }

    /// An image config over the lowers with a fresh upper in `mode`.
    fn image_config(&self, name: &str, mode: UpperMode) -> PathBuf {
        let data = self.dir.path().join(format!("{name}-upper.data"));
        let index = (mode != UpperMode::Sparse)
            .then(|| self.dir.path().join(format!("{name}-upper.index")));
        prepare_runtime_upper(&data, index.as_deref(), DEVICE_SIZE as u64, mode).unwrap();
        let config = ImageConfig {
            lowers: self
                .lowers
                .iter()
                .map(|path| LayerConfig {
                    file: path.to_string_lossy().into_owned(),
                    ..Default::default()
                })
                .collect(),
            upper: UpperConfig {
                mode: Some(mode),
                data: data.to_string_lossy().into_owned(),
                index: index
                    .map(|index| index.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                ..Default::default()
            },
            ..Default::default()
        };
        let path = self.dir.path().join(format!("{name}-image.json"));
        std::fs::write(&path, serde_json::to_vec(&config).unwrap()).unwrap();
        path
    }
}

async fn start_device(
    ctrl_ring: &CtrlRing,
    zero_copy: bool,
    global_config: &Path,
    image_config: &Path,
) -> UVMUblkDev<OverlaybdTarget> {
    let ctrl = UVMUblkCtrlBuilder::new()
        .name("zero-copy-test")
        .zero_copy(zero_copy)
        .depth(16)
        .max_io_buf_bytes(MAX_IO as u32)
        .build(ctrl_ring.clone())
        .unwrap();
    let target = OverlaybdTarget::open(global_config, image_config)
        .await
        .unwrap();
    let mut dev = UVMUblkDevBuilder::new(ctrl)
        .set_target(target)
        .build()
        .await
        .unwrap();
    dev.start().await.unwrap();
    uvm_ublk::wait_for_ublk_dev(dev.dev_id()).unwrap();
    dev
}

async fn stop_device(ctrl_ring: &CtrlRing, mut dev: UVMUblkDev<OverlaybdTarget>) {
    let dev_id = dev.dev_id();
    dev.ctrl.stop_dev().await.unwrap();
    dev.wait_for_bg_tasks().await;
    // Deleting waits for the char device to be closed, which `dev` holds.
    drop(dev);
    uvm_ublk::delete_dev(ctrl_ring.clone(), dev_id)
        .await
        .unwrap();
}

/// A page-aligned buffer, as `O_DIRECT` requires.
struct Aligned {
    ptr: *mut u8,
    layout: std::alloc::Layout,
}

impl Aligned {
    fn new(len: usize) -> Self {
        let layout = std::alloc::Layout::from_size_align(len, 4096).unwrap();
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        assert!(!ptr.is_null());
        Self { ptr, layout }
    }

    fn as_mut(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.layout.size()) }
    }
}

impl Drop for Aligned {
    fn drop(&mut self) {
        unsafe { std::alloc::dealloc(self.ptr, self.layout) }
    }
}

fn open_device(path: &Path, direct: bool) -> std::fs::File {
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true);
    if direct {
        options.custom_flags(libc::O_DIRECT);
    }
    options.open(path).unwrap()
}

/// Compare the whole device with `model`, reading `chunk` bytes at a time
/// from several threads so requests overlap in the server.
fn assert_device_matches(path: &Path, model: &[u8], chunk: usize, direct: bool, what: &str) {
    let file = open_device(path, direct);
    let next = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                let mut buf = Aligned::new(chunk);
                loop {
                    let offset = next.fetch_add(chunk, std::sync::atomic::Ordering::Relaxed);
                    if offset >= model.len() {
                        break;
                    }
                    let len = chunk.min(model.len() - offset);
                    file.read_exact_at(&mut buf.as_mut()[..len], offset as u64)
                        .unwrap();
                    if buf.as_mut()[..len] != model[offset..offset + len] {
                        let at = (0..len)
                            .find(|&i| buf.as_mut()[i] != model[offset + i])
                            .unwrap();
                        panic!("{what}: device differs from model at byte {}", offset + at);
                    }
                }
            });
        }
    });
}

/// Write a pattern as long as `model` at `offset` of the device, and record
/// it in `model`, the model's bytes for that range.
fn write_device(file: &std::fs::File, model: &mut [u8], offset: usize, seed: u64) {
    let bytes = pattern(seed, model.len());
    let mut buf = Aligned::new(bytes.len());
    buf.as_mut().copy_from_slice(&bytes);
    file.write_all_at(buf.as_mut(), offset as u64).unwrap();
    model.copy_from_slice(&bytes);
}

fn discard_device(file: &std::fs::File, model: &mut [u8], offset: usize, len: usize) {
    // BLKDISCARD = _IO(0x12, 119)
    const BLKDISCARD: libc::c_ulong = 0x1277;
    let range = [offset as u64, len as u64];
    let ret = unsafe { libc::ioctl(file.as_raw_fd(), BLKDISCARD, range.as_ptr()) };
    assert_eq!(
        ret,
        0,
        "BLKDISCARD failed: {}",
        std::io::Error::last_os_error()
    );
    model[offset..offset + len].fill(0);
}

/// Read, overwrite, discard and reread a device, checking it against the
/// fixture at every step.
async fn exercise_device(
    fixture: &Fixture,
    ctrl_ring: &CtrlRing,
    name: &str,
    zero_copy: bool,
    io_engine: u32,
    upper_mode: UpperMode,
) {
    let global_config = fixture.global_config(name, io_engine);
    let image_config = fixture.image_config(name, upper_mode);
    let dev = start_device(ctrl_ring, zero_copy, &global_config, &image_config).await;
    let path = dev.device_path();
    let mut model = fixture.model.clone();

    tokio::task::block_in_place(|| {
        // Lowers only: large direct reads, then small buffered ones.
        assert_device_matches(&path, &model, MAX_IO, true, name);
        assert_device_matches(&path, &model, 12 * 1024, false, name);

        // Writes over raw data, compressed data, holes and each other.
        let file = open_device(&path, true);
        for (i, &(offset, len)) in [
            (0, 4096),
            (MIB - 4096, 8192),
            (4 * MIB, 2 * MIB),
            (13 * MIB + 512 * 1024, MIB),
            (26 * MIB, MIB),
            (26 * MIB + 4096, 4096),
            (34 * MIB, 4 * MIB),
            (DEVICE_SIZE - MIB, MIB),
        ]
        .iter()
        .enumerate()
        {
            for piece in (offset..offset + len).step_by(MAX_IO) {
                let end = (piece + MAX_IO).min(offset + len);
                write_device(&file, &mut model[piece..end], piece, 100 + i as u64);
            }
        }
        // Concurrent writes, in total larger than the write bounce budget.
        std::thread::scope(|scope| {
            for (i, part) in model[40 * MIB..48 * MIB].chunks_mut(MIB).enumerate() {
                let file = &file;
                scope.spawn(move || write_device(file, part, (40 + i) * MIB, 200 + i as u64));
            }
        });
        file.sync_all().unwrap();
        assert_device_matches(&path, &model, MAX_IO, true, name);

        discard_device(&file, &mut model, 2 * MIB, 3 * MIB);
        discard_device(&file, &mut model, 17 * MIB + 4096, 8192);
        assert_device_matches(&path, &model, 256 * 1024, true, name);
        // Rewrite part of a discarded range; a hybrid upper reuses its space.
        write_device(&file, &mut model[3 * MIB..4 * MIB], 3 * MIB, 300);
        file.sync_all().unwrap();
        assert_device_matches(&path, &model, MAX_IO, true, name);
        drop(file);
        assert_device_matches(&path, &model, 64 * 1024, false, name);
    });

    stop_device(ctrl_ring, dev).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn devices_serve_identical_data_in_every_mode() {
    if !ublk_usable() {
        eprintln!("skipping: ublk or CAP_SYS_ADMIN unavailable");
        return;
    }
    let (ctrl_ring, _) = spawn_io_ring_worker::<io_uring::squeue::Entry128>(0);
    let features = UVMUblkCtrlBuilder::new()
        .dev_id(0)
        .build(ctrl_ring.clone())
        .unwrap()
        .get_features()
        .await
        .unwrap_or(0);
    let fixture = Fixture::new().await;

    let log = UpperMode::LogStructured;
    let hybrid = UpperMode::HybridLogStructured;
    exercise_device(&fixture, &ctrl_ring, "copy", false, 0, log).await;
    exercise_device(&fixture, &ctrl_ring, "copy-hybrid", false, 0, hybrid).await;
    if features & ublk_caps::ZERO_COPY_FLAGS != ublk_caps::ZERO_COPY_FLAGS {
        eprintln!("skipping zero-copy half: kernel lacks ublk auto buffer registration");
        return;
    }
    // A log-structured upper takes writes through bounce memory; hybrid and
    // sparse uppers write them straight from the request.
    exercise_device(&fixture, &ctrl_ring, "zero-copy", true, 0, log).await;
    exercise_device(&fixture, &ctrl_ring, "zero-copy-hybrid", true, 0, hybrid).await;
    let sparse = UpperMode::Sparse;
    exercise_device(&fixture, &ctrl_ring, "zero-copy-sparse", true, 0, sparse).await;
    // Direct-I/O layer and upper files, read and written straight from the
    // request where the alignment allows and through bounce memory where it
    // does not.
    for (name, mode) in [
        ("zero-copy-direct", log),
        ("zero-copy-hybrid-direct", hybrid),
    ] {
        exercise_device(&fixture, &ctrl_ring, name, true, IO_ENGINE_LIBAIO, mode).await;
    }
    // With decompression workers, overlapping reads of the compressed layer
    // are decoded on the pool; in zero-copy mode the workers also copy the
    // data into the request. The pool is process-wide, so this comes last.
    overlaybd::zfile::configure_decompress_workers(2);
    exercise_device(&fixture, &ctrl_ring, "copy-workers", false, 0, hybrid).await;
    exercise_device(&fixture, &ctrl_ring, "zero-copy-workers", true, 0, hybrid).await;
}
