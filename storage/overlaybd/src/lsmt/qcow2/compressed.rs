use super::bytes;
use crate::io::virtual_file::VirtualFile;
use anyhow::{bail, ensure, Result};
use async_trait::async_trait;
use bytes::Bytes;
use std::ops::Range;
use std::sync::Arc;

/// Keep ordinary physical offsets unchanged. Each compressed descriptor gets
/// one decoded slot after EOF, so even merged mappings can use normal pread.
pub(super) struct Qcow2File {
    pub(super) source: Arc<dyn VirtualFile>,
    pub(super) decoded: Range<u64>,
    pub(super) cluster: u64,
    pub(super) compressed: Vec<(u64, usize)>,
    pub(super) zstd: bool,
}

impl Qcow2File {
    async fn decode(&self, slot: usize) -> Result<Vec<u8>> {
        let (off, len) = self.compressed[slot];
        let input = bytes(self.source.as_ref(), off, len).await?;
        let size = self.cluster as usize;
        // The final sector can contain the beginning of another stream.
        if self.zstd {
            let n = zstd::zstd_safe::find_frame_compressed_size(&input)
                .map_err(|_| anyhow::anyhow!("invalid QCOW2 zstd frame"))?;
            let data = zstd::bulk::decompress(&input[..n], size)?;
            ensure!(data.len() == size, "invalid QCOW2 zstd cluster size");
            Ok(data)
        } else {
            let mut data = vec![0; size + 1];
            let mut decoder = flate2::Decompress::new(false);
            let status = decoder.decompress(&input, &mut data, flate2::FlushDecompress::Finish)?;
            ensure!(
                status == flate2::Status::StreamEnd && decoder.total_out() == self.cluster,
                "invalid QCOW2 deflate cluster"
            );
            data.truncate(size);
            Ok(data)
        }
    }
}

#[async_trait]
impl VirtualFile for Qcow2File {
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.decoded.end)
    }

    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let mut data = vec![0; len];
        let n = self.read_at_into(offset, &mut data).await?;
        data.truncate(n);
        Ok(data.into())
    }

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if offset >= self.decoded.end {
            return Ok(0);
        }
        if !self.decoded.contains(&offset) {
            let n = dst.len().min((self.decoded.start - offset) as usize);
            return self.source.read_at_into(offset, &mut dst[..n]).await;
        }
        let mut pos = offset - self.decoded.start;
        let mut done = 0;
        while done < dst.len() && pos / self.cluster < self.compressed.len() as u64 {
            let data = self.decode((pos / self.cluster) as usize).await?;
            let from = (pos % self.cluster) as usize;
            let n = (dst.len() - done).min(data.len() - from);
            dst[done..done + n].copy_from_slice(&data[from..from + n]);
            done += n;
            pos += n as u64;
        }
        Ok(done)
    }

    async fn write_at(&self, _: u64, _: &[u8]) -> Result<usize> {
        bail!("read-only QCOW2 layer")
    }
}
