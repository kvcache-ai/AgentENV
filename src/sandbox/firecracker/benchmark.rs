//! Admission for a dedicated Firecracker benchmark worker.
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use tokio::sync::{OnceCell, Semaphore, SemaphorePermit};
use tracing::info;

use crate::sandbox::envd::EnvdInstance;

static AVAILABLE: Semaphore = Semaphore::const_new(1);

/// Hold until the VMM exits, including detached teardown and error paths.
pub(super) struct Slot {
    _permit: SemaphorePermit<'static>,
    prepared: OnceCell<()>,
}

impl Slot {
    pub fn acquire() -> Result<Self> {
        let permit = AVAILABLE
            .try_acquire()
            .context("benchmark worker already occupied")?;
        Ok(Self {
            _permit: permit,
            prepared: OnceCell::new(),
        })
    }

    pub async fn prepare(&self, envd: &EnvdInstance) -> Result<()> {
        self.prepared
            .get_or_try_init(|| async {
                let binary = std::env::current_exe()?.with_file_name("benchmark-pretouch");
                ensure!(
                    binary.is_file(),
                    "missing benchmark-pretouch next to server"
                );
                let (ns, rss_kib, faults) =
                    tokio::time::timeout(Duration::from_secs(30), envd.benchmark_pretouch(binary))
                        .await
                        .context("benchmark pre-touch timed out")??;
                info!(ns, rss_kib, faults, "benchmark guest pre-touch complete");
                Ok::<_, anyhow::Error>(())
            })
            .await?;
        Ok(())
    }
}
