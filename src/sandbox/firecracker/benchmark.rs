//! Admission for a dedicated Firecracker benchmark worker.
use anyhow::{Context, Result};
use tokio::sync::{Semaphore, SemaphorePermit};

static AVAILABLE: Semaphore = Semaphore::const_new(1);

/// Hold until the VMM exits, including detached teardown and error paths.
pub(super) struct Slot {
    _permit: SemaphorePermit<'static>,
}

impl Slot {
    pub fn acquire() -> Result<Self> {
        let permit = AVAILABLE
            .try_acquire()
            .context("benchmark worker already occupied")?;
        Ok(Self { _permit: permit })
    }
}
