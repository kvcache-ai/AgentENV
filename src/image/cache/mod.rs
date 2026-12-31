//! Node-local OverlayBD image cache, exact reference tracking, and GC.

mod gc;
mod reference;
mod service;
mod state;

pub(crate) use reference::ImageReferenceRecord;
#[cfg(test)]
pub(crate) use service::OverlaybdLayerLocation;
pub(crate) use service::{
    attach_local_layer_locations, ConversionHold, ImageCacheService, OverlaybdLayerStore,
    RuntimeImageOwner,
};
