pub mod cache;
pub mod local;
#[cfg(feature = "full")]
pub mod oss;
#[cfg(feature = "full")]
pub mod registryfs_v2;
pub mod switch;
pub mod tar;
