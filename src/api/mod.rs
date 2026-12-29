mod impls;
mod internal_auth;
mod metrics;
mod proxy;
pub mod server;
mod snapshot_placement;
mod team_keys;

pub use impls::ApiImpl;

#[cfg(all(test, feature = "dashboard"))]
pub(crate) use impls::{
    template::tests::{test_api, TEST_API_KEY},
    tenancy_tests::team_key,
};
