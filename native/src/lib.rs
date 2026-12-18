//! Beacon plugin with the file formats `vortex` and `vortex_nd` for Vortex files.

mod flat;
mod formats;
mod nd;
mod scan;
mod session;
#[cfg(test)]
mod testutil;
mod types;
mod write;

beacon_plugin_sdk::export_plugin!(formats = formats::formats);
