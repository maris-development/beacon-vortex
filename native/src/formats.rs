//! The file formats that the plugin exports.

use std::collections::HashMap;
use std::sync::Arc;

use beacon_plugin_sdk::datafusion::error::Result;
use beacon_plugin_sdk::file_format::{FormatFactory, FormatReader, OutputKind};

use crate::flat::VortexReader;
use crate::nd::VortexNdReader;

/// The file extension of both formats. `STORED AS` selects the format by its name.
const EXTENSION: &str = "vortex";

/// The `vortex` format: flat Vortex files.
#[derive(Debug)]
pub struct VortexFormat;

impl FormatFactory for VortexFormat {
    fn name(&self) -> &str {
        "vortex"
    }

    fn extensions(&self) -> Vec<String> {
        vec![EXTENSION.to_string()]
    }

    fn output_kind(&self) -> OutputKind {
        OutputKind::Flat
    }

    fn can_write(&self) -> bool {
        true
    }

    fn content_type(&self) -> &str {
        "application/vnd.vortex"
    }

    fn create(&self, _options: &HashMap<String, String>) -> Result<Arc<dyn FormatReader>> {
        Ok(Arc::new(VortexReader::new()))
    }
}

/// The `vortex_nd` format: Vortex files with `beacon.nd` columns.
#[derive(Debug)]
pub struct VortexNdFormat;

impl FormatFactory for VortexNdFormat {
    fn name(&self) -> &str {
        "vortex_nd"
    }

    fn extensions(&self) -> Vec<String> {
        vec![EXTENSION.to_string()]
    }

    fn output_kind(&self) -> OutputKind {
        OutputKind::Nd
    }

    fn create(&self, _options: &HashMap<String, String>) -> Result<Arc<dyn FormatReader>> {
        Ok(Arc::new(VortexNdReader::new()))
    }
}

/// Returns every file format of the plugin.
pub fn formats() -> Vec<Arc<dyn FormatFactory>> {
    vec![Arc::new(VortexFormat), Arc::new(VortexNdFormat)]
}

#[cfg(test)]
mod tests {
    use beacon_plugin_sdk::file_format::OutputKind;

    use super::formats;

    #[test]
    fn the_plugin_has_two_formats() {
        let formats = formats();
        let info: Vec<_> = formats
            .iter()
            .map(|f| {
                (
                    f.name().to_string(),
                    f.extensions(),
                    f.output_kind(),
                    f.can_write(),
                )
            })
            .collect();
        assert_eq!(
            info,
            [
                (
                    "vortex".to_string(),
                    vec!["vortex".to_string()],
                    OutputKind::Flat,
                    true
                ),
                (
                    "vortex_nd".to_string(),
                    vec!["vortex".to_string()],
                    OutputKind::Nd,
                    false
                ),
            ]
        );
        assert_eq!(formats[0].content_type(), "application/vnd.vortex");
        assert!(formats[0].table_function_args().is_empty());
    }
}
