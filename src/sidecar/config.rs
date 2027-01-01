//! Table properties that enable sidecar sections. Every flag defaults to off.

use std::collections::HashMap;

/// Enable per-file index data (`fn(predicate) => rows`).
pub const PROP_SIDECAR_INDEX_DATA: &str = "ext.sidecar.index-data";
/// Enable per-file X-ray maps (`fn(column, rows) => byte offsets`).
pub const PROP_SIDECAR_XRAY: &str = "ext.sidecar.xray";
/// Enable per-file mergeable column statistics.
pub const PROP_SIDECAR_STATISTICS: &str = "ext.sidecar.statistics";
/// Target compressed size of one index-data block, in bytes.
pub const PROP_SIDECAR_BLOCK_BYTES: &str = "ext.sidecar.block-bytes";

/// Default block size from the Floe sidecar design: 256 KiB.
pub const DEFAULT_SIDECAR_BLOCK_BYTES: u32 = 256 * 1024;

/// Sidecar flags stored on the base table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SidecarConfig {
    /// Build and probe per-file index data.
    pub index_data: bool,
    /// Build and read X-ray byte-offset maps.
    pub xray: bool,
    /// Build and merge column statistics.
    pub statistics: bool,
    /// Target compressed bytes of one index-data block.
    pub block_bytes: u32,
}

impl Default for SidecarConfig {
    fn default() -> Self {
        Self {
            index_data: false,
            xray: false,
            statistics: false,
            block_bytes: DEFAULT_SIDECAR_BLOCK_BYTES,
        }
    }
}

impl SidecarConfig {
    /// Parse table properties. Unknown or missing values keep the default (off).
    pub fn from_properties(properties: &HashMap<String, String>) -> Self {
        let mut cfg = Self {
            index_data: parse_flag(properties.get(PROP_SIDECAR_INDEX_DATA)),
            xray: parse_flag(properties.get(PROP_SIDECAR_XRAY)),
            statistics: parse_flag(properties.get(PROP_SIDECAR_STATISTICS)),
            ..Self::default()
        };
        if let Some(raw) = properties.get(PROP_SIDECAR_BLOCK_BYTES)
            && let Ok(n) = raw.parse::<u32>()
            && n > 0
        {
            cfg.block_bytes = n;
        }
        cfg
    }

    /// Whether any sidecar section should be written or read.
    pub fn any_enabled(&self) -> bool {
        self.index_data || self.xray || self.statistics
    }

    /// Property pairs written by [`crate::sidecar::SidecarManager::set_config`].
    pub fn to_properties(&self) -> Vec<(String, String)> {
        vec![
            (PROP_SIDECAR_INDEX_DATA.to_string(), self.index_data.to_string()),
            (PROP_SIDECAR_XRAY.to_string(), self.xray.to_string()),
            (PROP_SIDECAR_STATISTICS.to_string(), self.statistics.to_string()),
            (PROP_SIDECAR_BLOCK_BYTES.to_string(), self.block_bytes.to_string()),
        ]
    }
}

fn parse_flag(value: Option<&String>) -> bool {
    matches!(value.map(|s| s.trim().to_ascii_lowercase()).as_deref(), Some("true" | "1" | "yes"))
}
