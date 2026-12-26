//! DOM (Depth of Market) service.

mod service;
mod types;

#[cfg(test)]
mod tests;

pub use service::DXLinkDepthOfMarket;
pub use types::{DomAcceptConfig, DomConfig, DomDataFormat, DomOptions, DomOrder, DomParameters};
