// SPDX-License-Identifier: Apache-2.0
//! `stair-mcp`: an MCP server over stdio that reaches Stair only through the Table API (P16.1 D1).

pub mod api;
pub mod catalog;
pub mod config;
pub mod metrics;
pub mod server;
pub mod surface;
pub mod tools;
pub mod wrap;

pub use server::Server;
