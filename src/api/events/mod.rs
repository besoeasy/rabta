//! Event endpoints: publish, list, count, get-one, and size.
//!
//! The implementation lives in cohesive submodules; this module is the map
//! and re-exports everything that is public at `crate::api::events::*`.

mod body;
mod count;
mod etag;
mod event_get;
mod list;
mod publish;
mod query;
#[cfg(test)]
mod tests;

// Re-exports keep every item at its historical `crate::api::events::*` path.
#[allow(unused_imports)]
pub use self::{
    body::read_body_capped,
    count::{__path_count_get, CountQuery, EventsCountGetParams, count_get},
    event_get::{__path_get_one, __path_size, get_one, size},
    list::{
        __path_list_get, EventsGetParams, ListQuery, compute_query_hash, list_get, list_with_etag,
    },
    publish::{__path_publish, publish, publish_envelope},
};

use axum::response::{IntoResponse, Response};

use crate::error::ApiResult;

type Connection = rusqlite::Connection;

pub fn run<T: IntoResponse>(r: ApiResult<T>) -> Response {
    match r {
        Ok(x) => x.into_response(),
        Err(e) => e.into_response(),
    }
}
