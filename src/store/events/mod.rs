//! Event store: envelope verification, writes and counters, and listing queries.

mod envelope;
mod query;
mod write;

#[cfg(test)]
mod tests;

pub use envelope::{ParsedEvent, parse_and_verify};
pub use query::{
    ListFilters, ListedRow, TimeRange, build_predicate, decode_cursor, encode_cursor, list_sql,
    live_clause, run_count, run_list,
};
// Kept at this path for the module's API; only used inside `query`.
#[allow(unused_imports)]
pub use query::{SqlParam, next_bind};
pub use write::{
    committed_event_version, current_event_version, delete_events, event_exists, insert_event,
    new_claim_bytes, seed_event_version,
};
// Kept at this path for the module's API; only used inside `write`.
#[allow(unused_imports)]
pub use write::{EVENT_STATE_VERSION, bump_event_version};
