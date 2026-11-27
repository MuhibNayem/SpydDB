//! Where a statement runs, when a server is one of several.
//!
//! A SpydDB process is either standalone, the primary of a replicated
//! collection, or a replica of one. A replica applies the primary's writes but
//! cannot accept its own, so a statement has to be *routed* rather than merely
//! accepted: a read can be answered from the replica's local state, and a write
//! has to be refused with an address the client can retry, or it would silently
//! diverge.
//!
//! # What a replica read promises
//!
//! Serving a read locally is *eventual* consistency: the replica may be behind
//! the primary by whatever has not arrived yet. That is a public promise, so it
//! is never implicit — a statement asks for it with `consistency eventual`, and
//! the analyzer only accepts that level where the promise holds. Everything
//! else is refused on a replica rather than answered from stale state, because
//! a stale answer that the client believes is current is worse than an error.
//!
//! # What a standalone server does
//!
//! A server with no replication role answers everything itself. The route is
//! decided once, from a role that does not change while the server runs, so
//! this adds a branch rather than a lock to the statement path.

use std::fmt;

use spyd_core::SpydResult;

/// The replication role of this process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Role {
    /// No replication: this server holds the only copy.
    Standalone,
    /// The primary of a replication group: it accepts writes and reads.
    Primary,
    /// A replica: it applies the primary's writes and answers reads that have
    /// opted into eventual consistency.
    Replica {
        /// Where clients send a write: the primary's SpydWire address, when it
        /// is known. Reported so a refused write tells a client where to go
        /// rather than only that it failed.
        primary: Option<String>,
    },
}

impl Role {
    /// Whether this process accepts writes of its own.
    pub fn accepts_writes(&self) -> bool {
        matches!(self, Role::Standalone | Role::Primary)
    }

    /// Whether this process is a replica.
    pub fn is_replica(&self) -> bool {
        matches!(self, Role::Replica { .. })
    }

    /// Where a write should be sent, when this process cannot take one.
    pub fn primary_address(&self) -> Option<&str> {
        match self {
            Role::Replica { primary } => primary.as_deref(),
            _ => None,
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Role::Standalone => formatter.write_str("standalone"),
            Role::Primary => formatter.write_str("primary"),
            Role::Replica {
                primary: Some(address),
            } => {
                write!(formatter, "replica (primary {address})")
            }
            Role::Replica { primary: None } => formatter.write_str("replica"),
        }
    }
}

/// What a statement needs from the server that receives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Need {
    /// A statement that changes state.
    Write,
    /// A read whose results must reflect the primary's latest committed state.
    CurrentRead,
    /// A read that accepts whatever the local replica has applied so far.
    EventualRead,
}

impl From<spyd_query::StatementNeed> for Need {
    /// The engine's classification is the router's, so the two cannot disagree
    /// about which statements are writes.
    fn from(need: spyd_query::StatementNeed) -> Need {
        match need {
            spyd_query::StatementNeed::Write => Need::Write,
            spyd_query::StatementNeed::CurrentRead => Need::CurrentRead,
            spyd_query::StatementNeed::EventualRead => Need::EventualRead,
        }
    }
}

/// Where a statement should be answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    /// Answer it here.
    Local,
    /// Refuse it, naming why and where to send it instead.
    Refuse { message: String },
}

/// Decide where a statement runs.
///
/// The decision is a pure function of the role and what the statement needs, so
/// it is testable without a socket, a cluster or a running server.
pub fn route(role: &Role, need: Need) -> SpydResult<Route> {
    match (role, need) {
        // A standalone server or a primary answers everything.
        (Role::Standalone | Role::Primary, _) => Ok(Route::Local),
        // A replica answers a read that opted into eventual consistency from
        // its own state. This is the whole of the replica read path: the local
        // engine applies the primary's writes, so a local read sees them.
        (Role::Replica { .. }, Need::EventualRead) => Ok(Route::Local),
        // A read that did not opt in is refused rather than answered stale.
        (Role::Replica { primary }, Need::CurrentRead) => Ok(Route::Refuse {
            message: match primary {
                Some(address) => format!(
                    "this server is a replica and may be behind the primary; \
                     a read that needs the latest committed state must be sent to \
                     {address}, or written with `consistency eventual` to accept \
                     this replica's state"
                ),
                None => "this server is a replica and may be behind the primary; \
                         a read that needs the latest committed state is refused here, \
                         and `consistency eventual` accepts this replica's state"
                    .to_owned(),
            },
        }),
        // A replica cannot accept a write at all: taking one would diverge from
        // the primary instead of failing.
        (Role::Replica { primary }, Need::Write) => Ok(Route::Refuse {
            message: match primary {
                Some(address) => format!(
                    "this server is a replica and does not accept writes; \
                     send it to the primary at {address}"
                ),
                None => "this server is a replica and does not accept writes; \
                         send it to the primary"
                    .to_owned(),
            },
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replica(primary: Option<&str>) -> Role {
        Role::Replica {
            primary: primary.map(str::to_owned),
        }
    }

    #[test]
    fn a_standalone_server_answers_everything() {
        for need in [Need::Write, Need::CurrentRead, Need::EventualRead] {
            assert_eq!(
                route(&Role::Standalone, need).unwrap(),
                Route::Local,
                "a standalone server refused {need:?}"
            );
        }
    }

    #[test]
    fn a_primary_answers_everything() {
        for need in [Need::Write, Need::CurrentRead, Need::EventualRead] {
            assert_eq!(
                route(&Role::Primary, need).unwrap(),
                Route::Local,
                "a primary refused {need:?}"
            );
        }
    }

    #[test]
    fn a_replica_answers_an_eventual_read_from_its_own_state() {
        assert_eq!(
            route(&replica(Some("10.0.0.1:5433")), Need::EventualRead).unwrap(),
            Route::Local
        );
    }

    #[test]
    fn a_replica_refuses_a_read_that_needs_the_primary_and_says_where() {
        let Route::Refuse { message } =
            route(&replica(Some("10.0.0.1:5433")), Need::CurrentRead).unwrap()
        else {
            panic!("a replica answered a read that needs the primary");
        };
        assert!(message.contains("10.0.0.1:5433"), "{message}");
        assert!(message.contains("consistency eventual"), "{message}");
    }

    #[test]
    fn a_replica_refuses_a_write_rather_than_diverging() {
        let Route::Refuse { message } =
            route(&replica(Some("10.0.0.1:5433")), Need::Write).unwrap()
        else {
            panic!("a replica accepted a write");
        };
        assert!(message.contains("does not accept writes"), "{message}");
        assert!(message.contains("10.0.0.1:5433"), "{message}");
    }

    #[test]
    fn a_replica_without_a_known_primary_still_refuses_clearly() {
        for need in [Need::Write, Need::CurrentRead] {
            let Route::Refuse { message } = route(&replica(None), need).unwrap() else {
                panic!("a replica answered {need:?} with no primary known");
            };
            assert!(!message.contains("None"), "{message}");
            assert!(!message.is_empty(), "{message}");
        }
    }

    #[test]
    fn a_role_reports_whether_it_takes_writes() {
        assert!(Role::Standalone.accepts_writes());
        assert!(Role::Primary.accepts_writes());
        assert!(!replica(None).accepts_writes());
        assert!(replica(None).is_replica());
    }
}
