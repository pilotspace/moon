//! `MODULE` — the container Redis clients call on connect to feature-detect.
//!
//! moon has no module system, and is unlikely to grow one: the whole point of
//! the design is a single process with no dynamically loaded C. `MODULE LIST`
//! is still *worth answering* — a client that probes it on connect reads
//! `-ERR unknown command` as a broken server (moon#636), and search clients
//! look there for the version of the engine behind `FT.*`.
//!
//! Every reply below was captured from redis-server 8.6.1 on 2026-08-23. The
//! loader subcommands reuse redis's own refusal text verbatim rather than
//! inventing a moon-specific one: redis ships with `enable-module-command no`,
//! so that message is what a stock server answers, and it already says the
//! only true thing — this server will not load a module for you.

use bytes::Bytes;

use crate::protocol::Frame;

use crate::command::helpers::extract_bytes;

/// redis's refusal when `enable-module-command` is not set. moon has no such
/// option because it has no loader, so this is the permanent answer.
const NOT_ALLOWED: &[u8] = b"ERR MODULE command not allowed. If the enable-module-command option is set to \"local\", you can run it from a local connection, otherwise you need to set this option in the configuration file, and then restart the server.";

/// The search module version moon's built-in `FT.*` engine reports itself as.
///
/// Clients gate on this number before they send a first `FT.*` command: RedisVL
/// up to 0.5 (which Mem0 pins) refuses a server whose `search` is absent or
/// below 2.6.0. 2.6.0 is also the newest claim moon can make: later versions
/// advertise index types and commands it does not have, and clients switch on
/// those (RedisVL tries SVS-VAMANA from 2.8.10).
#[cfg(feature = "text-index")]
const SEARCH_COMPAT_VERSION: i64 = 20_600;

/// `MODULE LIST`: nothing is ever loaded, but the built-in search engine
/// answers under the name clients look for. Empty in a build without it.
fn builtin_modules() -> Vec<Frame> {
    #[cfg(feature = "text-index")]
    {
        let bulk = |s: &'static [u8]| Frame::BulkString(Bytes::from_static(s));
        vec![Frame::Array(
            vec![
                bulk(b"name"),
                bulk(b"search"),
                bulk(b"ver"),
                Frame::Integer(SEARCH_COMPAT_VERSION),
                bulk(b"path"),
                bulk(b""),
                bulk(b"args"),
                Frame::Array(Vec::new().into()),
            ]
            .into(),
        )]
    }
    #[cfg(not(feature = "text-index"))]
    Vec::new()
}

/// `MODULE <subcommand> [<arg> ...]`
pub fn module(args: &[Frame]) -> Frame {
    // `MODULE` bare is an arity error on the CONTAINER, not an unknown
    // subcommand — a distinction redis makes and clients read.
    let Some(sub) = args.first().and_then(extract_bytes) else {
        return Frame::Error(Bytes::from_static(
            b"ERR wrong number of arguments for 'module' command",
        ));
    };

    if sub.eq_ignore_ascii_case(b"LIST") {
        // Arity 2 exactly: `MODULE LIST foo` is an error on the SUBCOMMAND,
        // named `module|list`, not on the container.
        if args.len() != 1 {
            return Frame::Error(Bytes::from_static(
                b"ERR wrong number of arguments for 'module|list' command",
            ));
        }
        return Frame::Array(builtin_modules().into());
    }

    if sub.eq_ignore_ascii_case(b"LOAD")
        || sub.eq_ignore_ascii_case(b"LOADEX")
        || sub.eq_ignore_ascii_case(b"UNLOAD")
    {
        return Frame::Error(Bytes::from_static(NOT_ALLOWED));
    }

    if let Some(help) = crate::command::help_text::help_if_requested("MODULE", sub) {
        return help;
    }

    crate::command::helpers::err_unknown_subcommand("MODULE", sub)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &[u8]) -> Frame {
        Frame::BulkString(Bytes::copy_from_slice(s))
    }

    #[test]
    fn module_list_names_the_built_in_search_engine_and_nothing_else() {
        let expected = usize::from(cfg!(feature = "text-index"));
        // Case-insensitive, like every other subcommand.
        for sub in [&b"LIST"[..], b"list"] {
            match module(&[b(sub)]) {
                Frame::Array(a) => assert_eq!(a.len(), expected),
                other => panic!("MODULE LIST must be an array, got {other:?}"),
            }
        }
        #[cfg(feature = "text-index")]
        if let Frame::Array(a) = module(&[b(b"LIST")]) {
            let Frame::Array(ref m) = a[0] else {
                panic!("one flat entry per module")
            };
            assert_eq!(m[1], b(b"search"));
            assert_eq!(m[3], Frame::Integer(20_600));
        }
    }

    /// The control that stops this container from answering `MODULE LIST` to
    /// everything. redis distinguishes three failures here and so must moon:
    /// a bare container (container arity), a subcommand given extra args
    /// (SUBCOMMAND arity, named `module|list`), and an unknown subcommand.
    #[test]
    fn module_distinguishes_its_three_refusals() {
        assert_eq!(
            module(&[]),
            Frame::Error(Bytes::from_static(
                b"ERR wrong number of arguments for 'module' command"
            ))
        );
        assert_eq!(
            module(&[b(b"LIST"), b(b"extra")]),
            Frame::Error(Bytes::from_static(
                b"ERR wrong number of arguments for 'module|list' command"
            )),
            "an over-long LIST is an error on the subcommand, not the container"
        );
        assert_eq!(
            module(&[b(b"BOGUS")]),
            Frame::Error(Bytes::from(
                "ERR unknown subcommand 'BOGUS'. Try MODULE HELP.".to_string()
            ))
        );
        // The unknown-subcommand reply echoes the CLIENT's casing, as redis's
        // does — it is quoting what was sent, not naming a canonical form.
        assert_eq!(
            module(&[b(b"bOgUs")]),
            Frame::Error(Bytes::from(
                "ERR unknown subcommand 'bOgUs'. Try MODULE HELP.".to_string()
            ))
        );
    }

    #[test]
    fn the_loader_subcommands_are_refused_in_redis_words() {
        for sub in [b"LOAD".as_slice(), b"LOADEX", b"UNLOAD"] {
            let got = module(&[b(sub), b(b"/some/path.so")]);
            assert_eq!(
                got,
                Frame::Error(Bytes::from_static(NOT_ALLOWED)),
                "{} must be refused with redis's own text",
                String::from_utf8_lossy(sub)
            );
        }
    }

    #[test]
    fn module_help_is_an_array() {
        match module(&[b(b"HELP")]) {
            Frame::Array(a) => assert!(!a.is_empty()),
            other => panic!("MODULE HELP must be an array, got {other:?}"),
        }
    }
}
