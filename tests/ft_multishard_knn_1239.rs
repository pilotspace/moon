//! moon#1239: a KNN `FT.SEARCH` answers the same bytes at every shard count.
//!
//! The multi-shard scatter dropped every clause it did not carry: `LIMIT`,
//! the `@field`, `RANGE` and `SESSION` were ignored, a shard's error became an
//! empty or partial page, and `FILTER` was refused.
//!
//! Each query runs at `--shards 1`, `2` and `4`; the multi-shard replies must
//! be byte-identical to the one-shard reply, which is itself checked against
//! the expected keys. Distances are distinct, so the order is determined.
//!
//! Red on `1f42e0f`: every test, first at `--shards 2`.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test ft_multishard_knn_1239`.

mod common;

use std::process::Command;

const SHARD_COUNTS: [usize; 3] = [1, 2, 4];
const DOCS: usize = 12;
/// 16 ASCII bytes: one FLOAT32 DIM 4 vector.
const QUERY_VEC: &str = "000A000A000A000A";

/// The `i`-th nearest vector to [`QUERY_VEC`], with no two alike.
fn nth_vector(i: usize) -> String {
    (0..4)
        .map(|j| format!("00{}A", char::from(b'0' + (3 * i + j) as u8)))
        .collect()
}

fn spawn(dir: &std::path::Path, shards: usize) -> (common::ServerGuard, common::Conn) {
    std::fs::create_dir_all(dir).expect("create test dir");
    let bin = common::find_moon_binary();
    let (guard, port) = common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", &shards.to_string()])
            .args(["--appendonly", "no", "--save", ""])
            .args(["--disk-free-min-pct", "0"])
            .stdout(common::server_stderr(dir))
            .stderr(common::server_stderr(dir))
            .spawn()
            .expect("spawn moon")
    });
    (guard, common::Conn::open(port))
}

/// `d:<i>` is the `i`-th nearest by `vec` and the `i`-th farthest by `alt`.
fn seed(c: &mut common::Conn) {
    let mut create = vec![
        "FT.CREATE",
        "idx",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "d:",
        "SCHEMA",
    ];
    for field in ["vec", "alt"] {
        create.extend([field, "VECTOR", "HNSW", "6", "TYPE", "FLOAT32"]);
        create.extend(["DIM", "4", "DISTANCE_METRIC", "L2"]);
    }
    let r = c.send(&create);
    assert!(r.starts_with("+OK"), "FT.CREATE: {r:?}");
    for i in 0..DOCS {
        let (key, n) = (format!("d:{i}"), i.to_string());
        let (vec, alt) = (nth_vector(i), nth_vector(DOCS - 1 - i));
        let lang = ["en", "fr", "de"][i % 3];
        let r = c.send(&[
            "HSET", &key, "vec", &vec, "alt", &alt, "lang", lang, "n", &n,
        ]);
        assert_eq!(r, ":4\r\n", "HSET {key}");
    }
}

/// Every command's raw reply, in order, on a fresh server.
fn answers(tag: &str, shards: usize, cmds: &[Vec<&str>]) -> Vec<String> {
    let dir = common::unique_test_dir(&format!("fix1239-{tag}-s{shards}"));
    let (guard, mut c) = spawn(&dir, shards);
    seed(&mut c);
    let out = cmds.iter().map(|q| c.send(q)).collect();
    drop(c);
    drop(guard);
    let _ = std::fs::remove_dir_all(&dir);
    out
}

/// Assert the replies are the same bytes at every shard count; return them.
fn same_at_every_shard_count(tag: &str, cmds: &[Vec<&str>]) -> Vec<String> {
    let one = answers(tag, 1, cmds);
    for &shards in &SHARD_COUNTS[1..] {
        let many = answers(tag, shards, cmds);
        for ((cmd, want), got) in cmds.iter().zip(&one).zip(&many) {
            assert_eq!(got, want, "shards={shards}: {cmd:?}");
        }
    }
    one
}

/// The leading count and the `d:` keys of a reply, in reply order.
fn page(reply: &str) -> (usize, Vec<usize>) {
    assert!(reply.starts_with('*'), "not a result: {reply:?}");
    let mut lines = reply.split("\r\n").skip(1);
    let total = lines.next().and_then(|l| l[1..].parse().ok());
    let keys = lines.filter_map(|l| l.strip_prefix("d:")?.parse().ok());
    (total.expect("count"), keys.collect())
}

fn search<'a>(query: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
    let mut cmd = vec!["FT.SEARCH", "idx", query];
    cmd.extend_from_slice(extra);
    cmd.extend(["PARAMS", "2", "q", QUERY_VEC]);
    cmd
}

/// Run `(query, extra args, total, keys)` rows and check both halves.
fn check(tag: &str, rows: &[(&str, &[&str], usize, &[usize])]) {
    let cmds: Vec<_> = rows.iter().map(|r| search(r.0, r.1)).collect();
    let one = same_at_every_shard_count(tag, &cmds);
    for ((query, extra, total, keys), reply) in rows.iter().zip(&one) {
        assert_eq!(
            page(reply),
            (*total, keys.to_vec()),
            "--shards 1 {query:?} {extra:?}"
        );
    }
}

const KNN: &str = "*=>[KNN 6 @vec $q]";

#[test]
fn limit_pages_the_merged_result() {
    check(
        "limit",
        &[
            (KNN, &[], 6, &[0, 1, 2, 3, 4, 5]),
            (KNN, &["LIMIT", "0", "2"], 6, &[0, 1]),
            (KNN, &["LIMIT", "2", "3"], 6, &[2, 3, 4]),
            (KNN, &["LIMIT", "4", "10"], 6, &[4, 5]),
            (KNN, &["LIMIT", "0", "0"], 6, &[]),
            (KNN, &["LIMIT", "9", "2"], 6, &[]),
            // More than every shard holds.
            ("*=>[KNN 50 @vec $q]", &["LIMIT", "10", "5"], 12, &[10, 11]),
        ],
    );
}

#[test]
fn the_named_field_is_searched() {
    check(
        "field",
        &[
            ("*=>[KNN 3 @vec $q]", &[], 3, &[0, 1, 2]),
            ("*=>[KNN 3 @alt $q]", &[], 3, &[11, 10, 9]),
            ("*=>[KNN 3 @alt $q]", &["LIMIT", "1", "1"], 3, &[10]),
            ("@lang:{fr}=>[KNN 3 @alt $q]", &[], 3, &[10, 7, 4]),
        ],
    );
}

#[test]
fn range_cuts_the_merged_result() {
    // Squared L2 from the query: d:3 is at 1.74, d:4 at 2.87.
    check(
        "range",
        &[
            (KNN, &["RANGE", "2.0"], 4, &[0, 1, 2, 3]),
            (KNN, &["RANGE", "2.0", "LIMIT", "1", "2"], 4, &[1, 2]),
            (KNN, &["RANGE", "-1"], 0, &[]),
        ],
    );
}

/// `FILTER`, alone and beside an inline prefilter: both conditions hold.
#[test]
fn filter_is_honoured_and_combined_with_the_inline_prefilter() {
    let fr = ["FILTER", "@lang:{fr}"];
    check(
        "filter",
        &[
            (KNN, &fr, 4, &[1, 4, 7, 10]),
            ("@n:[4 9]=>[KNN 6 @vec $q]", &fr, 2, &[4, 7]),
            ("@lang:{en}=>[KNN 6 @vec $q]", &fr, 0, &[]),
            (
                KNN,
                &["FILTER", "@lang:{fr}", "LIMIT", "1", "2"],
                4,
                &[4, 7],
            ),
        ],
    );
    let unreadable = [
        search(KNN, &["FILTER", "@n:[abc def]"]),
        search("@n:[abc def]=>[KNN 6 @vec $q]", &fr),
    ];
    for reply in same_at_every_shard_count("badfilter", &unreadable) {
        assert_eq!(reply, "-ERR invalid FILTER expression\r\n");
    }
}

/// A query no shard can run is its error, not an empty page.
#[test]
fn a_shard_error_is_the_reply() {
    let mut unknown_index = search(KNN, &[]);
    unknown_index[1] = "nope";
    let mut short_vector = search(KNN, &[]);
    *short_vector.last_mut().expect("vector") = "000A";
    let cmds = [
        unknown_index,
        search("*=>[KNN 3 @nope $q]", &[]),
        short_vector,
    ];
    for (reply, cmd) in same_at_every_shard_count("error", &cmds).iter().zip(&cmds) {
        assert!(reply.starts_with('-'), "{cmd:?}: {reply:?}");
    }
}

/// A session is never shown a document twice, wherever its key lives: eight
/// keys, so both the coordinator and another shard own some of them.
#[test]
fn a_session_is_not_shown_a_document_twice() {
    let sessions: Vec<String> = (0..8).map(|i| format!("sess:{i}")).collect();
    let mut cmds = Vec::new();
    let mut want: Vec<(usize, Vec<usize>)> = Vec::new();
    for s in &sessions {
        // The whole top 3 is recorded, not only the page shown.
        cmds.push(search(
            "*=>[KNN 3 @vec $q]",
            &["SESSION", s, "LIMIT", "0", "1"],
        ));
        want.push((3, vec![0]));
        cmds.push(search(KNN, &["SESSION", s]));
        want.push((3, vec![3, 4, 5]));
        cmds.push(search(KNN, &["SESSION", s]));
        want.push((0, vec![]));
        // RANGE cuts first: d:6 and on are out of reach and stay unseen.
        cmds.push(search(
            "*=>[KNN 8 @vec $q]",
            &["SESSION", s, "RANGE", "2.0"],
        ));
        want.push((0, vec![]));
        cmds.push(search("*=>[KNN 8 @vec $q]", &["SESSION", s]));
        want.push((2, vec![6, 7]));
    }
    let searches = cmds.len();
    cmds.extend(sessions.iter().map(|s| vec!["ZCARD", s.as_str()]));
    // A key of another type filters nothing and is left alone.
    cmds.push(vec!["SET", "sess:str", "v"]);
    for _ in 0..2 {
        cmds.push(search("*=>[KNN 2 @vec $q]", &["SESSION", "sess:str"]));
    }
    cmds.push(vec!["GET", "sess:str"]);

    let one = same_at_every_shard_count("session", &cmds);
    for ((reply, want), cmd) in one.iter().zip(&want).zip(&cmds) {
        assert_eq!(&page(reply), want, "--shards 1 {cmd:?}");
    }
    let rest = &one[searches..];
    assert!(rest[..8].iter().all(|r| r == ":8\r\n"), "{rest:?}");
    assert_eq!(page(&rest[9]), (2, vec![0, 1]));
    assert_eq!(page(&rest[10]), (2, vec![0, 1]));
    assert_eq!(rest[11], "$1\r\nv\r\n");
}

/// The two halves together: a deleted or expired document frees its place in
/// the top k, and the page after it, on every shard count.
#[test]
fn a_removed_document_frees_its_place_in_the_page() {
    let limit = ["LIMIT", "0", "3"];
    let cmds = [
        vec!["DEL", "d:0"],
        vec!["PEXPIRE", "d:2", "-1"],
        search(KNN, &limit),
        search("*=>[KNN 6 @alt $q]", &limit),
    ];
    let one = same_at_every_shard_count("removed", &cmds);
    assert_eq!(page(&one[2]), (6, vec![1, 3, 4]));
    assert_eq!(page(&one[3]), (6, vec![11, 10, 9]));
}
