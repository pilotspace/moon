//! Search indexes over JSON documents (`FT.CREATE ... ON JSON`): what gets
//! indexed, what comes back, and that both outlive a crash and reach a
//! replica, on one shard and on four.
//!
//! The replies are those of Redis 8.12 (RediSearch + RedisJSON), apart from two
//! things Moon does for hashes too: a text search without RETURN also shows
//! `__bm25_score`, and a whole distance is written `9.0`.
//!
//! Pin the binary: `MOON_BIN=<moon> cargo test --test ft_json`.
#![cfg(feature = "text-index")]

mod common;

use std::process::Command;
use std::time::{Duration, Instant};

use common::Conn;

const DOCS: usize = 30;
const SCHEMA: &str = "$.title AS title TEXT NOSTEM $.meta.kind AS kind TAG $.tags[*] AS tags TAG \
     $.n AS n NUMERIC $.v AS v VECTOR FLAT 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2";

fn spawn(dir: &std::path::Path, shards: usize) -> (common::ServerGuard, Conn, u16) {
    spawn_with(dir, shards, &[])
}

fn spawn_with(
    dir: &std::path::Path,
    shards: usize,
    extra: &[&str],
) -> (common::ServerGuard, Conn, u16) {
    std::fs::create_dir_all(dir).expect("create test dir");
    let bin = common::find_moon_binary();
    let (guard, port) = common::spawn_listening_guarded(|port| {
        Command::new(&bin)
            .args(["--port", &port.to_string()])
            .args(["--dir", &dir.to_string_lossy()])
            .args(["--shards", &shards.to_string()])
            .args(["--disk-free-min-pct", "0"])
            .args(["--appendonly", "yes", "--appendfsync", "always"])
            .args(extra)
            .stdout(common::server_stderr(dir))
            .stderr(common::server_stderr(dir))
            .spawn()
            .expect("spawn moon")
    });
    let mut c = Conn::open(port);
    // PING answers before the search engine has loaded.
    let deadline = Instant::now() + Duration::from_secs(30);
    while c.send(&["FT._LIST"]).contains("LOADING") {
        assert!(Instant::now() < deadline, "search never finished loading");
        std::thread::sleep(Duration::from_millis(20));
    }
    (guard, c, port)
}

/// Send a command written as one line; no argument may hold a space.
fn send(c: &mut Conn, line: &str) -> String {
    c.send(&line.split_whitespace().collect::<Vec<_>>())
}

fn create(c: &mut Conn) {
    let reply = send(
        c,
        &format!("FT.CREATE idx ON JSON PREFIX 1 j: SCHEMA {SCHEMA}"),
    );
    assert_eq!(reply, "+OK\r\n");
}

fn doc(i: usize) -> String {
    let kind = ["red", "green", "blue"][i % 3];
    format!(
        r#"{{"title":"note number{i}","meta":{{"kind":"{kind}"}},"tags":["all","t{i}"],"n":{i},"v":[{i},0]}}"#
    )
}

/// Keys of a search, sorted, without the `j:`.
fn found(c: &mut Conn, query: &str) -> Vec<usize> {
    let reply = c.send(&["FT.SEARCH", "idx", query, "NOCONTENT", "LIMIT", "0", "100"]);
    assert!(reply.starts_with('*'), "{query}: {reply}");
    let mut keys: Vec<usize> = reply
        .lines()
        .filter_map(|l| l.strip_prefix("j:"))
        .map(|k| k.parse().expect("numbered key"))
        .collect();
    keys.sort_unstable();
    keys
}

fn where_(keep: impl Fn(usize) -> bool) -> Vec<usize> {
    (0..DOCS).filter(|&i| keep(i)).collect()
}

fn fill(c: &mut Conn, range: std::ops::Range<usize>) {
    for i in range {
        assert_eq!(
            c.send(&["JSON.SET", &format!("j:{i}"), "$", &doc(i)]),
            "+OK\r\n"
        );
    }
}

/// Changes of every kind, after [`fill`].
fn change(c: &mut Conn) {
    // One path of a document, by three commands.
    assert_eq!(
        c.send(&["JSON.SET", "j:3", "$.meta.kind", "\"gold\""]),
        "+OK\r\n"
    );
    send(c, "JSON.NUMINCRBY j:4 $.n 1000");
    c.send(&["JSON.ARRAPPEND", "j:5", "$.tags", "\"late\""]);
    // Gone: the key, the whole document, one indexed value.
    send(c, "DEL j:6");
    send(c, "JSON.DEL j:7");
    send(c, "JSON.DEL j:8 $.n");
    // A value the schema cannot hold takes the document out of the index.
    c.send(&["JSON.SET", "j:9", "$.n", "\"nine\""]);
    // Neither a hash nor a string under the prefix belongs to the index.
    send(c, "HSET j:900 title note kind red n 1");
    send(c, "SET j:901 note");
    // In a transaction whose keys live on different shards.
    c.pipeline(&[
        &["MULTI"],
        &["JSON.SET", "j:10", "$.meta.kind", "\"gold\""],
        &["JSON.SET", "j:11", "$.meta.kind", "\"gold\""],
        &["JSON.SET", "j:12", "$.meta.kind", "\"gold\""],
        &["JSON.SET", "j:13", "$.meta.kind", "\"gold\""],
        &["EXEC"],
    ]);
}

fn verify(c: &mut Conn, ctx: &str) {
    let gone = |i: usize| [6, 7, 9].contains(&i);
    let gold = |i: usize| i == 3 || (10..14).contains(&i);
    assert_eq!(found(c, "@title:note"), where_(|i| !gone(i)), "{ctx}: text");
    assert_eq!(found(c, "@title:number12"), [12], "{ctx}: text");
    assert_eq!(found(c, "@kind:{gold}"), where_(gold), "{ctx}: nested tag");
    assert_eq!(
        found(c, "@kind:{red}"),
        where_(|i| i % 3 == 0 && !gone(i) && !gold(i)),
        "{ctx}: nested tag"
    );
    assert_eq!(
        found(c, "@tags:{late|t29}"),
        [5, 29],
        "{ctx}: array of tags"
    );
    assert_eq!(found(c, "@n:[1000 inf]"), [4], "{ctx}: number");
    assert_eq!(found(c, "@n:[7 11]"), [10, 11], "{ctx}: number");

    // Nearest to 32, whose four bytes are text and so fit a `&str` argument.
    let mut knn = |filter: &str| {
        let query = format!("{filter}=>[KNN 1 @v $q AS d]");
        let args = "PARAMS 2 q Q RETURN 2 n d DIALECT 2".split(' ');
        let args = args.map(|a| if a == "Q" { "\0\0\0B\0\0\0\0" } else { a });
        let args: Vec<&str> = ["FT.SEARCH", "idx", &query]
            .into_iter()
            .chain(args)
            .collect();
        c.send(&args)
    };
    assert_eq!(
        knn("*"),
        "*3\r\n:1\r\n$4\r\nj:29\r\n*4\r\n$1\r\nn\r\n$2\r\n29\r\n$1\r\nd\r\n$3\r\n9.0\r\n",
        "{ctx}: vector"
    );
    assert_eq!(
        knn("@kind:{gold}"),
        "*3\r\n:1\r\n$4\r\nj:13\r\n*4\r\n$1\r\nn\r\n$2\r\n13\r\n$1\r\nd\r\n$5\r\n361.0\r\n",
        "{ctx}: vector with a filter"
    );
}

#[test]
fn documents_are_indexed_and_survive_a_crash() {
    for shards in [1, 4] {
        let dir = common::unique_test_dir("ft_json");
        let (mut guard, mut c, _) = spawn(&dir, shards);
        // Half before the index exists, half after.
        fill(&mut c, 0..DOCS / 2);
        create(&mut c);
        fill(&mut c, DOCS / 2..DOCS);
        change(&mut c);
        verify(&mut c, &format!("{shards} shards, live"));
        guard.kill_now();
        let (_guard, mut c, _) = spawn(&dir, shards);
        verify(&mut c, &format!("{shards} shards, after a crash"));
        // And the restored index still follows writes.
        c.send(&["JSON.SET", "j:3", "$.meta.kind", "\"late\""]);
        assert_eq!(found(&mut c, "@kind:{late}"), [3]);
    }
}

#[test]
fn replies_show_documents_and_paths() {
    for shards in [1, 4] {
        let dir = common::unique_test_dir("ft_json_reply");
        let (_guard, mut c, _) = spawn(&dir, shards);
        create(&mut c);
        fill(&mut c, 0..DOCS);
        let bulk = |s: &str| format!("${}\r\n{s}\r\n", s.len());
        let row = |fields: &[&str]| {
            let body: String = fields.iter().map(|f| bulk(f)).collect();
            format!("*3\r\n:1\r\n$3\r\nj:2\r\n*{}\r\n{body}", fields.len())
        };
        let q = "FT.SEARCH idx @n:[2 2]";
        let ask = |c: &mut Conn, tail: &str| {
            let mut args = vec!["FT.SEARCH", "idx", "@n:[2 2]"];
            args.extend(tail.split_whitespace());
            c.send(&args)
        };
        assert_eq!(
            ask(&mut c, ""),
            row(&["__bm25_score", "0.000000", "$", &doc(2)]),
            "{q}"
        );
        assert_eq!(
            ask(&mut c, "RETURN 2 title kind"),
            row(&["title", "note number2", "kind", "blue"])
        );
        assert_eq!(
            ask(&mut c, "RETURN 5 $.meta $.tags[1] AS second nope"),
            row(&["$.meta", r#"{"kind":"blue"}"#, "second", "t2"])
        );
        // Dialect 3 answers every match of a path.
        assert_eq!(
            ask(&mut c, "RETURN 1 $.tags[*] DIALECT 3"),
            row(&["$.tags[*]", r#"["all","t2"]"#])
        );

        let agg = c.send(&[
            "FT.AGGREGATE",
            "idx",
            "@n:[0 5]",
            "LOAD",
            "2",
            "@__key",
            "@n",
            "FILTER",
            "@n>3",
            "SORTBY",
            "2",
            "@n",
            "DESC",
        ]);
        let cells = |k: &str, n: &str| {
            format!("*4\r\n{}{}{}{}", bulk("__key"), bulk(k), bulk("n"), bulk(n))
        };
        let rows = agg.split_once("\r\n:").expect("a total").1;
        let rows = rows.split_once("\r\n").expect("rows").1;
        assert_eq!(rows, cells("j:5", "5") + &cells("j:4", "4"), "{agg}");
    }
}

/// A cursor hands out every row once, then ends.
#[test]
fn a_cursor_reads_every_row_once() {
    for shards in [1, 4] {
        let dir = common::unique_test_dir("ft_json_cursor");
        let (_guard, mut c, port) = spawn(&dir, shards);
        create(&mut c);
        fill(&mut c, 0..DOCS);
        let mut reply = send(
            &mut c,
            "FT.AGGREGATE idx * LOAD 1 @__key WITHCURSOR COUNT 7",
        );
        // Connections are spread over the shards, so read on through others.
        let mut keys: Vec<String> = Vec::new();
        for _ in 0..20 {
            keys.extend(
                reply
                    .lines()
                    .filter(|l| l.starts_with("j:"))
                    .map(str::to_owned),
            );
            let cursor = reply
                .trim_end()
                .rsplit("\r\n:")
                .next()
                .expect("cursor")
                .to_owned();
            if cursor == "0" {
                break;
            }
            reply = send(
                &mut Conn::open(port),
                &format!("FT.CURSOR READ idx {cursor}"),
            );
        }
        assert_eq!(keys.len(), DOCS, "{keys:?}");
        keys.sort();
        keys.dedup();
        assert_eq!(keys.len(), DOCS, "a row came twice");
        let gone = send(&mut c, "FT.CURSOR READ idx 77");
        assert!(gone.starts_with("-Cursor not found"), "{gone}");
    }
}

/// Documents moved to disk still count, and still show their fields.
#[test]
fn documents_on_disk_stay_in_every_result() {
    for shards in [1, 4] {
        let dir = common::unique_test_dir("ft_json_cold");
        let off = dir.join("off");
        std::fs::create_dir_all(&off).expect("offload dir");
        let off = off.to_str().expect("utf-8 path");
        let args = format!(
            "--maxmemory 8388608 --maxmemory-policy allkeys-lru --disk-offload enable \
             --disk-offload-dir {off}"
        );
        let args: Vec<&str> = args.split_whitespace().collect();
        let (_guard, mut c, _) = spawn_with(&dir, shards, &args);
        create(&mut c);
        fill(&mut c, 0..DOCS);
        let pad = "F".repeat(600);
        for batch in 0..32 {
            let keys: Vec<String> = (0..500).map(|i| format!("fill:{batch}:{i}")).collect();
            let cmds: Vec<[&str; 3]> = keys.iter().map(|k| ["SET", k, &pad]).collect();
            let cmds: Vec<&[&str]> = cmds.iter().map(|c| &c[..]).collect();
            c.pipeline(&cmds);
        }
        std::thread::sleep(Duration::from_millis(500));
        let files = std::fs::read_dir(off).expect("offload dir").count();
        assert!(files > 0, "nothing was evicted to disk");

        assert_eq!(found(&mut c, "@title:note"), where_(|_| true));
        let groups = send(
            &mut c,
            "FT.AGGREGATE idx * GROUPBY 1 @kind REDUCE COUNT 0 AS many",
        );
        assert_eq!(
            groups.matches("$4\r\nmany\r\n$2\r\n10\r\n").count(),
            3,
            "{groups}"
        );
        let rows = send(&mut c, "FT.AGGREGATE idx * LOAD 2 @__key @n LIMIT 0 100");
        assert_eq!(rows.matches("\r\nn\r\n").count(), DOCS, "{rows}");
    }
}

// Only the monoio build replicates.
#[cfg(feature = "runtime-monoio")]
#[test]
fn an_index_reaches_a_replica() {
    let dir = common::unique_test_dir("ft_json_repl");
    let (_m, mut master, port) = spawn(&dir.join("m"), 1);
    fill(&mut master, 0..DOCS / 2);
    create(&mut master);
    let (_r, mut replica, _) = spawn(&dir.join("r"), 1);
    send(&mut replica, &format!("REPLICAOF 127.0.0.1 {port}"));
    let deadline = Instant::now() + Duration::from_secs(30);
    while !send(&mut replica, "INFO replication").contains("master_link_status:up") {
        assert!(Instant::now() < deadline, "the link never came up");
        std::thread::sleep(Duration::from_millis(50));
    }
    fill(&mut master, DOCS / 2..DOCS);
    change(&mut master);
    while send(&mut replica, "JSON.GET j:13 $.meta.kind") != "$8\r\n[\"gold\"]\r\n" {
        assert!(Instant::now() < deadline, "the stream never arrived");
        std::thread::sleep(Duration::from_millis(50));
    }
    verify(&mut replica, "replica");
}

#[test]
fn schemas_moon_cannot_serve_are_refused() {
    let dir = common::unique_test_dir("ft_json_bad");
    let (_guard, mut c, _) = spawn(&dir, 1);
    for schema in [
        "ON JSON SCHEMA $..[ AS a TEXT",
        "ON JSON SCHEMA $.a AS a TEXT $.b AS a TAG",
        "ON JSON STOPWORDS 1 foo SCHEMA $.a AS a TEXT",
    ] {
        let reply = send(&mut c, &format!("FT.CREATE bad {schema}"));
        assert!(reply.starts_with('-'), "{schema}: {reply}");
    }
    assert_eq!(send(&mut c, "FT._LIST"), "*0\r\n");
}
