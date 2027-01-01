#!/usr/bin/env python3
"""Run unmodified agent libraries against a server and check what they answer.

    check.py redis://127.0.0.1:6399 [redisvl|langchain|mem0 ...]

The server is flushed. Exit status 1 when any check fails. Expected distances
come from numpy, never from the server.
"""

import sys
import time
import traceback
import warnings

import numpy as np
import redis

warnings.filterwarnings("ignore")
URL = sys.argv[1]
WANTED = sys.argv[2:] or ["redisvl", "langchain", "mem0"]
DIM = 8
N = 60  # enough that every shard of four holds some
CHECKS = []
rng = np.random.default_rng(7)
VECS = rng.normal(size=(N, DIM)).astype("float32")


def check(library):
    def add(fn):
        CHECKS.append((library, fn))
        return fn

    return add


def near(a, b, tol=1e-3):
    assert abs(float(a) - float(b)) < tol, (a, b)


def cosine(a, b):
    a, b = np.asarray(a, "float64"), np.asarray(b, "float64")
    return 1 - a @ b / np.linalg.norm(a) / np.linalg.norm(b)


def settle():
    """Let Redis finish its background scan of every new index.

    Until then its KNN can come back short (137 of 300 tries, 0 of 300 after
    waiting). Moon indexes before FT.CREATE answers, so it gets no such help.
    """
    client = redis.Redis.from_url(URL, protocol=2, decode_responses=True)
    if "moon_version" in client.info("server"):
        return
    deadline = time.monotonic() + 30
    for name in client.execute_command("FT._LIST"):
        while True:
            info = client.execute_command("FT.INFO", name)
            if int(info[info.index("indexing") + 1]) == 0:
                break
            assert time.monotonic() < deadline, f"{name} is still indexing"
            time.sleep(0.005)


# ── RedisVL ──────────────────────────────────────────────────────────────────


def docs():
    return [
        {
            "id": str(i),
            "user": str(100 + i % 3),  # digits only: still a tag
            "city": ["New York", "Hà Nội", "san-jose"][i % 3],
            "labels": "red,blue" if i % 2 else "green",
            "note": "hello moon" if i % 4 == 0 else "goodbye sun",
            "n": i,
            "v": VECS[i].tobytes(),
        }
        for i in range(N)
    ]


def index(algorithm):
    from redisvl.index import SearchIndex

    attrs = {"dims": DIM, "algorithm": algorithm, "distance_metric": "cosine", "datatype": "float32"}
    ix = SearchIndex.from_dict(
        {
            "index": {"name": f"docs-{algorithm}", "prefix": f"docs-{algorithm}", "storage_type": "hash"},
            "fields": [
                {"name": "user", "type": "tag"},
                {"name": "city", "type": "tag"},
                {"name": "labels", "type": "tag"},
                {"name": "note", "type": "text"},
                {"name": "n", "type": "numeric"},
                {"name": "v", "type": "vector", "attrs": attrs},
            ],
        },
        redis_url=URL,
    )
    ix.create(overwrite=True, drop=True)
    ix.load(docs(), id_field="id")
    settle()
    return ix


def ranked(q, keep):
    return sorted((i for i in range(N) if keep(i)), key=lambda i: cosine(q, VECS[i]))


@check("redisvl")
def filtered_vector_search():
    from redisvl.query import VectorQuery
    from redisvl.query.filter import Num, Tag, Text

    q = VECS[5] + 0.1
    cases = [
        (None, lambda i: True),
        (Tag("user") == "101", lambda i: i % 3 == 1),
        (Tag("user") != "101", lambda i: i % 3 != 1),
        (Tag("user") == ["100", "102"], lambda i: i % 3 != 1),
        (Tag("city") == "New York", lambda i: i % 3 == 0),
        (Tag("city") == "Hà Nội", lambda i: i % 3 == 1),
        (Tag("city") == "san-jose", lambda i: i % 3 == 2),
        (Tag("labels") == "blue", lambda i: i % 2),
        (Num("n") >= 40, lambda i: i >= 40),
        (Num("n").between(10, 20), lambda i: 10 <= i <= 20),
        (Num("n") != 5, lambda i: i != 5),
        (Text("note") == "hello moon", lambda i: i % 4 == 0),
        ((Tag("user") == "101") & (Num("n") < 30), lambda i: i % 3 == 1 and i < 30),
        ((Tag("user") == "101") | (Num("n") < 6), lambda i: i % 3 == 1 or i < 6),
        ((Tag("labels") == "red") & ((Num("n") < 9) | (Num("n") > 50)), lambda i: i % 2 and (i < 9 or i > 50)),
    ]
    for algorithm in ("hnsw", "flat"):
        ix = index(algorithm)
        for expr, keep in cases:
            out = ix.query(VectorQuery(q, "v", return_fields=["id", "n", "city"], num_results=10, filter_expression=expr))
            want = ranked(q, keep)[:10]
            assert len(out) == len(want), (algorithm, str(expr), len(out))
            for o, i in zip(out, want):
                # Two documents closer together than float16 can tell may swap.
                near(o["vector_distance"], cosine(q, VECS[i]))
                i = int(o["n"])
                near(o["vector_distance"], cosine(q, VECS[i]))
                assert keep(i), (str(expr), o)
                assert o["city"] == docs()[i]["city"] and o["id"].endswith(f":{i}"), o


@check("redisvl")
def other_queries():
    from redisvl.query import CountQuery, FilterQuery, RangeQuery, TextQuery, VectorQuery
    from redisvl.query.filter import Num, Tag

    ix = index("hnsw")
    q = VECS[9] + 0.05
    user = Tag("user") == "101"

    inside = [i for i in ranked(q, lambda i: i % 3 == 1) if cosine(q, VECS[i]) <= 0.7]
    out = ix.query(RangeQuery(q, "v", return_fields=["n"], distance_threshold=0.7, num_results=50, filter_expression=user))
    assert inside and [int(o["n"]) for o in out] == inside, (out, inside)
    near(out[0]["vector_distance"], cosine(q, VECS[inside[0]]))

    assert ix.query(CountQuery(user)) == 20
    assert ix.query(CountQuery(Num("n") < 7)) == 7

    out = ix.query(FilterQuery(return_fields=["n"], filter_expression=user, num_results=5, sort_by=("n", "DESC")))
    assert [o["n"] for o in out] == ["58", "55", "52", "49", "46"], out
    pages = [[int(o["n"]) for o in p] for p in ix.paginate(FilterQuery(return_fields=["n"], filter_expression=user, sort_by="n"), page_size=7)]
    assert [len(p) for p in pages] == [7, 7, 6] and sum(pages, []) == list(range(1, N, 3)), pages

    out = ix.query(TextQuery("hello", "note", return_fields=["n", "note"], num_results=30, return_score=True))
    assert len(out) == 15 and all(o["note"] == "hello moon" and float(o["score"]) > 0 for o in out), out

    # The nearest ten, shown in another order.
    out = ix.query(VectorQuery(q, "v", return_fields=["n"], num_results=10, sort_by="n"))
    assert [int(o["n"]) for o in out] == sorted(ranked(q, lambda i: True)[:10]), out


@check("redisvl")
def index_lifecycle():
    from redisvl.index import SearchIndex
    from redisvl.query import CountQuery, VectorQuery
    from redisvl.query.filter import FilterExpression

    for algorithm in ("hnsw", "flat"):
        ix = index(algorithm)
        found = SearchIndex.from_existing(f"docs-{algorithm}", redis_url=URL)
        assert found.exists() and f"docs-{algorithm}" in found.listall()
        want = {n: f.type for n, f in ix.schema.fields.items()}
        assert {n: f.type for n, f in found.schema.fields.items()} == want
        attrs = found.schema.fields["v"].attrs
        assert (attrs.algorithm.value.lower(), attrs.dims, attrs.distance_metric.value.lower()) == (algorithm, DIM, "cosine")
        assert int(found.info()["num_docs"]) == N
        everything = CountQuery(FilterExpression("*"))
        assert found.query(everything) == N
        ix.drop_keys(ix.key("3"))
        assert found.query(everything) == N - 1
        out = found.query(VectorQuery(VECS[3], "v", return_fields=["n"], num_results=5))
        assert len(out) == 5 and "3" not in [o["n"] for o in out], out
        ix.delete(drop=True)
        assert not ix.exists()


TEXTS = ["what is moon", "how do I bake bread", "who won the cup", "where is the office"]


def embed(text, **_):
    """Same words, near vectors; other words, far ones."""
    seed = TEXTS.index(text.rstrip("?")) if text.rstrip("?") in TEXTS else 5
    v = np.zeros(DIM)
    v[seed] = 1.0
    v[DIM - 1] = 0.05 * text.count("?")
    return v.tolist()


def vectorizer():
    from redisvl.utils.vectorize import CustomVectorizer

    return CustomVectorizer(embed=embed)


@check("redisvl")
def semantic_cache():
    from redisvl.extensions.cache.llm import SemanticCache
    from redisvl.query.filter import Tag

    def open_cache():
        return SemanticCache(
            name="cache",
            redis_url=URL,
            vectorizer=vectorizer(),
            distance_threshold=0.1,
            filterable_fields=[{"name": "tenant", "type": "tag"}],
        )

    c = open_cache()
    for i, t in enumerate(TEXTS):
        c.store(t, f"answer {i}", metadata={"i": i}, filters={"tenant": str(i % 2)})
    settle()
    c = open_cache()  # a second process finds the same index and accepts it
    for i, t in enumerate(TEXTS):
        hit = c.check(t + "?")
        assert len(hit) == 1 and hit[0]["response"] == f"answer {i}" and hit[0]["metadata"] == {"i": i}, hit
        near(hit[0]["vector_distance"], cosine(embed(t), embed(t + "?")))
    assert c.check("something else") == []
    assert c.check(TEXTS[0], filter_expression=Tag("tenant") == "0")
    assert c.check(TEXTS[0], filter_expression=Tag("tenant") == "1") == []
    c.store("something else", "short lived", ttl=1)
    assert c.check("something else")
    time.sleep(1.3)
    assert c.check("something else") == [], "an expired answer came back"
    c.clear()
    assert c.check(TEXTS[0]) == []


@check("redisvl")
def message_history():
    from redisvl.extensions.message_history import MessageHistory, SemanticMessageHistory

    h = MessageHistory(name="chat", redis_url=URL, session_tag="user_1")
    for i in range(12):
        h.store(f"question {i}", f"answer {i}")
    h.store("other", "session", session_tag="user-2")
    settle()
    got = h.get_recent(top_k=4)
    assert [(m["role"], m["content"]) for m in got] == [
        ("user", "question 10"), ("llm", "answer 10"), ("user", "question 11"), ("llm", "answer 11"),
    ], got
    assert [m["content"] for m in h.get_recent(top_k=9, session_tag="user-2")] == ["other", "session"]
    assert len(h.messages) == 24 or len(h.messages) == 26, len(h.messages)
    h.drop()
    assert h.get_recent(top_k=1)[0]["content"] == "question 11"
    h.clear()
    assert h.get_recent(top_k=4) == []

    for _ in range(2):  # opened again: the schema on the server still matches
        s = SemanticMessageHistory(name="recall", redis_url=URL, vectorizer=vectorizer(), distance_threshold=0.1)
    for i, t in enumerate(TEXTS):
        s.store(t, f"answer {i}")
    settle()
    got = s.get_relevant(TEXTS[1] + "?")
    assert TEXTS[1] in [m["content"] for m in got] and TEXTS[0] not in [m["content"] for m in got], got


# ── LangChain ────────────────────────────────────────────────────────────────


@check("langchain")
def vector_store():
    from langchain_core.embeddings import Embeddings
    from langchain_redis import RedisConfig, RedisVectorStore
    from redisvl.query.filter import Num, Tag

    words = [f"text {i}" for i in range(N)]

    class Fixed(Embeddings):
        def embed_query(self, text):
            # LangChain embeds a sentence of its own to learn the dimension.
            return VECS[words.index(text) if text in words else 0].tolist()

        def embed_documents(self, texts):
            return [self.embed_query(t) for t in texts]

    config = RedisConfig(
        index_name="lc",
        redis_url=URL,
        metadata_schema=[{"name": "topic", "type": "tag"}, {"name": "year", "type": "numeric"}],
    )
    store = RedisVectorStore(Fixed(), config)
    meta = [{"topic": "ab"[i % 2], "year": 2000 + i} for i in range(N)]
    ids = store.add_texts(words, meta, keys=[f"k{i}" for i in range(N)])
    assert len(ids) == N
    settle()

    want = ranked(VECS[4], lambda i: True)[:5]
    out = store.similarity_search_with_score(words[4], k=5)
    assert [d.page_content for d, _ in out] == [words[i] for i in want], out
    for (d, score), i in zip(out, want):
        near(score, cosine(VECS[4], VECS[i]))
        assert d.metadata["topic"] == meta[i]["topic"] and int(d.metadata["year"]) == meta[i]["year"], d
    expr = (Tag("topic") == "b") & (Num("year") < 2030)
    want = ranked(VECS[4], lambda i: i % 2 and i < 30)[:5]
    out = store.similarity_search(words[4], k=5, filter=expr)
    assert [d.page_content for d in out] == [words[i] for i in want], out
    assert len(store.max_marginal_relevance_search(words[4], k=3, fetch_k=10)) == 3
    assert [d.page_content for d in store.get_by_ids(["k4"])] == [words[4]]

    again = RedisVectorStore.from_existing_index("lc", Fixed(), redis_url=URL)
    assert again.similarity_search(words[7], k=1)[0].page_content == words[7]
    assert store.delete(["k4"])
    assert store.similarity_search(words[4], k=1)[0].page_content != words[4]


# ── Mem0 ─────────────────────────────────────────────────────────────────────


@check("mem0")
def memory_store():
    from mem0.vector_stores.redis import RedisDB

    def open_store():
        return RedisDB(redis_url=URL, collection_name="mem0", embedding_model_dims=DIM)

    def payload(i, text=None):
        return {
            "data": text or f"fact {i}",
            "hash": f"h{i}",
            "user_id": ["alice", "42"][i % 2],
            "agent_id": f"bot-{i % 3}",
            "created_at": "2026-12-01T00:00:00+00:00",
        }

    def search(i, **filters):
        return db.search(query="", vectors=VECS[i].tolist(), top_k=5, filters=filters)

    db = open_store()
    db.insert(vectors=VECS.tolist(), payloads=[payload(i) for i in range(N)], ids=[f"m{i}" for i in range(N)])
    for user, rest in (("alice", 0), ("42", 1)):
        out = search(8, user_id=user)
        want = ranked(VECS[8], lambda i: i % 2 == rest)[:5]
        assert [o.payload["data"] for o in out] == [f"fact {i}" for i in want], (user, out)
        assert all(o.payload["user_id"] == user for o in out)
    out = search(8, user_id="42", agent_id="bot-1")
    want = ranked(VECS[8], lambda i: i % 2 and i % 3 == 1)[:5]
    assert [o.payload["data"] for o in out] == [f"fact {i}" for i in want], out

    assert db.get("m8").payload["data"] == "fact 8"
    updated = {**payload(8, "a newer fact"), "updated_at": "2026-12-02T00:00:00+00:00"}
    db.update("m8", vector=VECS[8].tolist(), payload=updated)
    assert search(8, user_id="alice")[0].payload["data"] == "a newer fact"
    db.delete("m8")
    assert "a newer fact" not in [o.payload["data"] for o in search(8, user_id="alice")]
    listed = db.list(filters={"user_id": "42"}, top_k=100)[0]
    assert len(listed) == N // 2, len(listed)
    # Opening the store again drops and re-creates its index.
    assert len(open_store().list(filters={"user_id": "42"}, top_k=100)[0]) == N // 2
    assert "mem0" in [c.decode() if isinstance(c, bytes) else c for c in db.list_cols()]
    db.delete_col()


def main():
    client = redis.Redis.from_url(URL)
    failed = 0
    for library, fn in CHECKS:
        if library not in WANTED:
            continue
        client.flushall()
        label = f"{library}: {fn.__name__.replace('_', ' ')}"
        try:
            fn()
            print(f"PASS {label}", flush=True)
        except Exception:
            failed += 1
            print(f"FAIL {label}\n{traceback.format_exc(limit=-4)}", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
