mod hash_read;
mod hash_write;

pub use hash_read::*;
pub use hash_write::*;

#[cfg(test)]
mod expired_field_tests;
#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use crate::framevec;
    use crate::protocol::Frame;
    use crate::storage::Database;
    use crate::storage::db::Shape;

    use super::*;

    fn b(s: &[u8]) -> Frame {
        Frame::BulkString(Bytes::copy_from_slice(s))
    }

    fn make_args(parts: &[&[u8]]) -> Vec<Frame> {
        parts.iter().map(|p| b(p)).collect()
    }

    /// moon#952. HINCRBY added with a plain `+`, which wraps in release, so
    /// i64::MAX + 1 was STORED as i64::MIN and reported as success. `INCR` on a
    /// string already refuses the same case with
    /// `ERR increment or decrement would overflow` — this is that rule, applied
    /// to the hash family.
    ///
    /// Both encodings are covered: a one-field hash is a listpack and takes
    /// `update_pair_value`; past the threshold it is a HashMap and takes the
    /// owned arm. They were two separate `+`.
    #[test]
    fn hincrby_refuses_to_wrap_at_the_i64_boundary() {
        const OVERFLOW: &[u8] = b"ERR increment or decrement would overflow";

        for encoding_filler in [0usize, 200usize] {
            let mut db = Database::new();
            // Push the hash past the listpack threshold on the second pass so
            // the owned HashMap arm is exercised too.
            for i in 0..encoding_filler {
                let f = format!("filler{i}");
                hset(&mut db, &make_args(&[b"h", f.as_bytes(), b"0"]));
            }
            hset(&mut db, &make_args(&[b"h", b"f", b"9223372036854775807"]));

            let got = hincrby(&mut db, &make_args(&[b"h", b"f", b"1"]));
            match got {
                Frame::Error(ref e) => assert_eq!(e.as_ref(), OVERFLOW),
                other => panic!("filler={encoding_filler}: expected overflow error, got {other:?}"),
            }
            // The value must be untouched — a refused increment that still
            // wrote would be the same data loss with an error attached.
            assert_eq!(
                hget(&mut db, &make_args(&[b"h", b"f"])),
                Frame::BulkString(Bytes::from_static(b"9223372036854775807")),
                "filler={encoding_filler}: a refused HINCRBY must not write"
            );

            // The negative end, same rule.
            hset(&mut db, &make_args(&[b"h", b"g", b"-9223372036854775808"]));
            match hincrby(&mut db, &make_args(&[b"h", b"g", b"-1"])) {
                Frame::Error(ref e) => assert_eq!(e.as_ref(), OVERFLOW),
                other => {
                    panic!("filler={encoding_filler}: expected underflow error, got {other:?}")
                }
            }

            // An increment that fits still works.
            assert_eq!(
                hincrby(&mut db, &make_args(&[b"h", b"f", b"-1"])),
                Frame::Integer(9223372036854775806)
            );
        }
    }

    #[test]
    fn test_hset_new_fields() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1", b"f2", b"v2"]);
        let result = hset(&mut db, &args);
        assert_eq!(result, Frame::Integer(2));
    }

    #[test]
    fn test_hscan_huge_count_no_abort() {
        // A huge COUNT hint must not drive an unbounded Vec::with_capacity ->
        // allocator abort (Batch A DoS guard); the scan still returns the
        // real fields.
        let mut db = Database::new();
        hset(&mut db, &make_args(&[b"h", b"f1", b"v1", b"f2", b"v2"]));
        match hscan(&mut db, &make_args(&[b"h", b"0", b"COUNT", b"5000000000"])) {
            Frame::Array(top) => {
                assert_eq!(top.len(), 2, "HSCAN returns [cursor, entries]");
                match &top[1] {
                    Frame::Array(kv) => {
                        assert_eq!(kv.len(), 4, "expected 2 field/value pairs")
                    }
                    other => panic!("expected inner array, got {other:?}"),
                }
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[test]
    fn test_hset_update_existing() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1"]);
        hset(&mut db, &args);

        // Update f1, add f2 -- should return 1 (only f2 is new)
        let args = make_args(&[b"myhash", b"f1", b"v1_new", b"f2", b"v2"]);
        let result = hset(&mut db, &args);
        assert_eq!(result, Frame::Integer(1));
    }

    #[test]
    fn test_hset_wrong_args() {
        let mut db = Database::new();
        // No field-value pair
        let args = make_args(&[b"myhash"]);
        let result = hset(&mut db, &args);
        assert!(matches!(result, Frame::Error(_)));

        // Even number of args (key + field without value)
        let args = make_args(&[b"myhash", b"f1"]);
        let result = hset(&mut db, &args);
        assert!(matches!(result, Frame::Error(_)));
    }

    #[test]
    fn test_hget_existing() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash", b"f1"]);
        let result = hget(&mut db, &args);
        assert_eq!(result, Frame::BulkString(Bytes::from_static(b"v1")));
    }

    #[test]
    fn test_hget_missing_field() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash", b"nope"]);
        let result = hget(&mut db, &args);
        assert_eq!(result, Frame::Null);
    }

    #[test]
    fn test_hget_missing_key() {
        let mut db = Database::new();
        let args = make_args(&[b"nokey", b"f1"]);
        let result = hget(&mut db, &args);
        assert_eq!(result, Frame::Null);
    }

    #[test]
    fn test_hdel_fields() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1", b"f2", b"v2", b"f3", b"v3"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash", b"f1", b"f2", b"nonexistent"]);
        let result = hdel(&mut db, &args);
        assert_eq!(result, Frame::Integer(2));

        // Check f3 still exists
        let args = make_args(&[b"myhash", b"f3"]);
        let result = hget(&mut db, &args);
        assert_eq!(result, Frame::BulkString(Bytes::from_static(b"v3")));
    }

    #[test]
    fn test_hdel_removes_empty_hash() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash", b"f1"]);
        hdel(&mut db, &args);

        // Key should be gone
        assert!(!db.exists(b"myhash"));
    }

    #[test]
    fn test_hmset_hmget() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1", b"f2", b"v2"]);
        let result = hmset(&mut db, &args);
        assert_eq!(result, Frame::SimpleString(Bytes::from_static(b"OK")));

        let args = make_args(&[b"myhash", b"f1", b"f2", b"f3"]);
        let result = hmget(&mut db, &args);
        match result {
            Frame::Array(arr) => {
                assert_eq!(arr.len(), 3);
                assert_eq!(arr[0], Frame::BulkString(Bytes::from_static(b"v1")));
                assert_eq!(arr[1], Frame::BulkString(Bytes::from_static(b"v2")));
                assert_eq!(arr[2], Frame::Null);
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_hmget_missing_key() {
        let mut db = Database::new();
        let args = make_args(&[b"nokey", b"f1", b"f2"]);
        let result = hmget(&mut db, &args);
        match result {
            Frame::Array(arr) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0], Frame::Null);
                assert_eq!(arr[1], Frame::Null);
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_hgetall() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1", b"f2", b"v2"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash"]);
        let result = hgetall(&mut db, &args);
        match result {
            Frame::Array(arr) => {
                assert_eq!(arr.len(), 4); // 2 field-value pairs
                // Check that both f1->v1 and f2->v2 are present (order may vary)
                let mut pairs: Vec<(Bytes, Bytes)> = Vec::new();
                for chunk in arr.chunks(2) {
                    if let (Frame::BulkString(k), Frame::BulkString(v)) = (&chunk[0], &chunk[1]) {
                        pairs.push((k.clone(), v.clone()));
                    }
                }
                pairs.sort_by(|a, b| a.0.cmp(&b.0));
                assert_eq!(pairs[0].0.as_ref(), b"f1");
                assert_eq!(pairs[0].1.as_ref(), b"v1");
                assert_eq!(pairs[1].0.as_ref(), b"f2");
                assert_eq!(pairs[1].1.as_ref(), b"v2");
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_hgetall_missing() {
        let mut db = Database::new();
        let args = make_args(&[b"nokey"]);
        let result = hgetall(&mut db, &args);
        assert_eq!(result, Frame::Array(framevec![]));
    }

    #[test]
    fn test_hexists() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash", b"f1"]);
        assert_eq!(hexists(&mut db, &args), Frame::Integer(1));

        let args = make_args(&[b"myhash", b"nope"]);
        assert_eq!(hexists(&mut db, &args), Frame::Integer(0));

        let args = make_args(&[b"nokey", b"f1"]);
        assert_eq!(hexists(&mut db, &args), Frame::Integer(0));
    }

    #[test]
    fn test_hlen() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1", b"f2", b"v2"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash"]);
        assert_eq!(hlen(&mut db, &args), Frame::Integer(2));

        let args = make_args(&[b"nokey"]);
        assert_eq!(hlen(&mut db, &args), Frame::Integer(0));
    }

    #[test]
    fn test_hkeys_hvals() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"v1", b"f2", b"v2"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash"]);
        let keys_result = hkeys(&mut db, &args);
        match keys_result {
            Frame::Array(arr) => {
                assert_eq!(arr.len(), 2);
                let mut keys: Vec<Bytes> = arr
                    .iter()
                    .map(|f| match f {
                        Frame::BulkString(b) => b.clone(),
                        _ => panic!("Expected BulkString"),
                    })
                    .collect();
                keys.sort();
                assert_eq!(keys[0].as_ref(), b"f1");
                assert_eq!(keys[1].as_ref(), b"f2");
            }
            _ => panic!("Expected Array"),
        }

        let vals_result = hvals(&mut db, &args);
        match vals_result {
            Frame::Array(arr) => {
                assert_eq!(arr.len(), 2);
                let mut vals: Vec<Bytes> = arr
                    .iter()
                    .map(|f| match f {
                        Frame::BulkString(b) => b.clone(),
                        _ => panic!("Expected BulkString"),
                    })
                    .collect();
                vals.sort();
                assert_eq!(vals[0].as_ref(), b"v1");
                assert_eq!(vals[1].as_ref(), b"v2");
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_hkeys_hvals_missing() {
        let mut db = Database::new();
        let args = make_args(&[b"nokey"]);
        assert_eq!(hkeys(&mut db, &args), Frame::Array(framevec![]));
        assert_eq!(hvals(&mut db, &args), Frame::Array(framevec![]));
    }

    #[test]
    fn test_hincrby() {
        let mut db = Database::new();
        // Increment non-existing field (defaults to 0)
        let args = make_args(&[b"myhash", b"counter", b"5"]);
        let result = hincrby(&mut db, &args);
        assert_eq!(result, Frame::Integer(5));

        // Increment again
        let args = make_args(&[b"myhash", b"counter", b"3"]);
        let result = hincrby(&mut db, &args);
        assert_eq!(result, Frame::Integer(8));

        // Negative increment
        let args = make_args(&[b"myhash", b"counter", b"-2"]);
        let result = hincrby(&mut db, &args);
        assert_eq!(result, Frame::Integer(6));
    }

    #[test]
    fn test_hincrby_non_integer_field() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"notanumber"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash", b"f1", b"1"]);
        let result = hincrby(&mut db, &args);
        assert!(matches!(result, Frame::Error(_)));
    }

    #[test]
    fn test_hincrbyfloat() {
        let mut db = Database::new();
        // Increment non-existing field
        let args = make_args(&[b"myhash", b"price", b"10.5"]);
        let result = hincrbyfloat(&mut db, &args);
        assert_eq!(result, Frame::BulkString(Bytes::from("10.5")));

        // Increment again
        let args = make_args(&[b"myhash", b"price", b"0.5"]);
        let result = hincrbyfloat(&mut db, &args);
        assert_eq!(result, Frame::BulkString(Bytes::from("11")));
    }

    #[test]
    fn test_hincrbyfloat_non_float_field() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"f1", b"notafloat"]);
        hset(&mut db, &args);

        let args = make_args(&[b"myhash", b"f1", b"1.0"]);
        let result = hincrbyfloat(&mut db, &args);
        assert!(matches!(result, Frame::Error(_)));
    }

    #[test]
    fn test_hsetnx() {
        let mut db = Database::new();
        // Set new field
        let args = make_args(&[b"myhash", b"f1", b"v1"]);
        let result = hsetnx(&mut db, &args);
        assert_eq!(result, Frame::Integer(1));

        // Try to set same field again -- should not overwrite
        let args = make_args(&[b"myhash", b"f1", b"v2"]);
        let result = hsetnx(&mut db, &args);
        assert_eq!(result, Frame::Integer(0));

        // Verify original value is preserved
        let args = make_args(&[b"myhash", b"f1"]);
        let result = hget(&mut db, &args);
        assert_eq!(result, Frame::BulkString(Bytes::from_static(b"v1")));
    }

    #[test]
    fn test_hscan_basic() {
        let mut db = Database::new();
        let args = make_args(&[b"myhash", b"a", b"1", b"b", b"2", b"c", b"3"]);
        hset(&mut db, &args);

        // Scan from cursor 0
        let args = make_args(&[b"myhash", b"0"]);
        let result = hscan(&mut db, &args);
        match result {
            Frame::Array(outer) => {
                assert_eq!(outer.len(), 2);
                // Cursor should be "0" since all fields fit
                assert_eq!(outer[0], Frame::BulkString(Bytes::from_static(b"0")));
                match &outer[1] {
                    Frame::Array(inner) => {
                        // 3 fields * 2 (field + value) = 6 elements
                        assert_eq!(inner.len(), 6);
                    }
                    _ => panic!("Expected inner Array"),
                }
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_hscan_with_count() {
        let mut db = Database::new();
        // Add more fields than default count
        let args = make_args(&[
            b"myhash", b"a", b"1", b"b", b"2", b"c", b"3", b"d", b"4", b"e", b"5",
        ]);
        hset(&mut db, &args);

        // Scan with COUNT 2
        let args = make_args(&[b"myhash", b"0", b"COUNT", b"2"]);
        let result = hscan(&mut db, &args);
        match result {
            Frame::Array(outer) => {
                assert_eq!(outer.len(), 2);
                // Cursor should NOT be "0" since not all fields were scanned
                assert_ne!(outer[0], Frame::BulkString(Bytes::from_static(b"0")));
                match &outer[1] {
                    Frame::Array(inner) => {
                        // At most 2 fields * 2 = 4 elements
                        assert!(inner.len() <= 4);
                    }
                    _ => panic!("Expected inner Array"),
                }
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_hscan_with_match() {
        let mut db = Database::new();
        let args = make_args(&[
            b"myhash",
            b"name",
            b"alice",
            b"age",
            b"30",
            b"nickname",
            b"ali",
        ]);
        hset(&mut db, &args);

        // Scan with MATCH "n*"
        let args = make_args(&[b"myhash", b"0", b"MATCH", b"n*"]);
        let result = hscan(&mut db, &args);
        match result {
            Frame::Array(outer) => {
                assert_eq!(outer.len(), 2);
                match &outer[1] {
                    Frame::Array(inner) => {
                        // Should match "name" and "nickname" but not "age"
                        // Each match = 2 elements (field + value)
                        assert_eq!(inner.len(), 4);
                        // All field names should start with 'n'
                        for chunk in inner.chunks(2) {
                            if let Frame::BulkString(field) = &chunk[0] {
                                assert!(field[0] == b'n');
                            }
                        }
                    }
                    _ => panic!("Expected inner Array"),
                }
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_hscan_missing_key() {
        let mut db = Database::new();
        let args = make_args(&[b"nokey", b"0"]);
        let result = hscan(&mut db, &args);
        match result {
            Frame::Array(outer) => {
                assert_eq!(outer.len(), 2);
                assert_eq!(outer[0], Frame::BulkString(Bytes::from_static(b"0")));
                assert_eq!(outer[1], Frame::Array(framevec![]));
            }
            _ => panic!("Expected Array"),
        }
    }

    #[test]
    fn test_wrongtype_error() {
        let mut db = Database::new();
        // Set a string key
        db.set_string(b"mystring", Bytes::from_static(b"hello"));

        // Try hash operations on string key
        let args = make_args(&[b"mystring", b"f1", b"v1"]);
        let result = hset(&mut db, &args);
        assert!(matches!(result, Frame::Error(ref e) if e.starts_with(b"WRONGTYPE")));

        let args = make_args(&[b"mystring", b"f1"]);
        let result = hget(&mut db, &args);
        assert!(matches!(result, Frame::Error(ref e) if e.starts_with(b"WRONGTYPE")));

        let args = make_args(&[b"mystring"]);
        let result = hgetall(&mut db, &args);
        assert!(matches!(result, Frame::Error(ref e) if e.starts_with(b"WRONGTYPE")));
    }

    // ──────────────────────────────────────────────────────────────────────────
    // Phase 196 — HEXPIRE / HPEXPIRE / HEXPIREAT / HPEXPIREAT write commands.
    // RED tests; will go GREEN once handlers + HashWithTtl-aware HSET land.
    // ──────────────────────────────────────────────────────────────────────────

    fn seed_hash(db: &mut Database, key: &[u8], pairs: &[(&[u8], &[u8])]) {
        let mut args: Vec<&[u8]> = vec![key];
        for (f, v) in pairs {
            args.push(f);
            args.push(v);
        }
        let frames = make_args(&args);
        let r = hset(db, &frames);
        assert!(matches!(r, Frame::Integer(_)), "seed hset must succeed");
    }

    #[test]
    fn test_hexpire_sets_ttl_on_existing_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let args = make_args(&[b"h", b"3600", b"FIELDS", b"1", b"f"]);
        let r = hexpire(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(1)]));
        assert!(db.hash_get_field_ttl_ms(b"h", b"f").is_some());
    }

    #[test]
    fn test_hexpire_returns_zero_on_missing_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let args = make_args(&[b"h", b"60", b"FIELDS", b"1", b"nope"]);
        let r = hexpire(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(0)]));
    }

    #[test]
    fn test_hexpire_returns_neg2_when_nx_and_ttl_exists() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let args = make_args(&[b"h", b"60", b"FIELDS", b"1", b"f"]);
        assert_eq!(
            hexpire(&mut db, &args),
            Frame::Array(framevec![Frame::Integer(1)])
        );

        let args = make_args(&[b"h", b"120", b"NX", b"FIELDS", b"1", b"f"]);
        let r = hexpire(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_hexpire_returns_neg2_when_xx_and_no_ttl() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let args = make_args(&[b"h", b"60", b"XX", b"FIELDS", b"1", b"f"]);
        let r = hexpire(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_hexpire_returns_neg2_when_gt_and_new_lt_current() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        // Seed a 1-hour TTL.
        let args = make_args(&[b"h", b"3600", b"FIELDS", b"1", b"f"]);
        assert_eq!(
            hexpire(&mut db, &args),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        // GT with a smaller TTL should be rejected.
        let args = make_args(&[b"h", b"60", b"GT", b"FIELDS", b"1", b"f"]);
        let r = hexpire(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_hexpire_returns_neg2_when_lt_and_new_gt_current() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let args = make_args(&[b"h", b"60", b"FIELDS", b"1", b"f"]);
        assert_eq!(
            hexpire(&mut db, &args),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        let args = make_args(&[b"h", b"3600", b"LT", b"FIELDS", b"1", b"f"]);
        let r = hexpire(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_hexpireat_returns_two_when_expiry_in_past() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        // 1970-01-01T00:00:01 — guaranteed in the past.
        let args = make_args(&[b"h", b"1", b"FIELDS", b"1", b"f"]);
        let r = hexpireat(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(2)]));
        // Field must be gone.
        let r = hget(&mut db, &make_args(&[b"h", b"f"]));
        assert_eq!(r, Frame::Null);
    }

    #[test]
    fn test_hexpire_wrong_type_returns_wrongtype() {
        let mut db = Database::new();
        db.set_string(b"s", Bytes::from_static(b"x"));
        let args = make_args(&[b"s", b"60", b"FIELDS", b"1", b"f"]);
        let r = hexpire(&mut db, &args);
        assert!(matches!(r, Frame::Error(ref e) if e.starts_with(b"WRONGTYPE")));
    }

    #[test]
    fn test_hexpire_missing_key_returns_zero_per_field() {
        let mut db = Database::new();
        let args = make_args(&[b"nokey", b"60", b"FIELDS", b"2", b"a", b"b"]);
        let r = hexpire(&mut db, &args);
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::Integer(0), Frame::Integer(0)])
        );
    }

    #[test]
    fn test_hexpire_numfields_mismatch_returns_error() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        // numfields says 2 but only 1 field name follows.
        let args = make_args(&[b"h", b"60", b"FIELDS", b"2", b"f"]);
        let r = hexpire(&mut db, &args);
        assert!(matches!(r, Frame::Error(_)), "got {:?}", r);
    }

    #[test]
    fn test_hexpire_nx_xx_conflict_returns_error() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let args = make_args(&[b"h", b"60", b"NX", b"XX", b"FIELDS", b"1", b"f"]);
        let r = hexpire(&mut db, &args);
        assert!(matches!(r, Frame::Error(_)), "got {:?}", r);
    }

    #[test]
    fn test_hexpire_numfields_zero_returns_error() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let args = make_args(&[b"h", b"60", b"FIELDS", b"0"]);
        let r = hexpire(&mut db, &args);
        assert!(matches!(r, Frame::Error(_)), "got {:?}", r);
    }

    #[test]
    fn test_hpexpire_millisecond_precision() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let now = db.now_ms();
        let args = make_args(&[b"h", b"123456", b"FIELDS", b"1", b"f"]);
        let r = hpexpire(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(1)]));
        let got = db.hash_get_field_ttl_ms(b"h", b"f").expect("ttl set");
        // Should be approximately now + 123456 ms.
        assert!(
            (got as i128 - (now as i128 + 123456)).abs() < 100,
            "expected ~{} got {}",
            now + 123456,
            got
        );
    }

    #[test]
    fn test_hexpireat_absolute_seconds() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        // Far future: 2099-01-01 ≈ 4_070_908_800 seconds.
        let args = make_args(&[b"h", b"4070908800", b"FIELDS", b"1", b"f"]);
        let r = hexpireat(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(1)]));
        assert_eq!(
            db.hash_get_field_ttl_ms(b"h", b"f"),
            Some(4_070_908_800_u64 * 1000)
        );
    }

    #[test]
    fn test_hpexpireat_absolute_millis() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let abs_ms = 4_070_908_800_000_u64;
        let s = abs_ms.to_string();
        let args = make_args(&[b"h", s.as_bytes(), b"FIELDS", b"1", b"f"]);
        let r = hpexpireat(&mut db, &args);
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(1)]));
        assert_eq!(db.hash_get_field_ttl_ms(b"h", b"f"), Some(abs_ms));
    }

    // ── HSET / HSETNX / HMSET / HDEL / HINCRBY on HashWithTtl ────────────────

    #[test]
    fn test_hset_works_on_ttl_encoded_hash() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1")]);
        // Promote to HashWithTtl via HEXPIRE.
        let args = make_args(&[b"h", b"60", b"FIELDS", b"1", b"a"]);
        assert_eq!(
            hexpire(&mut db, &args),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        // HSET on a different field should work — currently regresses to WRONGTYPE pre-fix.
        let r = hset(&mut db, &make_args(&[b"h", b"b", b"2"]));
        assert_eq!(r, Frame::Integer(1));
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"b"])),
            Frame::BulkString(Bytes::from_static(b"2"))
        );
    }

    #[test]
    fn test_hset_clears_ttl_on_overwrite() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1"), (b"b", b"2")]);
        // Set TTLs on both fields.
        assert_eq!(
            hexpire(
                &mut db,
                &make_args(&[b"h", b"60", b"FIELDS", b"2", b"a", b"b"])
            ),
            Frame::Array(framevec![Frame::Integer(1), Frame::Integer(1)])
        );
        // Overwrite 'a' via HSET → its TTL must be cleared.
        let r = hset(&mut db, &make_args(&[b"h", b"a", b"NEW"]));
        assert_eq!(r, Frame::Integer(0));
        assert_eq!(db.hash_get_field_ttl_ms(b"h", b"a"), None);
        // 'b' TTL must still be intact.
        assert!(db.hash_get_field_ttl_ms(b"h", b"b").is_some());
    }

    #[test]
    fn test_hset_clears_ttl_downgrades_when_last() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1")]);
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"60", b"FIELDS", b"1", b"a"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        // Overwrite the only TTL'd field; storage should downgrade to plain Hash.
        hset(&mut db, &make_args(&[b"h", b"a", b"NEW"]));
        // No TTL anywhere. HEXPIRE with XX must return -2 (no current TTL).
        let r = hexpire(
            &mut db,
            &make_args(&[b"h", b"60", b"XX", b"FIELDS", b"1", b"a"]),
        );
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_hsetnx_works_on_ttl_encoded_hash() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1")]);
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"60", b"FIELDS", b"1", b"a"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        // HSETNX a new field should succeed without WRONGTYPE.
        let r = hsetnx(&mut db, &make_args(&[b"h", b"b", b"2"]));
        assert_eq!(r, Frame::Integer(1));
    }

    #[test]
    fn test_hsetnx_does_not_clear_ttl_when_field_exists() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1")]);
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"60", b"FIELDS", b"1", b"a"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        // HSETNX on existing field — must NOT overwrite, must NOT clear TTL.
        let r = hsetnx(&mut db, &make_args(&[b"h", b"a", b"NEW"]));
        assert_eq!(r, Frame::Integer(0));
        assert!(db.hash_get_field_ttl_ms(b"h", b"a").is_some());
    }

    #[test]
    fn test_hmset_works_on_ttl_encoded_hash() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1")]);
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"60", b"FIELDS", b"1", b"a"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        // HMSET should not WRONGTYPE.
        let r = hmset(&mut db, &make_args(&[b"h", b"b", b"2", b"c", b"3"]));
        assert!(matches!(r, Frame::SimpleString(ref s) if s.as_ref() == b"OK"));
    }

    #[test]
    fn test_hmset_clears_ttl_on_overwrite() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1")]);
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"60", b"FIELDS", b"1", b"a"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        hmset(&mut db, &make_args(&[b"h", b"a", b"NEW"]));
        assert_eq!(db.hash_get_field_ttl_ms(b"h", b"a"), None);
    }

    #[test]
    fn test_hdel_works_on_ttl_encoded_hash() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1"), (b"b", b"2")]);
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"60", b"FIELDS", b"1", b"a"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        // HDEL on non-TTL'd field must work, not WRONGTYPE.
        let r = hdel(&mut db, &make_args(&[b"h", b"b"]));
        assert_eq!(r, Frame::Integer(1));
    }

    #[test]
    fn test_hdel_removes_ttl_sidecar_entry() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1"), (b"b", b"2")]);
        assert_eq!(
            hexpire(
                &mut db,
                &make_args(&[b"h", b"60", b"FIELDS", b"2", b"a", b"b"])
            ),
            Frame::Array(framevec![Frame::Integer(1), Frame::Integer(1)])
        );
        // Delete 'a' — its TTL entry must also be removed.
        hdel(&mut db, &make_args(&[b"h", b"a"]));
        assert_eq!(db.hash_get_field_ttl_ms(b"h", b"a"), None);
        // 'b' TTL still present.
        assert!(db.hash_get_field_ttl_ms(b"h", b"b").is_some());
    }

    #[test]
    fn test_hdel_downgrades_when_last_ttl_removed() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1"), (b"b", b"2")]);
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"60", b"FIELDS", b"1", b"a"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        hdel(&mut db, &make_args(&[b"h", b"a"]));
        // No TTLs left — encoding should downgrade to plain Hash. Indirect check:
        // HEXPIRE with XX on the surviving field must return -2 (no TTL).
        let r = hexpire(
            &mut db,
            &make_args(&[b"h", b"60", b"XX", b"FIELDS", b"1", b"b"]),
        );
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_hincrby_preserves_ttl() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"c", b"10")]);
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"60", b"FIELDS", b"1", b"c"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        let ttl_before = db.hash_get_field_ttl_ms(b"h", b"c");
        let r = hincrby(&mut db, &make_args(&[b"h", b"c", b"5"]));
        assert_eq!(r, Frame::Integer(15));
        assert_eq!(db.hash_get_field_ttl_ms(b"h", b"c"), ttl_before);
    }

    #[test]
    fn test_hincrbyfloat_preserves_ttl() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"c", b"10.5")]);
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"60", b"FIELDS", b"1", b"c"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        let ttl_before = db.hash_get_field_ttl_ms(b"h", b"c");
        let r = hincrbyfloat(&mut db, &make_args(&[b"h", b"c", b"1.5"]));
        assert!(matches!(r, Frame::BulkString(_)));
        assert_eq!(db.hash_get_field_ttl_ms(b"h", b"c"), ttl_before);
    }

    // ──────────────────────────────────────────────────────────────────────────
    // Phase 197 — Lazy + active expiration for hash fields with per-field TTL.
    // RED tests: must FAIL until the helpers + read-command refactor land.
    // ──────────────────────────────────────────────────────────────────────────

    /// Set an absolute-ms expiry on `field` inside hash at `key`.
    fn expire_field_at(db: &mut Database, key: &[u8], field: &[u8], abs_ms: u64) {
        let s = abs_ms.to_string();
        let r = hpexpireat(db, &make_args(&[key, s.as_bytes(), b"FIELDS", b"1", field]));
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::Integer(1)]),
            "hpexpireat must succeed for test setup"
        );
    }

    #[test]
    fn test_hget_skips_expired_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"alive", b"yes")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        assert_eq!(hget(&mut db, &make_args(&[b"h", b"f"])), Frame::Null);
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"alive"])),
            Frame::BulkString(Bytes::copy_from_slice(b"yes"))
        );
    }

    #[test]
    fn test_hgetall_omits_expired_fields() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"g", b"w")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        let result = hgetall(&mut db, &make_args(&[b"h"]));
        match result {
            Frame::Array(ref items) => {
                let keys: Vec<&[u8]> = items
                    .iter()
                    .step_by(2)
                    .filter_map(|fr| {
                        if let Frame::BulkString(b) = fr {
                            Some(b.as_ref())
                        } else {
                            None
                        }
                    })
                    .collect();
                assert!(
                    !keys.iter().any(|s| *s == b"f"),
                    "expired field must be absent"
                );
                assert!(
                    keys.iter().any(|s| *s == b"g"),
                    "live field must be present"
                );
            }
            _ => panic!("expected Array from HGETALL"),
        }
    }

    #[test]
    fn test_hexists_returns_zero_for_expired_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        assert_eq!(
            hexists(&mut db, &make_args(&[b"h", b"f"])),
            Frame::Integer(0)
        );
    }

    #[test]
    fn test_hlen_excludes_expired_fields() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"g", b"w")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        assert_eq!(hlen(&mut db, &make_args(&[b"h"])), Frame::Integer(1));
    }

    #[test]
    fn test_hmget_returns_nil_for_expired_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"g", b"w")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        let result = hmget(&mut db, &make_args(&[b"h", b"f", b"g"]));
        assert_eq!(
            result,
            Frame::Array(
                vec![Frame::Null, Frame::BulkString(Bytes::copy_from_slice(b"w")),].into()
            )
        );
    }

    #[test]
    fn test_hkeys_omits_expired_fields() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"g", b"w")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        let result = hkeys(&mut db, &make_args(&[b"h"]));
        match result {
            Frame::Array(ref items) => {
                let found: Vec<&[u8]> = items
                    .iter()
                    .filter_map(|fr| {
                        if let Frame::BulkString(b) = fr {
                            Some(b.as_ref())
                        } else {
                            None
                        }
                    })
                    .collect();
                assert!(!found.iter().any(|s| *s == b"f"));
                assert!(found.iter().any(|s| *s == b"g"));
            }
            _ => panic!("expected Array from HKEYS"),
        }
    }

    #[test]
    fn test_hvals_omits_expired_fields() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"g", b"w")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        let result = hvals(&mut db, &make_args(&[b"h"]));
        match result {
            Frame::Array(ref items) => {
                let vals: Vec<&[u8]> = items
                    .iter()
                    .filter_map(|fr| {
                        if let Frame::BulkString(b) = fr {
                            Some(b.as_ref())
                        } else {
                            None
                        }
                    })
                    .collect();
                assert!(
                    !vals.iter().any(|s| *s == b"v"),
                    "expired value must be absent"
                );
                assert!(
                    vals.iter().any(|s| *s == b"w"),
                    "live value must be present"
                );
            }
            _ => panic!("expected Array from HVALS"),
        }
    }

    #[test]
    fn test_hscan_omits_expired_fields() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"g", b"w")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        let result = hscan(&mut db, &make_args(&[b"h", b"0"]));
        if let Frame::Array(ref outer) = result {
            if let Frame::Array(ref inner) = outer[1] {
                let keys: Vec<&[u8]> = inner
                    .iter()
                    .step_by(2)
                    .filter_map(|fr| {
                        if let Frame::BulkString(b) = fr {
                            Some(b.as_ref())
                        } else {
                            None
                        }
                    })
                    .collect();
                assert!(
                    !keys.iter().any(|s| *s == b"f"),
                    "expired field must not appear"
                );
                assert!(keys.iter().any(|s| *s == b"g"), "live field must appear");
                return;
            }
        }
        panic!("unexpected HSCAN return shape: {:?}", result);
    }

    #[test]
    fn test_hrandfield_never_returns_expired_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        assert_eq!(hrandfield(&mut db, &make_args(&[b"h"])), Frame::Null);
        assert_eq!(
            hrandfield(&mut db, &make_args(&[b"h", b"1"])),
            Frame::Array(framevec![])
        );
    }

    #[test]
    fn test_active_tick_reaps_expired_fields() {
        use crate::server::expiration::expire_cycle_direct;
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"g", b"w")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        expire_cycle_direct(&mut db, &mut |_| {});
        assert_eq!(hget(&mut db, &make_args(&[b"h", b"f"])), Frame::Null);
        assert_eq!(hlen(&mut db, &make_args(&[b"h"])), Frame::Integer(1));
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"g"])),
            Frame::BulkString(Bytes::copy_from_slice(b"w"))
        );
    }

    #[test]
    fn test_active_tick_downgrades_hash_when_last_ttl_drained() {
        use crate::server::expiration::expire_cycle_direct;
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"g", b"w")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        expire_cycle_direct(&mut db, &mut |_| {});
        // After reaping the only TTL'd field, encoding must downgrade to plain Hash.
        // HEXPIRE XX on the surviving field must return -2 (no TTL).
        let r = hexpire(
            &mut db,
            &make_args(&[b"h", b"60", b"XX", b"FIELDS", b"1", b"g"]),
        );
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_active_tick_deletes_hash_when_all_fields_expired() {
        use crate::server::expiration::expire_cycle_direct;
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let exp = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", exp);
        db.set_cached_now_ms_for_test(exp + 1);
        expire_cycle_direct(&mut db, &mut |_| {});
        assert_eq!(
            hgetall(&mut db, &make_args(&[b"h"])),
            Frame::Array(framevec![])
        );
        assert_eq!(db.len(), 0);
    }

    #[test]
    fn test_hlen_o1_for_plain_hash_unchanged_complexity() {
        // Plain Hash (no TTL sidecar): HLEN must remain O(1) via HashMap::len().
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"a", b"1"), (b"b", b"2"), (b"c", b"3")]);
        assert_eq!(hlen(&mut db, &make_args(&[b"h"])), Frame::Integer(3));
    }

    // ──────────────────────────────────────────────────────────────────────────
    // Phase 198 — HEXPIRETIME / HPEXPIRETIME / HTTL / HPTTL / HPERSIST
    //
    // Return-code semantics (Valkey 9.0):
    //   -2  field does not exist in the hash (or key is missing)
    //   -1  field exists but has no TTL
    //   ≥0  actual value (absolute unix time or remaining ms/s)
    //    1  TTL removed (HPERSIST only)
    // ──────────────────────────────────────────────────────────────────────────

    #[test]
    fn test_hexpiretime_returns_neg2_for_missing_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let r = hexpiretime(&db, &make_args(&[b"h", b"FIELDS", b"1", b"nope"]));
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_hexpiretime_returns_neg1_for_no_ttl() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let r = hexpiretime(&db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-1)]));
    }

    #[test]
    fn test_hexpiretime_returns_absolute_seconds() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let abs_ms: u64 = 1_800_000_000_000; // fixed absolute ms
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        let r = hexpiretime(&db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::Integer((abs_ms / 1000) as i64)])
        );
    }

    #[test]
    fn test_hpexpiretime_returns_absolute_ms() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let abs_ms: u64 = 1_800_000_000_000;
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        let r = hpexpiretime(&db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(abs_ms as i64)]));
    }

    #[test]
    fn test_httl_returns_remaining_seconds() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let now_ms = db.now_ms();
        let abs_ms = now_ms + 60_000; // 60 seconds from now
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        let r = httl(&db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        // Should be ~60 (floor division, may be 59 depending on timing)
        match r {
            Frame::Array(ref items) => match &items[0] {
                Frame::Integer(n) => assert!(*n >= 59 && *n <= 60, "expected ~60s, got {}", n),
                other => panic!("expected Integer, got {:?}", other),
            },
            other => panic!("expected Array, got {:?}", other),
        }
    }

    #[test]
    fn test_httl_returns_zero_for_already_expired() {
        // Simulate "expired but not yet reaped": push cached_now_ms past the TTL.
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let abs_ms = db.now_ms() + 1_000;
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        // Advance time past expiry without running the reaper.
        db.set_cached_now_ms_for_test(abs_ms + 1);
        let r = httl(&db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        // Valkey returns 0 for already-expired-but-not-reaped fields.
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(0)]));
    }

    #[test]
    fn test_hpttl_returns_remaining_ms() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let now_ms = db.now_ms();
        let abs_ms = now_ms + 60_000;
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        let r = hpttl(&db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        match r {
            Frame::Array(ref items) => match &items[0] {
                Frame::Integer(n) => {
                    assert!(*n >= 59_000 && *n <= 60_000, "expected ~60000ms, got {}", n)
                }
                other => panic!("expected Integer, got {:?}", other),
            },
            other => panic!("expected Array, got {:?}", other),
        }
    }

    #[test]
    fn test_hpersist_removes_ttl_returns_one() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let abs_ms = db.now_ms() + 60_000;
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        let r = hpersist(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(1)]));
        // TTL must be gone now.
        assert_eq!(db.hash_get_field_ttl_ms(b"h", b"f"), None);
    }

    #[test]
    fn test_hpersist_returns_neg1_when_no_ttl() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let r = hpersist(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-1)]));
    }

    #[test]
    fn test_hpersist_returns_neg2_for_missing_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let r = hpersist(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"nope"]));
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_hpersist_downgrades_when_last_ttl_removed() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v"), (b"g", b"w")]);
        let abs_ms = db.now_ms() + 60_000;
        // Only field "f" gets a TTL.
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        let r = hpersist(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        assert_eq!(r, Frame::Array(framevec![Frame::Integer(1)]));
        // After removing the last TTL, hash must downgrade to plain Hash.
        // HEXPIRE with XX on "g" must return -2 (no TTL, confirming plain Hash encoding).
        let check = hexpire(
            &mut db,
            &make_args(&[b"h", b"60", b"XX", b"FIELDS", b"1", b"g"]),
        );
        assert_eq!(check, Frame::Array(framevec![Frame::Integer(-2)]));
    }

    #[test]
    fn test_hexpire_family_read_wrongtype_for_string_value() {
        // HTTL on a key holding a plain string must return WRONGTYPE.
        let mut db = Database::new();
        let set_args = make_args(&[b"mystr", b"hello"]);
        let _ = crate::command::string::set(&mut db, &set_args);
        let r = httl(&db, &make_args(&[b"mystr", b"FIELDS", b"1", b"f"]));
        assert!(
            matches!(&r, Frame::Error(e) if e.starts_with(b"WRONGTYPE")),
            "expected WRONGTYPE, got {:?}",
            r
        );
    }

    #[test]
    fn test_hexpire_family_read_missing_key_returns_neg2_per_field() {
        // Missing key: all requested fields return -2 (not an error).
        let db = Database::new();
        let r = httl(&db, &make_args(&[b"nokey", b"FIELDS", b"2", b"a", b"b"]));
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::Integer(-2), Frame::Integer(-2)])
        );
    }

    #[test]
    fn test_hexpire_family_read_numfields_zero_returns_error() {
        // numfields=0 must return ERR, consistent with HEXPIRE phase 196.
        let db = Database::new();
        let r = httl(&db, &make_args(&[b"h", b"FIELDS", b"0"]));
        assert!(
            matches!(&r, Frame::Error(_)),
            "expected ERR for numfields=0, got {:?}",
            r
        );
    }

    // ──────────────────────────────────────────────────────────────────────────
    // Phase 199 — HGETDEL / HGETEX atomic compound commands (issue #110).
    // RED tests: fail until handlers land in commit 3 and 4.
    // ──────────────────────────────────────────────────────────────────────────

    // ── HGETDEL tests ─────────────────────────────────────────────────────────

    #[test]
    fn test_hgetdel_returns_values_and_deletes() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f1", b"v1"), (b"f2", b"v2")]);
        let r = hgetdel(&mut db, &make_args(&[b"h", b"FIELDS", b"2", b"f1", b"f2"]));
        assert_eq!(
            r,
            Frame::Array(framevec![
                Frame::BulkString(Bytes::copy_from_slice(b"v1")),
                Frame::BulkString(Bytes::copy_from_slice(b"v2"))
            ])
        );
        // Both fields gone — key must have been removed.
        assert!(
            !db.exists(b"h"),
            "key must be deleted when last fields removed"
        );
    }

    #[test]
    fn test_hgetdel_returns_nil_for_missing_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f1", b"v1")]);
        let r = hgetdel(
            &mut db,
            &make_args(&[b"h", b"FIELDS", b"2", b"f1", b"nope"]),
        );
        assert_eq!(
            r,
            Frame::Array(framevec![
                Frame::BulkString(Bytes::copy_from_slice(b"v1")),
                Frame::Null
            ])
        );
    }

    #[test]
    fn test_hgetdel_deletes_key_when_last_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"only", b"one")]);
        let r = hgetdel(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"only"]));
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(b"one"))])
        );
        assert!(
            !db.exists(b"h"),
            "key must be deleted when hash becomes empty"
        );
    }

    #[test]
    fn test_hgetdel_on_listpack_encoded_hash() {
        // A freshly seeded small hash stays in listpack encoding.
        // HGETDEL must work on it without WRONGTYPE.
        let mut db = Database::new();
        seed_hash(&mut db, b"lp", &[(b"a", b"alpha"), (b"b", b"beta")]);
        let r = hgetdel(&mut db, &make_args(&[b"lp", b"FIELDS", b"1", b"a"]));
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(
                b"alpha"
            ))])
        );
        // The other field must still be retrievable.
        let remaining = hget(&mut db, &make_args(&[b"lp", b"b"]));
        assert_eq!(
            remaining,
            Frame::BulkString(Bytes::copy_from_slice(b"beta"))
        );
    }

    #[test]
    fn test_hgetdel_on_hash_with_ttl_removes_ttl_sidecar() {
        // Promote to HashWithTtl via HEXPIRE, then HGETDEL the TTL'd field.
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"val"), (b"g", b"other")]);
        let abs_ms = db.now_ms() + 60_000;
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        // Field "f" now has a TTL — HGETDEL must return its value AND remove the
        // TTL sidecar entry.
        let r = hgetdel(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(b"val"))])
        );
        // TTL sidecar entry must be gone.
        assert_eq!(
            db.hash_get_field_ttl_ms(b"h", b"f"),
            None,
            "TTL sidecar must be removed with the field"
        );
    }

    #[test]
    fn test_hgetdel_downgrades_when_last_ttl_removed() {
        // Seed hash with two fields; give only "f" a TTL.
        // Delete "f" via HGETDEL — the TTL sidecar is now empty.
        // Remaining field "g" must survive; HEXPIRE XX on "g" → -2 (no TTL),
        // confirming the encoding was downgraded to plain Hash.
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v1"), (b"g", b"v2")]);
        let abs_ms = db.now_ms() + 60_000;
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        let r = hgetdel(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(b"v1"))])
        );
        // After removing the last TTL field the encoding must downgrade.
        // HEXPIRE XX on "g" returns -2 (no TTL → plain Hash confirms downgrade).
        let check = hexpire(
            &mut db,
            &make_args(&[b"h", b"60", b"XX", b"FIELDS", b"1", b"g"]),
        );
        assert_eq!(
            check,
            Frame::Array(framevec![Frame::Integer(-2)]),
            "encoding must downgrade to plain Hash after last TTL removed"
        );
    }

    #[test]
    fn test_hgetdel_wrongtype_error() {
        let mut db = Database::new();
        db.set_string(b"s", Bytes::from_static(b"not_a_hash"));
        let r = hgetdel(&mut db, &make_args(&[b"s", b"FIELDS", b"1", b"f"]));
        assert!(
            matches!(&r, Frame::Error(e) if e.starts_with(b"WRONGTYPE")),
            "expected WRONGTYPE, got {:?}",
            r
        );
    }

    #[test]
    fn test_hgetdel_numfields_zero_returns_error() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let r = hgetdel(&mut db, &make_args(&[b"h", b"FIELDS", b"0"]));
        assert!(
            matches!(&r, Frame::Error(_)),
            "numfields=0 must be rejected, got {:?}",
            r
        );
    }

    // ── HGETEX tests ──────────────────────────────────────────────────────────

    #[test]
    fn test_hgetex_with_ex_updates_ttl() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"val")]);
        let now = db.now_ms();
        let r = hgetex(
            &mut db,
            &make_args(&[b"h", b"EX", b"60", b"FIELDS", b"1", b"f"]),
        );
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(b"val"))])
        );
        let ttl_ms = db
            .hash_get_field_ttl_ms(b"h", b"f")
            .expect("EX must set a TTL");
        // Should be approximately now + 60_000 ms (allow ±100 ms for test jitter).
        let expected = now + 60_000;
        assert!(
            (ttl_ms as i128 - expected as i128).abs() < 100,
            "expected TTL ~{} got {}",
            expected,
            ttl_ms
        );
    }

    #[test]
    fn test_hgetex_with_px_updates_ttl_in_ms() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"val")]);
        let now = db.now_ms();
        let r = hgetex(
            &mut db,
            &make_args(&[b"h", b"PX", b"5000", b"FIELDS", b"1", b"f"]),
        );
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(b"val"))])
        );
        let ttl_ms = db
            .hash_get_field_ttl_ms(b"h", b"f")
            .expect("PX must set a TTL");
        let expected = now + 5_000;
        assert!(
            (ttl_ms as i128 - expected as i128).abs() < 100,
            "expected TTL ~{} got {}",
            expected,
            ttl_ms
        );
    }

    #[test]
    fn test_hgetex_with_exat_sets_absolute_ttl() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"val")]);
        // Far future: 2099-01-01 ≈ 4_070_908_800 seconds.
        let r = hgetex(
            &mut db,
            &make_args(&[b"h", b"EXAT", b"4070908800", b"FIELDS", b"1", b"f"]),
        );
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(b"val"))])
        );
        assert_eq!(
            db.hash_get_field_ttl_ms(b"h", b"f"),
            Some(4_070_908_800_u64 * 1_000),
            "EXAT must store absolute ms"
        );
    }

    #[test]
    fn test_hgetex_with_pxat_sets_absolute_ms() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"val")]);
        let abs_ms = 4_070_908_800_000_u64;
        let s = abs_ms.to_string();
        let r = hgetex(
            &mut db,
            &make_args(&[b"h", b"PXAT", s.as_bytes(), b"FIELDS", b"1", b"f"]),
        );
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(b"val"))])
        );
        assert_eq!(
            db.hash_get_field_ttl_ms(b"h", b"f"),
            Some(abs_ms),
            "PXAT must store the exact ms value"
        );
    }

    #[test]
    fn test_hgetex_with_persist_removes_ttl() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"val")]);
        // Seed a TTL first.
        let abs_ms = db.now_ms() + 60_000;
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        assert!(
            db.hash_get_field_ttl_ms(b"h", b"f").is_some(),
            "pre-condition"
        );
        // HGETEX PERSIST must return the value and clear the TTL.
        let r = hgetex(
            &mut db,
            &make_args(&[b"h", b"PERSIST", b"FIELDS", b"1", b"f"]),
        );
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(b"val"))])
        );
        assert_eq!(
            db.hash_get_field_ttl_ms(b"h", b"f"),
            None,
            "PERSIST must clear the TTL"
        );
    }

    #[test]
    fn test_hgetex_without_mode_returns_values_unchanged_ttl() {
        // No TTL token — read only. Existing TTL must be preserved.
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"val")]);
        let abs_ms = db.now_ms() + 60_000;
        expire_field_at(&mut db, b"h", b"f", abs_ms);
        let r = hgetex(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"f"]));
        assert_eq!(
            r,
            Frame::Array(framevec![Frame::BulkString(Bytes::copy_from_slice(b"val"))])
        );
        // TTL unchanged.
        assert_eq!(
            db.hash_get_field_ttl_ms(b"h", b"f"),
            Some(abs_ms),
            "no-mode HGETEX must not alter the TTL"
        );
    }

    #[test]
    fn test_hgetex_returns_nil_for_missing_field() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"val")]);
        let r = hgetex(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"nope"]));
        assert_eq!(r, Frame::Array(framevec![Frame::Null]));
    }

    #[test]
    fn test_hgetex_mutually_exclusive_modes_return_error() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"v")]);
        let r = hgetex(
            &mut db,
            &make_args(&[b"h", b"EX", b"60", b"PX", b"1000", b"FIELDS", b"1", b"f"]),
        );
        assert!(
            matches!(&r, Frame::Error(_)),
            "EX + PX together must be rejected, got {:?}",
            r
        );
    }

    #[test]
    fn test_hgetex_wrongtype_error() {
        let mut db = Database::new();
        db.set_string(b"s", Bytes::from_static(b"not_a_hash"));
        let r = hgetex(
            &mut db,
            &make_args(&[b"s", b"EX", b"60", b"FIELDS", b"1", b"f"]),
        );
        assert!(
            matches!(&r, Frame::Error(e) if e.starts_with(b"WRONGTYPE")),
            "expected WRONGTYPE, got {:?}",
            r
        );
    }

    // ── min_expiry_ms invariant tests (perf/hash-with-ttl-fast-path) ─────────
    //
    // These tests verify that the cached minimum-expiry invariant is maintained
    // through all mutation paths so the O(1) fast path in HashRef::WithTtl is
    // always safe to take.

    /// HEXPIRE on two fields: min_expiry_ms must equal the smaller of the two.
    #[test]
    fn test_min_expiry_ms_tracks_minimum_across_hexpire_calls() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f1", b"v1"), (b"f2", b"v2")]);

        // Set f1 TTL to 2000 ms from epoch.
        db.set_cached_now_ms_for_test(0);
        hexpire(&mut db, &make_args(&[b"h", b"2", b"FIELDS", b"1", b"f1"]));
        // Set f2 TTL to 5000 ms from epoch (HPEXPIREAT sets absolute ms).
        hpexpireat(
            &mut db,
            &make_args(&[b"h", b"5000", b"FIELDS", b"1", b"f2"]),
        );

        // min must be 2000 (f1 is earlier).
        let min = db
            .hash_min_expiry_ms_for_test(b"h")
            .expect("should be HashWithTtl");
        assert_eq!(
            min, 2000,
            "min_expiry_ms should be the smallest TTL (f1=2000)"
        );
    }

    /// HPERSIST on the field that held the minimum: min must be recomputed to
    /// the next smallest TTL (not stay at the stale minimum).
    #[test]
    fn test_min_expiry_ms_recomputes_after_hpersist() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f1", b"v1"), (b"f2", b"v2")]);
        db.set_cached_now_ms_for_test(0);

        // f1 = 1000 ms, f2 = 5000 ms.  min = 1000.
        hpexpireat(
            &mut db,
            &make_args(&[b"h", b"1000", b"FIELDS", b"1", b"f1"]),
        );
        hpexpireat(
            &mut db,
            &make_args(&[b"h", b"5000", b"FIELDS", b"1", b"f2"]),
        );
        assert_eq!(db.hash_min_expiry_ms_for_test(b"h"), Some(1000));

        // Remove f1's TTL — min must now be 5000.
        hpersist(&mut db, &make_args(&[b"h", b"FIELDS", b"1", b"f1"]));
        let min = db
            .hash_min_expiry_ms_for_test(b"h")
            .expect("still HashWithTtl (f2 has TTL)");
        assert_eq!(min, 5000, "min must update to f2's TTL after f1 persisted");
    }

    /// HSET overwrite of the field holding the minimum TTL: min must be
    /// recomputed (HSET unconditionally clears the field's TTL).
    #[test]
    fn test_min_expiry_ms_recomputes_after_hset_overwrite() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f1", b"v1"), (b"f2", b"v2")]);
        db.set_cached_now_ms_for_test(0);

        // f1 = 1000 ms, f2 = 9000 ms.  min = 1000.
        hpexpireat(
            &mut db,
            &make_args(&[b"h", b"1000", b"FIELDS", b"1", b"f1"]),
        );
        hpexpireat(
            &mut db,
            &make_args(&[b"h", b"9000", b"FIELDS", b"1", b"f2"]),
        );
        assert_eq!(db.hash_min_expiry_ms_for_test(b"h"), Some(1000));

        // Overwrite f1 — HSET clears its TTL.
        hset(&mut db, &make_args(&[b"h", b"f1", b"new_val"]));

        // If still HashWithTtl (f2 still has TTL), min must be 9000.
        if let Some(min) = db.hash_min_expiry_ms_for_test(b"h") {
            assert_eq!(
                min, 9000,
                "min must update to f2's TTL after f1's TTL cleared by HSET"
            );
        }
        // (If f2 is the only TTL'd field, it may have downgraded to Hash if
        //  HSET also triggered downgrade — but with f2 still TTL'd that's not
        //  possible here; the variant stays HashWithTtl.)
    }

    /// Active reap of an expired field: min_expiry_ms must be recomputed so
    /// the fast path remains valid for the surviving TTL'd fields.
    #[test]
    fn test_min_expiry_ms_recomputes_after_active_reap() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f1", b"v1"), (b"f2", b"v2")]);
        db.set_cached_now_ms_for_test(0);

        // f1 expires at 500 ms, f2 expires at 9000 ms.  min = 500.
        hpexpireat(&mut db, &make_args(&[b"h", b"500", b"FIELDS", b"1", b"f1"]));
        hpexpireat(
            &mut db,
            &make_args(&[b"h", b"9000", b"FIELDS", b"1", b"f2"]),
        );
        assert_eq!(db.hash_min_expiry_ms_for_test(b"h"), Some(500));

        // Advance time past f1's expiry.
        db.set_cached_now_ms_for_test(600);
        db.reap_expired_fields_one_hash(b"h");

        // f1 was reaped; f2 still alive.  min must now be 9000.
        let min = db
            .hash_min_expiry_ms_for_test(b"h")
            .expect("h is still HashWithTtl with f2");
        assert_eq!(
            min, 9000,
            "min must be recomputed to f2's TTL after f1 reaped"
        );
    }

    /// Fast-path sanity: HGET on a HashWithTtl where now < min_expiry_ms
    /// returns the value directly without checking per-field TTLs.
    /// We verify correctness: no phantom nil return when the TTL is in the
    /// future.
    #[test]
    fn test_hget_returns_value_when_now_below_min_expiry() {
        let mut db = Database::new();
        seed_hash(&mut db, b"h", &[(b"f", b"val")]);
        db.set_cached_now_ms_for_test(0);

        // TTL 10 seconds in the future (absolute epoch ms = 10_000).
        hpexpireat(
            &mut db,
            &make_args(&[b"h", b"10000", b"FIELDS", b"1", b"f"]),
        );

        // now=0, min_expiry_ms=10000 → fast path: now < min.
        let r = hget(&mut db, &make_args(&[b"h", b"f"]));
        assert_eq!(
            r,
            Frame::BulkString(Bytes::from_static(b"val")),
            "HGET must return value when now < min_expiry_ms"
        );
    }

    /// Fast-path HLEN: with all TTLs in the future and now < min_expiry_ms,
    /// HLEN must return fields.len() in O(1) — no per-field scan.
    /// We verify correctness with 1000 fields: if the slow O(N) path were
    /// taken it would still produce the correct answer, but we assert the
    /// result is consistent with the fast path.
    #[test]
    fn test_hlen_fast_path_when_no_fields_expired() {
        let mut db = Database::new();
        // Seed 100 fields.
        let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..100)
            .map(|i| (format!("field{i}").into_bytes(), b"v".to_vec()))
            .collect();
        let pair_refs: Vec<(&[u8], &[u8])> = pairs
            .iter()
            .map(|(f, v)| (f.as_slice(), v.as_slice()))
            .collect();
        seed_hash(&mut db, b"h", &pair_refs);

        // Set all fields to expire at 99_999 ms.
        db.set_cached_now_ms_for_test(0);
        let mut hexpire_args: Vec<&[u8]> = vec![b"h", b"99999", b"FIELDS"];
        let count_str = pairs.len().to_string();
        hexpire_args.push(count_str.as_bytes());
        for (f, _) in &pairs {
            hexpire_args.push(f.as_slice());
        }
        hpexpireat(&mut db, &make_args(&hexpire_args));

        // now = 0, min = 99_999 → fast path fires.
        // HLEN must return 100.
        let r = hlen(&mut db, &make_args(&[b"h"]));
        assert_eq!(
            r,
            Frame::Integer(100),
            "HLEN fast path must return all 100 fields when now < min_expiry_ms"
        );

        // Also verify min is correctly set.
        let min = db.hash_min_expiry_ms_for_test(b"h").expect("HashWithTtl");
        assert!(min > 0, "min_expiry_ms must be set after HEXPIREAT");
        // pairs must live long enough for the hexpire_args references above
        drop(pairs);
    }

    // -----------------------------------------------------------------
    // WS6 — container-growth memory accounting (src/storage/db.rs).
    // -----------------------------------------------------------------

    #[test]
    fn test_estimated_memory_rises_with_hset_growth() {
        let mut db = Database::new();
        let value = vec![b'v'; 200];
        hset(&mut db, &make_args(&[b"h", b"f0", &value]));
        let after_one = db.estimated_memory();

        // Force the full-HashMap path (large elements skip the listpack
        // fast path) so this exercises the per-field `hash_field_cost`
        // delta tracking in `hash_write.rs::hset`, not the listpack
        // before/after snapshot.
        for i in 1..50 {
            let field = format!("f{i}");
            hset(&mut db, &make_args(&[b"h", field.as_bytes(), &value]));
        }
        let after_fifty = db.estimated_memory();
        assert!(
            after_fifty > after_one,
            "estimated_memory must rise as fields are added: after_one={after_one} \
             after_fifty={after_fifty}"
        );
        // Roughly 49 more fields at ~(field_len + 200 + 64) bytes each.
        assert!(
            after_fifty - after_one > 49 * 200,
            "growth must be at least proportional to the added field payload"
        );
    }

    #[test]
    fn test_estimated_memory_falls_with_hdel() {
        let mut db = Database::new();
        let value = vec![b'v'; 200];
        for i in 0..50 {
            let field = format!("f{i}");
            hset(&mut db, &make_args(&[b"h", field.as_bytes(), &value]));
        }
        let grown = db.estimated_memory();

        for i in 0..49 {
            let field = format!("f{i}");
            hdel(&mut db, &make_args(&[b"h", field.as_bytes()]));
        }
        let drained = db.estimated_memory();
        assert!(
            drained < grown,
            "estimated_memory must fall as fields are deleted: grown={grown} drained={drained}"
        );

        // Delete the last field too -- the key is removed entirely, and its
        // full entry cost (recomputed via `entry_overhead` in `db.remove`)
        // must be credited back down to (near-)zero.
        hdel(&mut db, &make_args(&[b"h", b"f49"]));
        assert_eq!(
            db.estimated_memory(),
            0,
            "estimated_memory must return to zero once the hash is fully drained \
             and the key removed"
        );
    }

    #[test]
    fn test_estimated_memory_overwrite_nets_correct_delta() {
        let mut db = Database::new();
        let small = vec![b'a'; 10];
        let big = vec![b'b'; 5_000];
        hset(&mut db, &make_args(&[b"h", b"f0", &small]));
        let small_mem = db.estimated_memory();

        // Overwriting the SAME field with a much bigger value must charge
        // the net delta, not silently ignore the growth (the original bug:
        // only the empty-container creation was ever charged).
        hset(&mut db, &make_args(&[b"h", b"f0", &big]));
        let big_mem = db.estimated_memory();
        assert!(
            big_mem > small_mem + 4_000,
            "overwriting a field with a much larger value must grow \
             estimated_memory proportionally: small={small_mem} big={big_mem}"
        );

        // Overwriting back down to a small value must credit the shrink.
        hset(&mut db, &make_args(&[b"h", b"f0", &small]));
        let shrunk_mem = db.estimated_memory();
        assert!(
            shrunk_mem < big_mem,
            "overwriting a field with a smaller value must shrink \
             estimated_memory: big={big_mem} shrunk={shrunk_mem}"
        );
    }

    #[test]
    fn test_estimated_memory_listpack_growth_and_upgrade() {
        let mut db = Database::new();
        // Small values stay on the listpack fast path (< hash-max-listpack-value).
        let value = vec![b'v'; 8];
        hset(&mut db, &make_args(&[b"h", b"f0", &value]));
        let one = db.estimated_memory();
        for i in 1..40 {
            let field = format!("f{i}");
            hset(&mut db, &make_args(&[b"h", field.as_bytes(), &value]));
        }
        let many = db.estimated_memory();
        assert!(
            many > one,
            "listpack-encoded hash growth must still be visible in \
             estimated_memory: one={one} many={many}"
        );
    }

    // ---------------------------------------------------------------------
    // HSTRLEN (moon#636)
    // ---------------------------------------------------------------------
    //
    // Every expectation captured from redis-server 8.6.1 on 2026-08-23.

    #[test]
    fn hstrlen_measures_the_field_value_not_the_field_name() {
        let mut db = Database::new();
        hset(&mut db, &make_args(&[b"h", b"f", b"hello world"]));
        // redis: 11 -- the VALUE's length. A field name of a different
        // length would make an implementation that measured the wrong
        // side agree by accident, so `f` (1) and `hello world` (11) are
        // deliberately different.
        assert_eq!(
            hstrlen(&mut db, &make_args(&[b"h", b"f"])),
            Frame::Integer(11)
        );
    }

    #[test]
    fn hstrlen_answers_zero_for_every_kind_of_absence() {
        let mut db = Database::new();
        hset(&mut db, &make_args(&[b"h", b"f", b"v"]));
        // redis answers :0 for a missing FIELD and a missing KEY alike --
        // it does not distinguish them, and does not return nil.
        assert_eq!(
            hstrlen(&mut db, &make_args(&[b"h", b"nope"])),
            Frame::Integer(0)
        );
        assert_eq!(
            hstrlen(&mut db, &make_args(&[b"nokey", b"f"])),
            Frame::Integer(0)
        );
        // An empty value is also :0 — indistinguishable from absent, which
        // is redis's behaviour and not a bug to be improved on.
        hset(&mut db, &make_args(&[b"h", b"empty", b""]));
        assert_eq!(
            hstrlen(&mut db, &make_args(&[b"h", b"empty"])),
            Frame::Integer(0)
        );
    }

    #[test]
    fn hstrlen_rejects_a_wrong_type_and_a_bad_arity() {
        let mut db = Database::new();
        db.set_string(b"str", Bytes::from_static(b"v"));
        assert!(
            matches!(hstrlen(&mut db, &make_args(&[b"str", b"f"])), Frame::Error(ref e)
                if e.starts_with(b"WRONGTYPE")),
            "a string key must answer WRONGTYPE, not :0"
        );
        for argv in [
            vec![b"h".as_slice()],
            vec![b"h".as_slice(), b"f", b"extra"],
            vec![],
        ] {
            assert!(
                matches!(hstrlen(&mut db, &make_args(&argv)), Frame::Error(ref e)
                    if e.starts_with(b"ERR wrong number of arguments")),
                "arity {} must be refused",
                argv.len()
            );
        }
    }

    /// The read-only twin must agree with the mutable one everywhere — a
    /// command answered from two dispatch paths that disagree is worse than
    /// one that is simply missing.
    #[test]
    fn hstrlen_readonly_matches_the_mutable_track() {
        let mut db = Database::new();
        hset(&mut db, &make_args(&[b"h", b"f", b"hello world"]));
        db.set_string(b"str", Bytes::from_static(b"v"));
        for argv in [
            vec![b"h".as_slice(), b"f"],
            vec![b"h".as_slice(), b"missing"],
            vec![b"nokey".as_slice(), b"f"],
            vec![b"str".as_slice(), b"f"],
            vec![b"h".as_slice()],
        ] {
            let args = make_args(&argv);
            let expected = hstrlen(&mut db, &args);
            let got = hstrlen_readonly(&db, &args, 0);
            assert_eq!(got, expected, "argv {argv:?}");
        }
    }

    // ── moon#897: a secondary write must not flatten a small hash ──────────
    //
    // `HINCRBY` and `HSETNX` reached for `get_or_create_hash`, whose contract
    // is an EAGER upgrade to the full `HashMap`. Either one on a three-field
    // hash left it `hashtable` — and because nothing demotes (moon#832), for
    // the key's lifetime. `HDEL` was the only hash secondary write that
    // survived, because it routes through the listpack-aware
    // `Database::hash_delete_field`; these guards pin all three together.
    //
    // Measured on ab91a23e vs redis 8.6.1 (policy aligned to moon's 128/64),
    // one shard, macOS: 24 divergences, every one an `OBJECT ENCODING` row
    // after HINCRBY/HSETNX or a field-ORDER row that only differs because the
    // container had been flattened into an unordered map.

    /// `OBJECT ENCODING`'s own source, so a guard cannot pass against some
    /// other notion of "compact" than the one a client sees.
    fn encoding_897(db: &mut Database, key: &[u8]) -> &'static str {
        db.get(key)
            .map(|e| e.value.as_redis_value().encoding_name())
            .unwrap_or("<missing>")
    }

    fn small_hash_897(db: &mut Database, fields: usize) {
        let mut argv: Vec<Vec<u8>> = vec![b"h".to_vec()];
        for i in 0..fields {
            argv.push(format!("f{i}").into_bytes());
            argv.push(format!("v{i}").into_bytes());
        }
        let refs: Vec<&[u8]> = argv.iter().map(|v| v.as_slice()).collect();
        assert_eq!(
            hset(db, &make_args(&refs)),
            Frame::Integer(fields as i64),
            "fixture HSET must create {fields} fields"
        );
        assert_eq!(
            encoding_897(db, b"h"),
            "listpack",
            "fixture must start compact"
        );
    }

    /// The headline: every hash secondary write leaves a SMALL hash compact.
    /// `HDEL` is in the table because it was already correct — it is the pin
    /// against regressing the one survivor.
    #[test]
    fn secondary_writes_keep_a_small_hash_listpack() {
        #[allow(clippy::type_complexity)]
        let writes: &[(&str, fn(&mut Database))] = &[
            ("HINCRBY existing field", |db| {
                hset(db, &make_args(&[b"h", b"n", b"10"]));
                assert_eq!(
                    hincrby(db, &make_args(&[b"h", b"n", b"5"])),
                    Frame::Integer(15)
                );
            }),
            ("HINCRBY new field", |db| {
                assert_eq!(
                    hincrby(db, &make_args(&[b"h", b"brand", b"7"])),
                    Frame::Integer(7)
                );
            }),
            ("HINCRBY on a non-integer value (error path)", |db| {
                hset(db, &make_args(&[b"h", b"s", b"notanum"]));
                assert!(matches!(
                    hincrby(db, &make_args(&[b"h", b"s", b"1"])),
                    Frame::Error(_)
                ));
            }),
            ("HSETNX new field", |db| {
                assert_eq!(
                    hsetnx(db, &make_args(&[b"h", b"brand", b"1"])),
                    Frame::Integer(1)
                );
            }),
            ("HSETNX existing field (no-op)", |db| {
                assert_eq!(
                    hsetnx(db, &make_args(&[b"h", b"f0", b"clobber"])),
                    Frame::Integer(0)
                );
            }),
            // moon#958: the eighth secondary writer, missed by moon#897.
            // HINCRBYFLOAT reached straight for the eager `get_or_create_hash`
            // while every sibling above had already been gated.
            ("HINCRBYFLOAT existing field", |db| {
                hset(db, &make_args(&[b"h", b"n", b"10"]));
                assert_eq!(
                    hincrbyfloat(db, &make_args(&[b"h", b"n", b"1.5"])),
                    Frame::BulkString(Bytes::from_static(b"11.5"))
                );
            }),
            ("HINCRBYFLOAT new field", |db| {
                assert_eq!(
                    hincrbyfloat(db, &make_args(&[b"h", b"brand", b"2.5"])),
                    Frame::BulkString(Bytes::from_static(b"2.5"))
                );
            }),
            ("HINCRBYFLOAT on a non-float value (error path)", |db| {
                hset(db, &make_args(&[b"h", b"s", b"notanum"]));
                assert!(matches!(
                    hincrbyfloat(db, &make_args(&[b"h", b"s", b"1"])),
                    Frame::Error(_)
                ));
            }),
            ("HDEL (already correct — pin)", |db| {
                assert_eq!(hdel(db, &make_args(&[b"h", b"f1"])), Frame::Integer(1));
            }),
        ];
        for (name, write) in writes {
            let mut db = Database::new();
            small_hash_897(&mut db, 3);
            write(&mut db);
            assert_eq!(
                encoding_897(&mut db, b"h"),
                "listpack",
                "{name}: a 3-field hash must still be compact after this write"
            );
        }
    }

    /// A key CREATED by one of these commands starts compact too — the old
    /// path fabricated a full `HashMap` on the very first touch.
    #[test]
    fn secondary_writes_create_a_compact_hash() {
        let mut db = Database::new();
        assert_eq!(
            hincrby(&mut db, &make_args(&[b"a", b"n", b"7"])),
            Frame::Integer(7)
        );
        assert_eq!(encoding_897(&mut db, b"a"), "listpack");
        assert_eq!(
            hsetnx(&mut db, &make_args(&[b"b", b"n", b"x"])),
            Frame::Integer(1)
        );
        assert_eq!(encoding_897(&mut db, b"b"), "listpack");
        // moon#958
        assert_eq!(
            hincrbyfloat(&mut db, &make_args(&[b"c", b"n", b"1.5"])),
            Frame::BulkString(Bytes::from_static(b"1.5"))
        );
        assert_eq!(encoding_897(&mut db, b"c"), "listpack");
    }

    /// The fix is "do not flatten a SMALL hash", not "never promote". Both
    /// sides of `hash-max-listpack-entries` and of `hash-max-listpack-value`,
    /// read from the ONE authority — never a literal threshold in this file.
    #[test]
    fn secondary_writes_still_promote_past_the_threshold() {
        use crate::storage::db::Shape;
        let limits = Database::new().encoding_limits();
        let max_items = limits.max_items(Shape::Hash);
        let max_value = limits.max_value(Shape::Hash);

        // ENTRIES axis. One field short of the limit, the write that fills it
        // stays compact; exactly at the limit, the write that pushes one past
        // it promotes. HSETNX and HINCRBY each ADD a field here.
        #[allow(clippy::type_complexity)]
        let adders: &[(&str, fn(&mut Database))] = &[
            ("HSETNX", |db| {
                assert_eq!(
                    hsetnx(db, &make_args(&[b"h", b"zz", b"1"])),
                    Frame::Integer(1)
                );
            }),
            ("HINCRBY", |db| {
                assert_eq!(
                    hincrby(db, &make_args(&[b"h", b"zz", b"1"])),
                    Frame::Integer(1)
                );
            }),
        ];
        for (name, add) in adders {
            for (start, want) in [(max_items - 1, "listpack"), (max_items, "hashtable")] {
                let mut db = Database::new();
                small_hash_897(&mut db, start);
                add(&mut db);
                assert_eq!(
                    encoding_897(&mut db, b"h"),
                    want,
                    "{name}: {start} fields + 1 must be {want}"
                );
                assert_eq!(
                    hlen(&mut db, &make_args(&[b"h"])),
                    Frame::Integer(start as i64 + 1),
                    "{name}: no field lost across the boundary"
                );
            }
        }

        // A field ALREADY in the container adds no entry, so a full listpack
        // stays compact under HINCRBY — which is what redis does.
        let mut db = Database::new();
        small_hash_897(&mut db, max_items);
        hset(&mut db, &make_args(&[b"h", b"f0", b"1"]));
        assert_eq!(
            hincrby(&mut db, &make_args(&[b"h", b"f0", b"1"])),
            Frame::Integer(2)
        );
        assert_eq!(encoding_897(&mut db, b"h"), "listpack");

        // VALUE axis, both sides. The element measured is the longer of the
        // field and the value.
        let at = vec![b'v'; max_value];
        let past = vec![b'v'; max_value + 1];
        for (elem, want) in [(&at, "listpack"), (&past, "hashtable")] {
            let mut db = Database::new();
            small_hash_897(&mut db, 3);
            assert_eq!(
                hsetnx(&mut db, &make_args(&[b"h", b"big", elem])),
                Frame::Integer(1)
            );
            assert_eq!(
                encoding_897(&mut db, b"h"),
                want,
                "HSETNX value len {}",
                elem.len()
            );

            let mut db = Database::new();
            small_hash_897(&mut db, 3);
            assert_eq!(
                hsetnx(&mut db, &make_args(&[b"h", elem, b"v"])),
                Frame::Integer(1)
            );
            assert_eq!(
                encoding_897(&mut db, b"h"),
                want,
                "HSETNX field len {}",
                elem.len()
            );

            let mut db = Database::new();
            small_hash_897(&mut db, 3);
            assert_eq!(
                hincrby(&mut db, &make_args(&[b"h", elem, b"3"])),
                Frame::Integer(3)
            );
            assert_eq!(
                encoding_897(&mut db, b"h"),
                want,
                "HINCRBY field len {}",
                elem.len()
            );
        }
    }

    /// moon#795: the compact encodings are byte-transparent only because the
    /// listpack integer encoding is reserved for CANONICAL spellings. Routing
    /// HSETNX into a listpack must not start normalising a caller's bytes,
    /// and HINCRBY must write back a spelling that round-trips.
    #[test]
    fn secondary_writes_preserve_numeric_looking_bytes() {
        let mut db = Database::new();
        small_hash_897(&mut db, 3);
        for (field, value) in [
            (&b"a"[..], &b"+5"[..]),
            (b"b", b"007"),
            (b"c", b"-0"),
            (b"d", b" 7"),
            (b"e", b"000000012345"),
            (b"f", b"12345"),
        ] {
            assert_eq!(
                hsetnx(&mut db, &make_args(&[b"h", field, value])),
                Frame::Integer(1)
            );
            assert_eq!(
                hget(&mut db, &make_args(&[b"h", field])),
                Frame::BulkString(Bytes::copy_from_slice(value)),
                "HSETNX must store {value:?} verbatim"
            );
        }
        assert_eq!(encoding_897(&mut db, b"h"), "listpack", "still compact");

        // HINCRBY's own write-back: `itoa` is canonical, so what goes in
        // comes back out unchanged, negatives and zero included.
        let mut db = Database::new();
        small_hash_897(&mut db, 3);
        for (inc, want) in [("-5", "-5"), ("0", "-5"), ("10", "5"), ("-5", "0")] {
            hincrby(&mut db, &make_args(&[b"h", b"n", inc.as_bytes()]));
            assert_eq!(
                hget(&mut db, &make_args(&[b"h", b"n"])),
                Frame::BulkString(Bytes::copy_from_slice(want.as_bytes())),
                "after HINCRBY by {inc}"
            );
        }
        assert_eq!(encoding_897(&mut db, b"h"), "listpack");
    }

    /// The semantics the routing must not disturb: replies, error strings,
    /// WRONGTYPE, and HSETNX's no-op-on-existing contract. Each is asserted
    /// against the byte string the pre-moon#897 code returned.
    #[test]
    fn secondary_write_semantics_are_unchanged() {
        let mut db = Database::new();
        small_hash_897(&mut db, 3);

        // HINCRBY on a non-integer value: the exact error, with the value and
        // the field count both untouched.
        hset(&mut db, &make_args(&[b"h", b"s", b"notanum"]));
        assert_eq!(
            hincrby(&mut db, &make_args(&[b"h", b"s", b"1"])),
            Frame::Error(Bytes::from_static(b"ERR hash value is not an integer"))
        );
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"s"])),
            Frame::BulkString(Bytes::from_static(b"notanum"))
        );

        // A bad INCREMENT is rejected before the container is consulted.
        assert_eq!(
            hincrby(&mut db, &make_args(&[b"h", b"n", b"abc"])),
            Frame::Error(Bytes::from_static(
                b"ERR value is not an integer or out of range"
            ))
        );

        // WRONGTYPE, both commands, from BOTH arms — the short argv takes the
        // new listpack arm, the 200-byte one is refused by the entry gate and
        // takes the full-form arm.
        db.set_string(b"str", Bytes::from_static(b"v"));
        let long = vec![b'x'; 200];
        for got in [
            hincrby(&mut db, &make_args(&[b"str", b"f", b"1"])),
            hsetnx(&mut db, &make_args(&[b"str", b"f", b"1"])),
            hincrby(&mut db, &make_args(&[b"str", &long, b"1"])),
            hsetnx(&mut db, &make_args(&[b"str", b"f", &long])),
        ] {
            assert!(matches!(got, Frame::Error(ref e) if e.starts_with(b"WRONGTYPE")));
        }

        // HSETNX's no-op contract: 0, the old value survives, HLEN unmoved.
        let before_len = hlen(&mut db, &make_args(&[b"h"]));
        assert_eq!(
            hsetnx(&mut db, &make_args(&[b"h", b"f0", b"clobber"])),
            Frame::Integer(0)
        );
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"f0"])),
            Frame::BulkString(Bytes::from_static(b"v0"))
        );
        assert_eq!(hlen(&mut db, &make_args(&[b"h"])), before_len);

        // Arity, both commands, both directions.
        for argv in [
            vec![b"h".as_slice(), b"f"],
            vec![b"h".as_slice(), b"f", b"1", b"2"],
        ] {
            assert!(matches!(
                hincrby(&mut db, &make_args(&argv)),
                Frame::Error(_)
            ));
            assert!(matches!(
                hsetnx(&mut db, &make_args(&argv)),
                Frame::Error(_)
            ));
        }
    }

    /// A per-field TTL promotes the container to `HashWithTtl`, which never
    /// compacts back. Both commands must fall THROUGH the listpack arm there
    /// and leave the sidecar intact — the TTL survives an HINCRBY, and
    /// HSETNX's no-op does not clear one.
    #[test]
    fn secondary_writes_leave_the_ttl_sidecar_alone() {
        let mut db = Database::new();
        small_hash_897(&mut db, 3);
        hset(&mut db, &make_args(&[b"h", b"n", b"1"]));
        assert_eq!(
            hexpire(&mut db, &make_args(&[b"h", b"100", b"FIELDS", b"1", b"n"])),
            Frame::Array(framevec![Frame::Integer(1)])
        );
        // The TTL took the container off the compact path for good.
        assert_eq!(encoding_897(&mut db, b"h"), "hashtable");

        assert_eq!(
            hincrby(&mut db, &make_args(&[b"h", b"n", b"1"])),
            Frame::Integer(2)
        );
        assert!(
            db.hash_get_field_ttl_ms(b"h", b"n").is_some(),
            "HINCRBY must preserve the field's TTL"
        );

        assert_eq!(
            hsetnx(&mut db, &make_args(&[b"h", b"n", b"zz"])),
            Frame::Integer(0)
        );
        assert!(
            db.hash_get_field_ttl_ms(b"h", b"n").is_some(),
            "HSETNX's no-op must not clear the field's TTL"
        );
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"n"])),
            Frame::BulkString(Bytes::from_static(b"2")),
            "HSETNX's no-op must not overwrite the value either"
        );

        // And a NEW field on the same TTL'd hash must still be INSERTED,
        // returning 1. This case is what makes the guard able to fail: the
        // no-op above answers `0`, which is also what a listpack arm that
        // mistook `Ok(None)` for "nothing to do" would answer — measured, a
        // mutation doing exactly that left all seven guards green until this
        // assertion existed. A brand-new field discriminates: the correct
        // answer is 1 and the field must be readable afterwards.
        assert_eq!(
            hsetnx(&mut db, &make_args(&[b"h", b"brand", b"9"])),
            Frame::Integer(1),
            "HSETNX must still insert a new field into a TTL'd hash"
        );
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"brand"])),
            Frame::BulkString(Bytes::from_static(b"9"))
        );
        assert_eq!(
            hlen(&mut db, &make_args(&[b"h"])),
            Frame::Integer(5),
            "f0 f1 f2 n brand"
        );
        assert!(
            db.hash_get_field_ttl_ms(b"h", b"brand").is_none(),
            "a newly inserted field carries no TTL"
        );
        assert!(
            db.hash_get_field_ttl_ms(b"h", b"n").is_some(),
            "and inserting one must not disturb another field's TTL"
        );
    }

    /// The memory ledger must survive the new routing (moon#788). Running
    /// `used_memory` after a listpack-path HINCRBY/HSETNX has to equal a
    /// from-scratch recompute, and it has to keep doing so across the
    /// promotion boundary — that is where the cost MODEL changes, and where a
    /// hand-copied settle tail would drift from HSET's.
    #[test]
    fn secondary_writes_keep_the_memory_ledger_honest() {
        use crate::storage::db::Shape;
        let max_items = Database::new().encoding_limits().max_items(Shape::Hash);
        for fields in [3usize, max_items - 1, max_items] {
            let mut db = Database::new();
            small_hash_897(&mut db, fields);
            hsetnx(&mut db, &make_args(&[b"h", b"zz", b"1"]));
            hincrby(&mut db, &make_args(&[b"h", b"zz", b"41"]));
            assert_eq!(
                hget(&mut db, &make_args(&[b"h", b"zz"])),
                Frame::BulkString(Bytes::from_static(b"42"))
            );
            let running = db.estimated_memory();
            db.recalculate_memory();
            let recomputed = db.estimated_memory();
            assert_eq!(
                running, recomputed,
                "{fields} fields: ledger drifted after the listpack-path writes \
                 ({running} B running vs {recomputed} B recomputed)"
            );
        }
    }

    // ── moon#942: the hash write path's duplicated work ─────────────────

    #[test]
    fn hdel_deletes_the_key_when_the_last_field_goes_in_any_argument_order() {
        // `hdel` tracked emptiness in `last_was_empty`, assigned on EVERY
        // iteration — including the ones that removed nothing. So the
        // emptiness observed when the last real field went was overwritten
        // by the `false` a later, absent field reported, and the key
        // survived as a hash with zero fields. `EXISTS h` then answers 1 on
        // a hash Redis has already deleted, and the empty container is
        // written to the AOF and shipped to replicas.
        //
        // The removal-last ordering is the control: it passed before this
        // fix and must keep passing after it.
        for (name, argv) in [
            ("removal first", [b"h".as_ref(), b"only", b"absent"]),
            ("removal last", [b"h".as_ref(), b"absent", b"only"]),
        ] {
            let mut db = Database::new();
            hset(&mut db, &make_args(&[b"h", b"only", b"v"]));
            assert_eq!(
                hdel(&mut db, &make_args(&argv)),
                Frame::Integer(1),
                "{name}: exactly one field existed to remove"
            );
            assert_eq!(
                hlen(&mut db, &make_args(&[b"h"])),
                Frame::Integer(0),
                "{name}: the hash must report zero fields"
            );
            assert_eq!(
                crate::command::key::exists(&mut db, &make_args(&[b"h"])),
                Frame::Integer(0),
                "{name}: an emptied hash must not leave its key behind"
            );
        }
    }

    #[test]
    fn hdel_across_the_listpack_and_hashtable_encodings_is_identical() {
        // The collapse rewrites the loop that drives both encodings. Run the
        // same batch against a compact hash and a full `HashMap` one and
        // require the same reply, the same survivors and the same key
        // lifetime.
        for fields in [4usize, 400usize] {
            let mut db = Database::new();
            let mut seed: Vec<&[u8]> = vec![b"h"];
            let owned: Vec<(Vec<u8>, Vec<u8>)> = (0..fields)
                .map(|i| {
                    (
                        format!("field-{i}").into_bytes(),
                        format!("value-{i}").into_bytes(),
                    )
                })
                .collect();
            for (f, v) in &owned {
                seed.push(f);
                seed.push(v);
            }
            assert_eq!(
                hset(&mut db, &make_args(&seed)),
                Frame::Integer(fields as i64)
            );

            assert_eq!(
                hdel(
                    &mut db,
                    &make_args(&[b"h", b"field-0", b"nope", b"field-1", b"field-0"])
                ),
                Frame::Integer(2),
                "{fields} fields: a repeated field counts once and an absent \
                 one counts zero"
            );
            assert_eq!(
                hlen(&mut db, &make_args(&[b"h"])),
                Frame::Integer(fields as i64 - 2),
                "{fields} fields: wrong survivor count"
            );
            assert_eq!(
                hget(&mut db, &make_args(&[b"h", b"field-2"])),
                Frame::BulkString(Bytes::from_static(b"value-2")),
                "{fields} fields: an untouched field changed"
            );
        }
    }

    #[test]
    fn hdel_on_a_wrongtype_key_errors_before_it_removes_anything() {
        let mut db = Database::new();
        db.set(
            b"str",
            crate::storage::entry::Entry::new_string(Bytes::from_static(b"v")),
        );
        match hdel(&mut db, &make_args(&[b"str", b"f"])) {
            Frame::Error(e) => assert!(
                e.starts_with(b"WRONGTYPE"),
                "expected WRONGTYPE, got {:?}",
                String::from_utf8_lossy(&e)
            ),
            other => panic!("expected WRONGTYPE, got {other:?}"),
        }
        assert!(
            db.data().get(b"str").is_some(),
            "a rejected HDEL must not remove the key"
        );
    }

    #[test]
    fn hdel_on_a_missing_key_answers_zero_and_creates_nothing() {
        let mut db = Database::new();
        let before = db.estimated_memory();
        assert_eq!(
            hdel(&mut db, &make_args(&[b"ghost", b"f"])),
            Frame::Integer(0)
        );
        assert!(
            db.data().get(b"ghost").is_none(),
            "HDEL must never fabricate a container"
        );
        assert_eq!(before, db.estimated_memory(), "HDEL on a miss cost bytes");
    }

    #[test]
    fn hincrby_on_a_listpack_round_trips_every_value_shape() {
        // The safety net for routing HINCRBY's listpack arm through
        // `Listpack::update_pair_value` — the ONE-scan primitive — instead of
        // `pair_value` followed by `replace_pair_value`, which located the
        // same field twice. The behaviours that must not move are every arm
        // of the value classification the first scan used to make.
        //
        // (a) absent field -> treated as 0 and appended.
        let mut db = Database::new();
        assert_eq!(
            hincrby(&mut db, &make_args(&[b"h", b"n", b"5"])),
            Frame::Integer(5)
        );
        // (b) integer-encoded entry (moon#795: canonical spellings only).
        assert_eq!(
            hincrby(&mut db, &make_args(&[b"h", b"n", b"-7"])),
            Frame::Integer(-2)
        );
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"n"])),
            Frame::BulkString(Bytes::from_static(b"-2"))
        );
        // (c) a STRING entry holding a non-canonical integer spelling. HSET
        //     stores the caller's bytes verbatim, so `007` is a `Str` entry
        //     that must still parse.
        hset(&mut db, &make_args(&[b"h", b"pad", b"007"]));
        assert_eq!(
            hincrby(&mut db, &make_args(&[b"h", b"pad", b"1"])),
            Frame::Integer(8)
        );
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"pad"])),
            Frame::BulkString(Bytes::from_static(b"8")),
            "the stored value is re-rendered canonically"
        );
        // (d) a STRING entry that is not an integer at all.
        hset(&mut db, &make_args(&[b"h", b"txt", b"abc"]));
        match hincrby(&mut db, &make_args(&[b"h", b"txt", b"1"])) {
            Frame::Error(e) => assert_eq!(&e[..], b"ERR hash value is not an integer"),
            other => panic!("expected the not-an-integer error, got {other:?}"),
        }
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"txt"])),
            Frame::BulkString(Bytes::from_static(b"abc")),
            "a rejected HINCRBY must leave the value alone"
        );
        // (e) the hash is still compact — moon#897's whole point.
        assert!(
            matches!(
                db.data().get(b"h").map(|e| e.value.as_redis_value()),
                Some(crate::storage::compact_value::RedisValueRef::HashListpack(
                    _
                ))
            ),
            "HINCRBY must not flatten a small hash (moon#897)"
        );
        // (f) the ledger still agrees with a fresh walk.
        let running = db.estimated_memory();
        db.recalculate_memory();
        assert_eq!(running, db.estimated_memory(), "ledger drifted — moon#788");
    }

    #[test]
    fn hset_and_hmset_refuse_a_non_argument_shaped_frame_before_writing() {
        // moon#823, re-pinned because the fused argument walk this branch
        // introduces folds the `all_args_are_bytes` pre-pass into the same
        // loop that measures the longest element. Both walks ran over
        // `args[1..]` and both must still refuse BEFORE the mutation window
        // opens — a partial write is applied on the master and, because
        // propagation is gated on the reply not being an error, never
        // reaches the AOF or a replica.
        for bad_at in [1usize, 2, 3] {
            let mut db = Database::new();
            let mut args = make_args(&[b"h", b"f1", b"v1", b"f2", b"v2"]);
            args[bad_at] = Frame::Integer(7);
            match hset(&mut db, &args) {
                Frame::Error(e) => assert!(
                    e.starts_with(b"ERR wrong number of arguments"),
                    "bad_at={bad_at}: got {:?}",
                    String::from_utf8_lossy(&e)
                ),
                other => panic!("bad_at={bad_at}: expected an error, got {other:?}"),
            }
            assert!(
                db.data().get(b"h").is_none(),
                "bad_at={bad_at}: HSET wrote part of a refused command"
            );

            let mut db = Database::new();
            let mut args = make_args(&[b"h", b"f1", b"v1", b"f2", b"v2"]);
            args[bad_at] = Frame::Integer(7);
            match hmset(&mut db, &args) {
                Frame::Error(_) => {}
                other => panic!("bad_at={bad_at}: expected an error, got {other:?}"),
            }
            assert!(
                db.data().get(b"h").is_none(),
                "bad_at={bad_at}: HMSET wrote part of a refused command"
            );
        }
    }

    #[test]
    fn hset_still_gates_on_the_longest_element_in_the_batch() {
        // The fused walk computes `max_elem` in the same pass that validates.
        // The element that decides the gate is the LONGEST one anywhere in
        // `args[1..]` — a long VALUE counts, not only a long field, and its
        // position in the batch must not matter.
        let limits = Database::new().encoding_limits();
        let long = vec![b'x'; limits.max_value(Shape::Hash) + 1];

        // Both commands fuse the walk, so both are exercised — and the
        // over-long element sits FIRST in one case and LAST in the other, so
        // a walk that keeps only the element it saw most recently fails here.
        for pos in ["field", "value"] {
            for cmd in ["HSET", "HMSET"] {
                let mut db = Database::new();
                let args = if pos == "field" {
                    make_args(&[b"h", &long, b"v", b"f2", b"v2"])
                } else {
                    make_args(&[b"h", b"f1", b"v1", b"f2", &long])
                };
                if cmd == "HSET" {
                    assert_eq!(hset(&mut db, &args), Frame::Integer(2));
                } else {
                    assert!(matches!(hmset(&mut db, &args), Frame::SimpleString(_)));
                }
                assert!(
                    matches!(
                        db.data().get(b"h").map(|e| e.value.as_redis_value()),
                        Some(crate::storage::compact_value::RedisValueRef::Hash(_))
                    ),
                    "{cmd}: an over-long {pos} anywhere in the batch must \
                     refuse the compact form (moon#896)"
                );
            }
        }

        // And the control: every element at the threshold stays compact.
        let at_limit = vec![b'x'; limits.max_value(Shape::Hash)];
        let mut db = Database::new();
        assert_eq!(
            hset(&mut db, &make_args(&[b"h", b"f1", &at_limit])),
            Frame::Integer(1)
        );
        assert!(
            matches!(
                db.data().get(b"h").map(|e| e.value.as_redis_value()),
                Some(crate::storage::compact_value::RedisValueRef::HashListpack(
                    _
                ))
            ),
            "the bound is inclusive (moon#896)"
        );
    }

    #[test]
    fn hdel_recomputes_the_ttl_minimum_across_a_multi_field_batch() {
        // The subtlest thing the HDEL collapse moved (moon#942). The
        // per-field spelling recomputed `min_expiry_ms` inside every call
        // that removed the field currently holding the minimum, so a batch
        // recomputed it once per such field. The batch now sets a flag and
        // recomputes ONCE, over the sidecar as it stands at the end.
        //
        // (a) the field holding the min goes, others survive.
        let mut db = Database::new();
        seed_hash(
            &mut db,
            b"h",
            &[(b"f1", b"v1"), (b"f2", b"v2"), (b"f3", b"v3")],
        );
        db.set_cached_now_ms_for_test(0);
        for (ts, f) in [
            (&b"1000"[..], &b"f1"[..]),
            (b"5000", b"f2"),
            (b"9000", b"f3"),
        ] {
            hpexpireat(&mut db, &make_args(&[b"h", ts, b"FIELDS", b"1", f]));
        }
        assert_eq!(db.hash_min_expiry_ms_for_test(b"h"), Some(1000));

        // One batch removes the min holder AND a field that is not the min.
        assert_eq!(
            hdel(&mut db, &make_args(&[b"h", b"f1", b"f3"])),
            Frame::Integer(2)
        );
        assert_eq!(
            db.hash_min_expiry_ms_for_test(b"h"),
            Some(5000),
            "the minimum must be recomputed from what SURVIVED the batch, not \
             from the state after the first removal"
        );

        // (b) removing every TTL'd field downgrades the encoding back to a
        //     plain `Hash`, exactly once, and leaves the untouched field.
        let mut db = Database::new();
        seed_hash(
            &mut db,
            b"h",
            &[(b"f1", b"v1"), (b"f2", b"v2"), (b"keep", b"v")],
        );
        db.set_cached_now_ms_for_test(0);
        for (ts, f) in [(&b"1000"[..], &b"f1"[..]), (b"5000", b"f2")] {
            hpexpireat(&mut db, &make_args(&[b"h", ts, b"FIELDS", b"1", f]));
        }
        assert!(db.hash_min_expiry_ms_for_test(b"h").is_some());
        assert_eq!(
            hdel(&mut db, &make_args(&[b"h", b"f1", b"f2"])),
            Frame::Integer(2)
        );
        assert_eq!(
            db.hash_min_expiry_ms_for_test(b"h"),
            None,
            "the last per-field TTL going must downgrade `HashWithTtl` back to \
             a plain `Hash` (moon#861)"
        );
        assert_eq!(
            hget(&mut db, &make_args(&[b"h", b"keep"])),
            Frame::BulkString(Bytes::from_static(b"v")),
            "the untouched field must survive the downgrade"
        );
        let running = db.estimated_memory();
        db.recalculate_memory();
        assert_eq!(
            running,
            db.estimated_memory(),
            "the sidecar box credit went missing across the batch downgrade \
             (moon#788/moon#861)"
        );
    }
}
