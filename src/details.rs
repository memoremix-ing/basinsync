//! Typed JSON0 details for multipart commits. Query parameters are ordinary strings.
use crate::lexidecimal::Viewpoint;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitDetails {
    #[serde(default, deserialize_with = "crate::json0::deserialize_text_map")]
    pub context: std::collections::BTreeMap<String, String>,
    #[serde(deserialize_with = "crate::json0::deserialize_covers")]
    pub covers: num_bigint::BigUint,
    pub edges: Vec<crate::heap::WirePointer>,
    #[serde(deserialize_with = "crate::json0::deserialize_text")]
    pub flow: String,
    #[serde(deserialize_with = "Option::deserialize")]
    pub leases: Option<WireLeases>,
    #[serde(deserialize_with = "crate::json0::deserialize_viewpoint")]
    pub viewpoint: Viewpoint,
    #[serde(deserialize_with = "crate::json0::deserialize_bytes")]
    pub sha384: Vec<u8>,
}

/// The Flow that some leases are of, and how strong they are, or the weakest and the strongest.
#[derive(Deserialize)]
#[serde(untagged)]
pub enum WireLeases {
    One(
        #[serde(deserialize_with = "crate::json0::deserialize_text")] String,
        #[serde(deserialize_with = "crate::json0::deserialize_bytes")] Vec<u8>,
    ),
    Ends(
        #[serde(deserialize_with = "crate::json0::deserialize_text")] String,
        #[serde(deserialize_with = "crate::json0::deserialize_bytes")] Vec<u8>,
        #[serde(deserialize_with = "crate::json0::deserialize_bytes")] Vec<u8>,
    ),
}
impl WireLeases {
    /// Those that something in `flow` relies on, which must be its own.
    pub fn of(self, flow: &str) -> anyhow::Result<crate::deltaflow::Leases> {
        let (named, ends) = match self {
            Self::One(named, strength) => (named, vec![strength]),
            Self::Ends(named, min, max) => (named, vec![min, max]),
        };
        anyhow::ensure!(
            crate::event::normalize_flow(&named)? == flow,
            "a marker relies only on leases of its own Flow"
        );
        crate::deltaflow::Leases::given(ends)
    }
}

/// Validate before journal publication: S3 metadata names are case-insensitive,
/// and context may use 1 KiB of S3's 2 KiB user-metadata budget, leaving the
/// rest for service metadata.
pub fn context_headers(
    context: &std::collections::BTreeMap<String, String>,
) -> anyhow::Result<axum::http::HeaderMap> {
    use anyhow::ensure;
    use axum::http::{HeaderMap, HeaderName, HeaderValue};
    let mut headers = HeaderMap::new();
    let mut size = 0;
    for (key, value) in context {
        ensure!(
            !key.is_empty() && !key.contains('\0'),
            "invalid context key"
        );
        let name = HeaderName::from_bytes(format!("x-amz-meta-ctx-{key}").as_bytes())?;
        ensure!(
            !headers.contains_key(&name),
            "duplicate context metadata name"
        );
        ensure!(
            value.bytes().all(|b| (32..=126).contains(&b)),
            "context values must be printable ASCII"
        );
        size += "ctx-".len() + key.len() + value.len();
        ensure!(
            size <= 1024,
            "context exceeds its 1 KiB user-metadata share"
        );
        headers.insert(name, HeaderValue::from_str(value)?);
    }
    Ok(headers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deltaflow::Leases;
    use base64::Engine;
    use num_bigint::BigUint;
    use proptest::prelude::*;

    #[test]
    fn context_is_json0_text_and_valid_s3_metadata() {
        let details: CommitDetails = serde_json::from_value(serde_json::json!({
            "flow":"f", "viewpoint":"0x0", "edges":[], "sha384":"0*", "covers":"0x0","leases":null,
            "context":{"Kind":"00x-literal", "empty":"", "0-key":"00"}
        }))
        .unwrap();
        let headers = context_headers(&details.context).unwrap();
        assert_eq!(headers["x-amz-meta-ctx-kind"], "0x-literal");
        assert_eq!(headers["x-amz-meta-ctx-empty"], "");
        assert_eq!(headers["x-amz-meta-ctx-0-key"], "0");
        for context in [
            serde_json::json!({"bad": "0x1"}),
            serde_json::json!({"bad":1}),
            serde_json::json!(null),
            serde_json::json!([]),
        ] {
            assert!(
                serde_json::from_value::<CommitDetails>(serde_json::json!({
                    "flow":"f", "viewpoint":"0x0", "edges":[], "sha384":"0*", "covers":"0x0","leases":null, "context":context
                }))
                .is_err()
            );
        }
        for context in [
            vec![("", "x")],
            vec![("a b", "x")],
            vec![("a\0b", "x")],
            vec![("a", "x\r\nx")],
            vec![("a", "雪")],
            vec![("A", "one"), ("a", "two")],
        ] {
            assert!(
                context_headers(
                    &context
                        .into_iter()
                        .map(|(k, v)| (k.to_owned(), v.to_owned()))
                        .collect()
                )
                .is_err()
            );
        }
        let sized = |n: usize| {
            context_headers(&std::collections::BTreeMap::from([(
                "a".into(),
                "x".repeat(n),
            )]))
        };
        // `ctx-` + `a` + value: 1024 bytes in all is the limit.
        assert!(sized(1019).is_ok());
        assert!(sized(1020).is_err());
    }

    #[test]
    fn covers_is_a_milestone_or_zero() {
        let details = serde_json::json!({
            "flow":"f", "viewpoint":"0x1", "edges":[], "sha384":"0*", "leases":null
        });
        assert!(serde_json::from_value::<CommitDetails>(details.clone()).is_err());
        let parse = |covers: serde_json::Value| {
            let mut details = details.clone();
            details["covers"] = covers;
            serde_json::from_value::<CommitDetails>(details).map(|details| details.covers)
        };
        assert_eq!(parse("0x0".into()).unwrap(), 0u8.into());
        assert_eq!(parse("0x1f".into()).unwrap(), 31u8.into());
        let most = format!("0x{}", "f".repeat(512));
        assert_eq!(parse(most.into()).unwrap().bits(), 2048);
        let more = format!("0x1{}", "0".repeat(512));
        for covers in ["0~0", "7", "0x", more.as_str()] {
            assert!(parse(covers.into()).is_err(), "{covers}");
        }
        assert!(parse(7.into()).is_err() && parse(serde_json::json!(null)).is_err());
    }

    #[test]
    fn json0_types_escaping_and_duplicate_rejection() {
        let details: CommitDetails = serde_json::from_str(
            r#"{"flow":"00x1","viewpoint":"0x100000000000000000000000000000000","edges":[],"covers":"0x0","leases":null,"sha384":"0*AP8"}"#,
        )
        .unwrap();
        assert_eq!(details.flow, "0x1");
        assert_eq!(
            details.viewpoint.decimal(),
            (BigUint::from(1u8) << 128usize).to_string()
        );
        assert_eq!(details.sha384, [0, 255]);
        for wire in ["0*AP8", "0*AP8=", "0%AP8=", "0%AP8"] {
            let details: CommitDetails = serde_json::from_value(serde_json::json!({
                "flow": "00", "viewpoint": "0x0", "edges":[],"covers":"0x0","leases":null,"sha384": wire,
            }))
            .unwrap();
            assert_eq!(details.flow, "0");
            assert_eq!(details.sha384, [0, 255]);
        }
        for wire in [
            r#"{"flow":"0x1","viewpoint":"0x0","edges":[],"covers":"0x0","leases":null,"sha384":"0*"}"#,
            r#"{"flow":"f","viewpoint":"0~0","edges":[],"covers":"0x0","leases":null,"sha384":"0*"}"#,
            r#"{"flow":"f","viewpoint":"0","edges":[],"covers":"0x0","leases":null,"sha384":"0*"}"#,
            r#"{"flow":"f","viewpoint":0,"edges":[],"covers":"0x0","leases":null,"sha384":"0*"}"#,
            r#"{"flow":"f","viewpoint":"0x0","edges":[],"covers":"0x0","leases":null,"sha384":"00*"}"#,
            r#"{"flow":"f","viewpoint":"0x0","edges":[],"covers":"0x0","leases":null,"sha384":"0*?"}"#,
            r#"{"flow":"f","viewpoint":"0x0","edges":[],"covers":"0x0","leases":null,"sha384":"0* AP8"}"#,
            r#"{"flow":"f","viewpoint":"0x0","edges":[],"covers":"0x0","leases":null,"sha384":"0*AP9"}"#,
            r#"{"flow":"f","flow":"g","viewpoint":"0x0","edges":[],"covers":"0x0","leases":null,"sha384":"0*"}"#,
            r#"{"flow":"f","viewpoint":"0x0","edges":[],"covers":"0x0","leases":null,"sha384":"0*","extra":0}"#,
        ] {
            assert!(
                serde_json::from_str::<CommitDetails>(wire).is_err(),
                "{wire}"
            );
        }
    }

    #[test]
    fn commit_edges_are_required_even_when_empty() {
        for edges in [
            None,
            Some(serde_json::Value::Null),
            Some(serde_json::json!({})),
            Some(serde_json::json!("[]")),
        ] {
            let mut value = serde_json::json!({"flow":"f","viewpoint":"0x0","covers":"0x0","leases":null,"sha384":"0*"});
            if let Some(edges) = edges {
                value["edges"] = edges;
            }
            assert!(serde_json::from_value::<CommitDetails>(value).is_err());
        }
    }

    #[test]
    fn leases_name_their_flow_and_one_strength_or_two() -> anyhow::Result<()> {
        #[derive(Deserialize)]
        struct Vectors {
            valid: Vec<crate::deltaflow::tests::GivenLeases>,
            invalid: Vec<serde_json::Value>,
        }
        let commit = |leases: &serde_json::Value| -> anyhow::Result<_> {
            let details: CommitDetails = serde_json::from_value(serde_json::json!({
                "flow":"f", "viewpoint":"0x1", "edges":[], "sha384":"0*", "covers":"0x0",
                "context":{}, "leases":leases
            }))?;
            Ok(details.leases)
        };
        let vectors: Vectors = serde_json::from_str(include_str!("../tests/vectors/leases.json"))?;
        for valid in vectors.valid {
            let leases = Leases::new(valid.min, valid.max)?;
            for given in valid.read.iter().chain([&valid.written]) {
                let given = commit(given)?.expect("some leases");
                assert_eq!(given.of(&valid.flow)?, leases);
                assert!(commit(&valid.written)?.unwrap().of("another").is_err());
            }
            // A journaled marker has them too.
            let journaled = flexbuffers::to_vec(&leases)?;
            assert_eq!(flexbuffers::from_slice::<Leases>(&journaled)?, leases);
        }
        for leases in vectors.invalid {
            let given = commit(&leases).and_then(|given| given.unwrap().of("f"));
            assert!(given.is_err(), "{leases}");
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn arbitrary_precision_and_bytes(value in prop::collection::vec(any::<u8>(), 0..512)) {
            let integer = BigUint::from_bytes_be(&value);
            let wire = serde_json::json!({
                "flow": "f", "viewpoint": format!("0x{integer:x}"),
                "edges":[],"covers":"0x0","leases":null,"sha384": format!("0*{}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&value)),
            });
            let details: CommitDetails = serde_json::from_value(wire).unwrap();
            prop_assert_eq!(details.sha384, value);
            prop_assert_eq!(details.viewpoint.decimal(), integer.to_string());
        }
    }
}
