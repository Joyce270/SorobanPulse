//! Regression tests for:
//! - Issue #1766: Contract metadata provenance, change history, config bounds, and warehouse schema
//! - Issue #1773: Topic-based contract event filtering
//! - Issue #1778: Soroban event topic decoding conventions

use serde_json::json;
use soroban_pulse::config::ContractMetadataHistoryConfig;
use soroban_pulse::contract_metadata::{
    diff_metadata_fields, sanitize_actor, validate_change_reason, validate_history_action,
    validate_provenance_source, ContractMetadata,
};
use soroban_pulse::contract_specs::{
    decode_event_topic, decode_event_topics, decode_event_topics_from_event_data,
    extract_canonical_topic_symbol, parse_topic_filter, topic_matches_filter,
    validate_schema_version, MAX_EVENT_TOPICS,
};
use soroban_pulse::warehouse::schema_mapping::{
    contract_metadata_history_columns, contract_metadata_history_schema_bigquery,
    contract_metadata_history_schema_snowflake,
};
use std::str::FromStr;
use stellar_xdr::curr::{Int128Parts, Limits, ScAddress, ScSymbol, ScVal, WriteXdr};

fn b64_scval(v: ScVal) -> String {
    v.to_xdr_base64(Limits::none()).unwrap()
}

#[test]
fn metadata_provenance_validation_and_secret_redaction() {
    assert_eq!(validate_provenance_source("manual").unwrap(), "manual");
    assert_eq!(validate_provenance_source("BULK_IMPORT").unwrap(), "bulk_import");
    assert!(validate_provenance_source("untrusted_source").is_err());

    assert_eq!(validate_history_action("created").unwrap(), "created");
    assert_eq!(validate_history_action("deleted").unwrap(), "deleted");
    assert!(validate_history_action("truncate").is_err());

    assert_eq!(
        sanitize_actor(Some("Bearer secret-jwt-token")).as_deref(),
        Some("redacted-credential")
    );
    assert_eq!(
        sanitize_actor(Some("sk_live_abc123")).as_deref(),
        Some("redacted-credential")
    );
    assert_eq!(
        sanitize_actor(Some("registry-bot")).as_deref(),
        Some("registry-bot")
    );
    assert!(validate_change_reason(Some("Verified source repo")).is_ok());
    assert!(validate_change_reason(Some("bad\x00note")).is_err());
}

#[test]
fn metadata_diff_and_config_and_warehouse_schema() {
    let before = ContractMetadata {
        contract_id: "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA".to_string(),
        name: "Old Name".to_string(),
        description: None,
        project_url: None,
        source_repo: None,
        tags: vec!["defi".to_string()],
        verified: false,
    };
    let after = ContractMetadata {
        name: "New Name".to_string(),
        verified: true,
        ..before.clone()
    };
    assert_eq!(
        diff_metadata_fields(Some(&before), Some(&after)),
        vec!["name".to_string(), "verified".to_string()]
    );

    let cfg = ContractMetadataHistoryConfig::from_raw(Some("250"), Some("180"));
    assert_eq!(cfg.max_page_size, 250);
    assert_eq!(cfg.retention_days, 180);
    assert_eq!(
        ContractMetadataHistoryConfig::from_raw(Some("9999"), Some("0")),
        ContractMetadataHistoryConfig {
            max_page_size: 500,
            retention_days: 1,
        }
    );

    let cols = contract_metadata_history_columns();
    assert_eq!(
        contract_metadata_history_schema_bigquery()["fields"]
            .as_array()
            .unwrap()
            .len(),
        cols.len()
    );
    assert_eq!(contract_metadata_history_schema_snowflake().len(), cols.len());
}

#[test]
fn soroban_topic_decoding_conventions_and_filtering_fixtures() {
    let t0 = b64_scval(ScVal::Symbol(ScSymbol::try_from("transfer").unwrap()));
    let from = "GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN";
    let to = "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA";
    let t1 = b64_scval(ScVal::Address(ScAddress::from_str(from).unwrap()));
    let t2 = b64_scval(ScVal::Address(ScAddress::from_str(to).unwrap()));
    let t3 = b64_scval(ScVal::I128(Int128Parts { hi: 0, lo: 500_000 }));

    let event_data = json!({
        "topic": [t0, t1, t2, t3],
        "value": {"i128": {"hi": 0, "lo": 500_000}},
    });

    let decoded = decode_event_topics_from_event_data(&event_data);
    assert_eq!(decoded.len(), MAX_EVENT_TOPICS);
    assert_eq!(decoded[0].scval_type, "symbol");
    assert_eq!(decoded[0].display, "transfer");
    assert_eq!(decoded[0].encoding, "xdr_base64");
    assert_eq!(decoded[1].display, from);
    assert_eq!(decoded[2].display, to);
    assert_eq!(decoded[3].scval_type, "i128");
    assert_eq!(decoded[3].display, "500000");

    assert_eq!(
        extract_canonical_topic_symbol(&event_data["topic"][0]).as_deref(),
        Some("transfer")
    );

    let matching = parse_topic_filter(None, None, Some(to), None, Some("transfer,*")).unwrap();
    assert!(topic_matches_filter(&decoded, &matching));

    let non_matching = parse_topic_filter(Some("mint"), None, None, None, None).unwrap();
    assert!(!topic_matches_filter(&decoded, &non_matching));

    // Unknown/malformed topic handling is explicit and deterministic
    let unknown = decode_event_topic(0, &json!({"invalid_tag": true}));
    assert!(!unknown.decoded);
    assert_eq!(unknown.scval_type, "unknown");
    assert_eq!(unknown.display, "<unknown>");

    // Excess topics (>4) and invalid schema versions are rejected
    assert!(decode_event_topics(&[json!("a"), json!("b"), json!("c"), json!("d"), json!("e")]).is_err());
    assert_eq!(validate_schema_version("v2").unwrap(), "v2");
    assert!(validate_schema_version("v0").is_err());
}
