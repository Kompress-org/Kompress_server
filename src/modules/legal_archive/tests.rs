use common::proto::komp_ac::legal_archive as api;
use common::proto::komp_ac::table_definition::DeleteProfileRequest;
use common::proto::komp_ac::xml as xml_api;

use super::{EntryKind, service, text};
use crate::modules::xml::tests::database::{PROFILE, create_table, insert, setup};

#[test]
fn xml_is_searched_by_its_text_and_attribute_values() {
    let xml = br#"<?xml version="1.0"?><Invoice xmlns:cbc="urn:cbc"><cbc:ID>FA-1</cbc:ID>
        <cbc:Total currencyID="EUR">12.30</cbc:Total><Note/></Invoice>"#;
    assert_eq!(text::searchable("application/xml", xml), "FA-1 12.30 EUR");
    assert_eq!(text::searchable("text/plain", b"Invoice 7"), "Invoice 7");
    assert_eq!(text::searchable("application/pdf", b"%PDF-1.7"), "");
}

#[test]
fn kinds_round_trip_and_unspecified_means_any() {
    for kind in [EntryKind::File, EntryKind::Document, EntryKind::Xml] {
        assert_eq!(EntryKind::parse(kind.as_str()).unwrap(), kind);
        assert_eq!(
            EntryKind::from_proto(kind.to_proto() as i32).unwrap(),
            Some(kind)
        );
    }
    assert_eq!(EntryKind::from_proto(0).unwrap(), None);
    assert!(EntryKind::from_proto(99).is_err());
    assert!(EntryKind::parse("pdf").is_err());
}

fn file(title: &str, content: &[u8]) -> api::StoreFileRequest {
    api::StoreFileRequest {
        profile_name: PROFILE.into(),
        title: title.into(),
        media_type: "text/plain".into(),
        content: content.to_vec(),
        ..Default::default()
    }
}

#[sqlx::test(migrations = false)]
async fn files_are_kept_immutable_and_listed_newest_first(pool: sqlx::PgPool) {
    let (db, writer) = setup(&pool, &["legal_archive"]).await;
    create_table(&db, "invoices", &[("Number", "text")]).await;
    let invoice = insert(&db, "invoices", &[("Number", "FA-1")]).await;

    let scan = service::store_file(
        &db,
        api::StoreFileRequest {
            source: Some(api::SourceRecord {
                table_name: "invoices".into(),
                record_id: invoice,
            }),
            metadata_json: r#"{"scanner": "office"}"#.into(),
            ..file("Received invoice", b"Supplier invoice FA-1")
        },
        Some(writer.actor),
    )
    .await
    .unwrap();
    assert_eq!(scan.kind, api::EntryKind::File as i32);
    assert_eq!(scan.search_text, "Supplier invoice FA-1");
    assert_eq!(scan.byte_size, 21);
    assert_eq!(
        scan.content_sha256,
        crate::digest::sha256_hex(b"Supplier invoice FA-1")
    );
    assert_eq!(scan.archived_by, writer.actor.to_string());
    let note = service::store_file(&db, file("Note", b"later"), None)
        .await
        .unwrap();

    let got = service::get_entry(&db, PROFILE, scan.id).await.unwrap();
    assert_eq!(got, scan);
    let all = service::list_entries(
        &db,
        &api::ListEntriesRequest {
            profile_name: PROFILE.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        all.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        [note.id, scan.id]
    );
    assert!(all.iter().all(|entry| entry.content.is_empty()));
    let of_invoice = service::list_entries(
        &db,
        &api::ListEntriesRequest {
            profile_name: PROFILE.into(),
            source: scan.source.clone(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(of_invoice.len(), 1);
    let older = service::list_entries(
        &db,
        &api::ListEntriesRequest {
            profile_name: PROFILE.into(),
            before_id: note.id,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(older.len(), 1);

    // Records are invalid without the essentials.
    for broken in [
        file(" ", b"x"),
        file("Empty", b""),
        api::StoreFileRequest {
            media_type: "pdf".into(),
            ..file("Bad type", b"x")
        },
        api::StoreFileRequest {
            metadata_json: "[1]".into(),
            ..file("Bad metadata", b"x")
        },
    ] {
        let error = service::store_file(&db, broken, None).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    // No writer may change or remove a record.
    assert!(
        sqlx::query("UPDATE legal_archive SET title = 'changed' WHERE id = $1")
            .bind(scan.id)
            .execute(&pool)
            .await
            .is_err()
    );
    assert!(
        sqlx::query("DELETE FROM legal_archive WHERE id = $1")
            .bind(scan.id)
            .execute(&pool)
            .await
            .is_err()
    );
    let error = crate::table_definition::delete_profile(
        &db,
        DeleteProfileRequest {
            profile_name: PROFILE.into(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);

    // Records are searchable through the catalog table.
    let indexed: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM search_index_outbox WHERE profile_name = $1 AND table_name = 'legal_archive'",
    )
    .bind(PROFILE)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(indexed, 2);
}

#[sqlx::test(migrations = false)]
async fn records_are_exported_as_xml_through_a_mapping(pool: sqlx::PgPool) {
    let (db, writer) = setup(&pool, &["xml", "legal_archive"]).await;
    create_table(&db, "invoices", &[("Number", "text")]).await;
    let invoice = insert(&db, "invoices", &[("Number", "FA-7")]).await;
    crate::modules::xml::service::put_mapping(
        &db,
        xml_api::XmlMapping {
            profile_name: PROFILE.into(),
            name: "Invoice".into(),
            table_name: "invoices".into(),
            root_element: "Invoice".into(),
            nodes: vec![xml_api::XmlMappingNode {
                path: "ID".into(),
                column: "Number".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let entry = service::store_xml(
        &db,
        api::StoreXmlRequest {
            profile_name: PROFILE.into(),
            mapping: "Invoice".into(),
            record_id: invoice,
            title: String::new(),
        },
        Some(writer.actor),
    )
    .await
    .unwrap();
    assert_eq!(entry.kind, api::EntryKind::Xml as i32);
    assert_eq!(entry.title, format!("Invoice {invoice}"));
    assert_eq!(entry.media_type, "application/xml");
    assert!(
        String::from_utf8(entry.content)
            .unwrap()
            .contains("<ID>FA-7</ID>")
    );
    assert_eq!(entry.search_text, "FA-7");
    assert_eq!(
        entry.source,
        Some(api::SourceRecord {
            table_name: "invoices".into(),
            record_id: invoice,
        })
    );
    let xml_only = service::list_entries(
        &db,
        &api::ListEntriesRequest {
            profile_name: PROFILE.into(),
            kind: api::EntryKind::File as i32,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(xml_only.is_empty());
}

fn mapping(table: &str, column: &str) -> xml_api::XmlMapping {
    xml_api::XmlMapping {
        profile_name: PROFILE.into(),
        name: "Invoice".into(),
        table_name: table.into(),
        root_element: "Invoice".into(),
        nodes: vec![xml_api::XmlMappingNode {
            path: "ID".into(),
            column: column.into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// What was authorized is what is archived: a mapping changed after its
/// template was authorized does not change what that template exports.
#[sqlx::test(migrations = false)]
async fn xml_is_archived_through_the_authorized_template(pool: sqlx::PgPool) {
    let (db, writer) = setup(&pool, &["xml", "legal_archive"]).await;
    create_table(&db, "invoices", &[("Number", "text")]).await;
    create_table(&db, "secrets", &[("Code", "text")]).await;
    let invoice = insert(&db, "invoices", &[("Number", "FA-7")]).await;
    insert(&db, "secrets", &[("Code", "TOP-SECRET")]).await;
    crate::modules::xml::service::put_mapping(&db, mapping("invoices", "Number"))
        .await
        .unwrap();
    let pinned = crate::modules::xml::service::template(&db, PROFILE, " invoice ")
        .await
        .unwrap();

    // The mapping now reads another table.
    crate::modules::xml::service::put_mapping(&db, mapping("secrets", "Code"))
        .await
        .unwrap();
    let current = crate::modules::xml::service::template(&db, PROFILE, "Invoice")
        .await
        .unwrap();
    assert_eq!(current.scopes[0].table_name, "secrets");

    let request = api::StoreXmlRequest {
        profile_name: PROFILE.into(),
        mapping: " invoice ".into(),
        record_id: invoice,
        title: String::new(),
    };
    let entry =
        service::store_xml_with_template(&db, request.clone(), &pinned, Some(writer.actor))
            .await
            .unwrap();
    let xml = String::from_utf8(entry.content).unwrap();
    assert!(xml.contains("<ID>FA-7</ID>"), "{xml}");
    assert!(!xml.contains("TOP-SECRET"), "{xml}");
    assert_eq!(
        entry.source,
        Some(api::SourceRecord {
            table_name: "invoices".into(),
            record_id: invoice,
        })
    );
    // Named by the mapping's stored name, not the caller's spelling.
    assert_eq!(entry.title, format!("Invoice {invoice}"));
    let metadata: serde_json::Value = serde_json::from_str(&entry.metadata_json).unwrap();
    assert_eq!(metadata, serde_json::json!({ "mapping": "Invoice" }));

    // A template of no table of this profile exports nothing.
    let mut foreign = pinned.clone();
    foreign.scopes[0].table_id = i64::MAX;
    let error = service::store_xml_with_template(&db, request, &foreign, None)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
}

#[sqlx::test(migrations = false)]
async fn the_module_must_be_enabled(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml"]).await;
    let error = service::store_file(&db, file("Note", b"x"), None)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}

struct RawRow {
    kind: &'static str,
    title: &'static str,
    media_type: &'static str,
    content: &'static [u8],
    byte_size: i64,
    content_sha256: String,
    prev_entry_sha256: Option<String>,
    chain_sha256: String,
    source: (Option<i64>, Option<i64>),
    metadata: serde_json::Value,
}

async fn insert_raw(pool: &sqlx::PgPool, schema_id: i64, row: RawRow) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "INSERT INTO legal_archive
             (schema_id, kind, title, media_type, content, byte_size, content_sha256,
              prev_entry_sha256, chain_sha256, source_table_id, source_record_id, metadata)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
         RETURNING id",
    )
    .bind(schema_id)
    .bind(row.kind)
    .bind(row.title)
    .bind(row.media_type)
    .bind(row.content)
    .bind(row.byte_size)
    .bind(row.content_sha256)
    .bind(row.prev_entry_sha256)
    .bind(row.chain_sha256)
    .bind(row.source.0)
    .bind(row.source.1)
    .bind(row.metadata)
    .fetch_one(pool)
    .await
}

/// A writer that bypasses the service still cannot store a malformed record.
#[sqlx::test(migrations = false)]
async fn database_constraints_reject_malformed_archive_rows(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    // Media type parameters are allowed.
    let first = service::store_file(
        &db,
        api::StoreFileRequest {
            media_type: "text/plain; charset=utf-8".into(),
            ..file("Note", b"first")
        },
        None,
    )
    .await
    .unwrap();
    let (schema_id, previous): (i64, String) =
        sqlx::query_as("SELECT schema_id, chain_sha256 FROM legal_archive WHERE id = $1")
            .bind(first.id)
            .fetch_one(&pool)
            .await
            .unwrap();
    let valid = || RawRow {
        kind: "file",
        title: "Raw",
        media_type: "application/vnd.oasis+xml",
        content: b"raw",
        byte_size: 3,
        content_sha256: crate::digest::sha256_hex(b"raw"),
        prev_entry_sha256: Some(previous.clone()),
        chain_sha256: crate::digest::sha256_hex(b"chain"),
        source: (Some(1), Some(7)),
        metadata: serde_json::json!({ "origin": "raw" }),
    };

    let cases: &[(&str, fn(&mut RawRow))] = &[
        ("legal_archive_kind_valid", |row| row.kind = "pdf"),
        ("legal_archive_title_nonempty", |row| row.title = "   "),
        ("legal_archive_media_type_valid", |row| row.media_type = "pdf"),
        ("legal_archive_media_type_valid", |row| row.media_type = "/plain"),
        ("legal_archive_media_type_valid", |row| row.media_type = "text/"),
        ("legal_archive_byte_size_matches", |row| {
            row.content = b"";
            row.byte_size = 0;
        }),
        ("legal_archive_byte_size_matches", |row| row.byte_size = 4),
        ("legal_archive_content_sha256_valid", |row| row.content_sha256 = "abc".into()),
        ("legal_archive_content_sha256_valid", |row| {
            row.content_sha256 = row.content_sha256.to_uppercase()
        }),
        ("legal_archive_chain_sha256_valid", |row| row.chain_sha256 = String::new()),
        ("legal_archive_prev_entry_sha256_valid", |row| {
            row.prev_entry_sha256 = Some("GENESIS".into())
        }),
        ("legal_archive_metadata_object", |row| row.metadata = serde_json::json!([1])),
        ("legal_archive_source_pair", |row| row.source = (Some(1), None)),
        ("legal_archive_source_pair", |row| row.source = (None, Some(7))),
        ("legal_archive_source_pair", |row| row.source = (Some(1), Some(0))),
    ];
    for &(constraint, change) in cases {
        let mut row = valid();
        change(&mut row);
        let error = insert_raw(&pool, schema_id, row).await.unwrap_err();
        assert_eq!(
            error.as_database_error().and_then(|db| db.constraint()),
            Some(constraint),
            "{error}"
        );
    }

    // A well-formed row passes every constraint.
    insert_raw(&pool, schema_id, valid()).await.unwrap();
}
