use common::proto::kompress::legal_archive as api;
use common::proto::kompress::table_definition::DeleteProfileRequest;
use common::proto::kompress::xml as xml_api;

use super::{EntryKind, chain, service, storage, text};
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

async fn page(
    db: &crate::db::DatabaseContext,
    limit: i32,
    before_id: i64,
    query: &str,
) -> api::ListEntriesResponse {
    service::list_entries_page(
        db,
        &api::ListEntriesRequest {
            profile_name: PROFILE.into(),
            limit,
            before_id,
            query: query.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

fn ids(page: &api::ListEntriesResponse) -> Vec<i64> {
    page.entries.iter().map(|entry| entry.id).collect()
}

#[sqlx::test(migrations = false)]
async fn list_entries_supports_cursor_pagination_and_query_filter(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    let mut stored = Vec::new();
    for (title, content) in [
        ("Alpha invoice", &b"Supplier ACME"[..]),
        ("Beta", &b"Discount 50% off, code a_b"[..]),
        ("Gamma", &b"500 units, code axb"[..]),
    ] {
        let entry = service::store_file(&db, file(title, content), None)
            .await
            .unwrap();
        stored.push(entry);
    }
    let [alpha, beta, gamma] = [stored[0].id, stored[1].id, stored[2].id];

    // A full page reports more and where the next one starts.
    let first = page(&db, 2, 0, "").await;
    assert_eq!(ids(&first), [gamma, beta]);
    assert!(first.has_more);
    assert_eq!(first.next_before_id, first.entries[1].id);
    let second = page(&db, 2, first.next_before_id, "").await;
    assert_eq!(ids(&second), [alpha]);
    assert!(!second.has_more);
    assert_eq!(second.next_before_id, 0);

    // Exactly `limit` remaining entries is the last page.
    let exact = page(&db, 2, gamma, "").await;
    assert_eq!(ids(&exact), [beta, alpha]);
    assert!(!exact.has_more);
    assert_eq!(exact.next_before_id, 0);

    // The query matches title or searchable text, ignoring case and blanks.
    assert_eq!(ids(&page(&db, 0, 0, "ALPHA").await), [alpha]);
    assert_eq!(ids(&page(&db, 0, 0, " acme ").await), [alpha]);
    assert_eq!(ids(&page(&db, 0, 0, "   ").await), [gamma, beta, alpha]);

    // `%` and `_` are literal characters, not wildcards.
    assert_eq!(ids(&page(&db, 0, 0, "50%").await), [beta]);
    assert_eq!(ids(&page(&db, 0, 0, "a_b").await), [beta]);
    assert_eq!(ids(&page(&db, 0, 0, "%").await), [beta]);
    assert_eq!(ids(&page(&db, 0, 0, "_").await), [beta]);
}

/// A record is kept ten years unless the caller asks for a later day.
#[sqlx::test(migrations = false)]
async fn custom_retain_until_is_stored_and_past_dates_are_rejected(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    let ten_years: jiff_sqlx::Date =
        sqlx::query_scalar("SELECT (CURRENT_DATE + INTERVAL '10 years')::DATE")
            .fetch_one(&pool)
            .await
            .unwrap();
    let default = service::store_file(&db, file("Default", b"default"), None)
        .await
        .unwrap();
    assert_eq!(default.retain_until, ten_years.to_jiff().to_string());

    let custom = service::store_file(
        &db,
        api::StoreFileRequest {
            retain_until: " 2045-12-31 ".into(),
            ..file("Custom", b"custom")
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(custom.retain_until, "2045-12-31");
    let got = service::get_entry(&db, PROFILE, custom.id).await.unwrap();
    assert_eq!(got.retain_until, "2045-12-31");
    let listed = service::list_entries(
        &db,
        &api::ListEntriesRequest {
            profile_name: PROFILE.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|entry| (entry.id, entry.retain_until.as_str()))
            .collect::<Vec<_>>(),
        [
            (custom.id, "2045-12-31"),
            (default.id, default.retain_until.as_str()),
        ]
    );

    for retain_until in ["2000-01-01", "not-a-date"] {
        let error = service::store_file(
            &db,
            api::StoreFileRequest {
                retain_until: retain_until.into(),
                ..file("Rejected", b"rejected")
            },
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{retain_until}");
    }
    let stored: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM legal_archive")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, 2);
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
            retain_until: String::new(),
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
        retain_until: String::new(),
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
        "WITH entry AS (
             INSERT INTO legal_archive
                 (schema_id, kind, title, media_type, byte_size, content_sha256,
                  prev_entry_sha256, chain_sha256, source_table_id, source_record_id, metadata)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
             RETURNING id
         )
         INSERT INTO legal_archive_pending (id, content) SELECT id, $12 FROM entry RETURNING id",
    )
    .bind(schema_id)
    .bind(row.kind)
    .bind(row.title)
    .bind(row.media_type)
    .bind(row.byte_size)
    .bind(row.content_sha256)
    .bind(row.prev_entry_sha256)
    .bind(row.chain_sha256)
    .bind(row.source.0)
    .bind(row.source.1)
    .bind(row.metadata)
    .bind(row.content)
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

#[sqlx::test(migrations = false)]
async fn pending_content_must_match_the_index_before_it_can_be_read(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(PROFILE)
        .fetch_one(&pool)
        .await
        .unwrap();
    let id = insert_raw(
        &pool,
        schema_id,
        RawRow {
            kind: "file",
            title: "Short file",
            media_type: "text/plain",
            content: b"raw",
            byte_size: 4,
            content_sha256: crate::digest::sha256_hex(b"raw"),
            prev_entry_sha256: None,
            chain_sha256: crate::digest::sha256_hex(b"chain"),
            source: (None, None),
            metadata: serde_json::json!({}),
        },
    )
    .await
    .unwrap();
    let error = service::get_entry(&db, PROFILE, id).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    let report = service::verify_chain(&db, PROFILE).await.unwrap();
    assert!(!report.valid);
    assert_eq!(report.broken_entry_id, Some(id));
    assert_eq!(report.detail, "byte size does not match the content");
}

#[sqlx::test(migrations = false)]
async fn a_bad_pending_digest_rolls_back_the_index_and_queue(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    sqlx::raw_sql(
        "CREATE FUNCTION corrupt_pending() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
             NEW.content := 'two'::bytea;
             RETURN NEW;
         END;
         $$;
         CREATE TRIGGER corrupt_pending BEFORE INSERT ON legal_archive_pending
         FOR EACH ROW EXECUTE FUNCTION corrupt_pending()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let error = service::store_file(&db, file("Invoice", b"one"), None).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    let empty: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT 1 FROM legal_archive)
            AND NOT EXISTS (SELECT 1 FROM legal_archive_pending)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(empty);
}

// A mutable copy in the SQLx test database lets us simulate damaged archive
// records without weakening the immutability triggers on either real table.
async fn archive_copy(
    pool: &sqlx::PgPool,
    options: sqlx::postgres::PgPoolOptions,
) -> sqlx::PgPool {
    sqlx::raw_sql(
        "CREATE SCHEMA archive_copy;
         CREATE TABLE archive_copy.legal_archive AS
         SELECT entry.*, pending.content FROM legal_archive entry
         JOIN legal_archive_pending pending USING (id)",
    )
    .execute(pool)
    .await
    .unwrap();
    let connection = (*pool.connect_options()).clone().options([("search_path", "archive_copy")]);
    options.max_connections(1).connect_lazy_with(connection)
}

#[sqlx::test(migrations = false)]
async fn reads_prefer_pending_bytes_and_reject_corrupt_archive_content(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    let original = service::store_file(&db, file("Invoice", b"one"), None).await.unwrap();
    let archive = archive_copy(&pool, sqlx::postgres::PgPoolOptions::new()).await;
    let db = db.with_archive(archive.clone());
    sqlx::query("UPDATE archive_copy.legal_archive SET content = $1")
        .bind(&b"two"[..])
        .execute(&archive)
        .await
        .unwrap();
    assert_eq!(service::get_entry(&db, PROFILE, original.id).await.unwrap(), original);
    let overlap = service::verify_chain(&db, PROFILE).await.unwrap();
    assert!(!overlap.valid);
    assert_eq!(overlap.broken_entry_id, Some(original.id));

    sqlx::query("DELETE FROM legal_archive_pending WHERE id = $1")
        .bind(original.id)
        .execute(&pool)
        .await
        .unwrap();
    let error = service::get_entry(&db, PROFILE, original.id).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    let corrupt = service::verify_chain(&db, PROFILE).await.unwrap();
    assert_eq!(corrupt.broken_entry_id, Some(original.id));
    assert_eq!(corrupt.detail, "content does not match its digest");

    sqlx::query("DELETE FROM legal_archive").execute(&archive).await.unwrap();
    let error = service::get_entry(&db, PROFILE, original.id).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    let missing = service::verify_chain(&db, PROFILE).await.unwrap();
    assert!(!missing.valid);
    assert_eq!(missing.broken_entry_id, Some(original.id));
    assert_eq!(ids(&page(&db, 1, 0, "").await), [original.id]);
    archive.close().await;
}

#[sqlx::test(migrations = false)]
async fn verification_requires_an_exact_archive_prefix_and_all_pending_successors(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    let first = service::store_file(&db, file("First", b"one"), None).await.unwrap();
    let second = service::store_file(
        &db,
        api::StoreFileRequest {
            metadata_json: r#"{"value":1.5}"#.into(),
            ..file("Second", b"two")
        },
        None,
    )
    .await
    .unwrap();
    let archive = archive_copy(&pool, sqlx::postgres::PgPoolOptions::new()).await;
    let db = db.with_archive(archive.clone());
    let third = service::store_file(&db, file("Third", b"three"), None).await.unwrap();
    sqlx::query("DELETE FROM legal_archive_pending WHERE id = $1")
        .bind(first.id)
        .execute(&pool)
        .await
        .unwrap();
    let valid = service::verify_chain(&db, PROFILE).await.unwrap();
    assert!(valid.valid);
    assert_eq!(valid.verified_count, 3);

    // Both JSON values decode to the same number in Rust.
    sqlx::query(r#"UPDATE legal_archive SET metadata = '{"value":1.50}' WHERE id = $1"#)
        .bind(second.id)
        .execute(&archive)
        .await
        .unwrap();
    let changed = service::verify_chain(&db, PROFILE).await.unwrap();
    assert_eq!(changed.verified_count, 1);
    assert_eq!(changed.broken_entry_id, Some(second.id));

    sqlx::query("DELETE FROM legal_archive WHERE id = $1")
        .bind(second.id)
        .execute(&archive)
        .await
        .unwrap();
    sqlx::query("DELETE FROM legal_archive_pending WHERE id = $1")
        .bind(third.id)
        .execute(&pool)
        .await
        .unwrap();
    let gap = service::verify_chain(&db, PROFILE).await.unwrap();
    assert_eq!(gap.verified_count, 2);
    assert_eq!(gap.broken_entry_id, Some(third.id));
    archive.close().await;
}

#[sqlx::test(migrations = false)]
async fn verification_distinguishes_concurrent_appends_from_unindexed_records(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    service::store_file(&db, file("First", b"one"), None).await.unwrap();
    // The lazy pool connects after the index snapshot, before the archive SELECT.
    let writer = db.clone();
    let options = sqlx::postgres::PgPoolOptions::new().after_connect(move |conn, _| {
        let writer = writer.clone();
        Box::pin(async move {
            let late = service::store_file(&writer, file("Second", b"two"), None).await.unwrap();
            service::store_file(&writer, file("Third", b"three"), None).await.unwrap();
            sqlx::query(
                "INSERT INTO legal_archive
                 SELECT entry.*, pending.content FROM public.legal_archive entry
                 JOIN public.legal_archive_pending pending USING (id) WHERE entry.id >= $1",
            )
            .bind(late.id)
            .execute(conn)
            .await?;
            Ok(())
        })
    });
    let archive = archive_copy(&pool, options).await;
    let db = db.with_archive(archive.clone());
    let snapshot = service::verify_chain(&db, PROFILE).await.unwrap();
    assert!(snapshot.valid);
    assert_eq!(snapshot.verified_count, 1);
    let current = service::verify_chain(&db, PROFILE).await.unwrap();
    assert!(current.valid);
    assert_eq!(current.verified_count, 3);

    sqlx::raw_sql(
        "CREATE TEMP TABLE extra AS SELECT * FROM legal_archive LIMIT 1;
         UPDATE extra SET id = 9999;
         INSERT INTO legal_archive SELECT * FROM extra",
    )
    .execute(&archive)
    .await
    .unwrap();
    let extra = service::verify_chain(&db, PROFILE).await.unwrap();
    assert_eq!(extra.verified_count, 3);
    assert_eq!(extra.broken_entry_id, Some(9999));
    archive.close().await;
}

/// Every record links to the one before it, so a changed record breaks the
/// chain right where it was changed, and the table cannot be emptied.
#[sqlx::test(migrations = false)]
async fn chain_verification_detects_tampering_and_accepts_valid_chains(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    let mut ids = Vec::new();
    for (title, content) in [("First", "one"), ("Second", "two"), ("Third", "three")] {
        let entry = service::store_file(&db, file(title, content.as_bytes()), None)
            .await
            .unwrap();
        ids.push(entry.id);
    }
    let schema_id: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = $1")
        .bind(PROFILE)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut conn = pool.acquire().await.unwrap();
    assert_eq!(storage::verify_chain_on(&mut conn, schema_id, None).await.unwrap(), 3);

    // A profile without records has an empty, valid chain.
    let other: i64 =
        sqlx::query_scalar("INSERT INTO schemas (name) VALUES ('archive_other') RETURNING id")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(storage::verify_chain_on(&mut conn, other, None).await.unwrap(), 0);

    // Records are kept for ten years from the day they were archived.
    let retained = sqlx::query_scalar::<_, bool>(
        "SELECT retain_until = (CURRENT_DATE + INTERVAL '10 years')::DATE FROM legal_archive WHERE id = $1",
    )
    .bind(ids[0])
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(retained);

    // Nor can the whole table be emptied at once.
    let error = sqlx::query(
        "TRUNCATE TABLE legal_archive, legal_archive_pending, legal_archive_transfer_error",
    )
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        error.as_database_error().map(|database| database.message()),
        Some("Archived records are immutable"),
        "{error}"
    );
    assert_eq!(storage::verify_chain_on(&mut conn, schema_id, None).await.unwrap(), 3);

    // Content that does not match its digest breaks the chain at that record.
    let tip: String = sqlx::query_scalar("SELECT chain_sha256 FROM legal_archive WHERE id = $1")
        .bind(ids[2])
        .fetch_one(&pool)
        .await
        .unwrap();
    let forged = crate::digest::sha256_hex(b"forged");
    let tampered = insert_raw(
        &pool,
        schema_id,
        RawRow {
            kind: "file",
            title: "Tampered",
            media_type: "text/plain",
            content: b"real",
            byte_size: 4,
            chain_sha256: crate::digest::sha256_hex(b"tampered-chain"),
            content_sha256: forged,
            prev_entry_sha256: Some(tip),
            source: (None, None),
            metadata: serde_json::json!({}),
        },
    )
    .await
    .unwrap();
    let error = storage::verify_chain_on(&mut conn, schema_id, None).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    assert_eq!(
        error.message(),
        format!("Invalid legal archive chain at entry {tampered}")
    );

    // A first record whose chain digest covers another title is caught too.
    let genesis = crate::digest::sha256_hex(b"genesis");
    let empty_metadata = serde_json::json!({});
    let renamed = insert_raw(
        &pool,
        other,
        RawRow {
            kind: "file",
            title: "Genesis",
            media_type: "text/plain",
            content: b"genesis",
            byte_size: 7,
            chain_sha256: chain::digest(
                chain::CURRENT,
                &chain::Envelope {
                    previous: None,
                    content_sha256: &genesis,
                    kind: "file",
                    title: "Renamed",
                    media_type: "text/plain",
                    byte_size: 7,
                    source_table_id: None,
                    source_record_id: None,
                    metadata: &empty_metadata,
                    archived_by: None,
                    archived_at: jiff::Timestamp::from_microsecond(1_732_990_000_123_456).unwrap(),
                    retain_until: None,
                },
            ),
            content_sha256: genesis,
            prev_entry_sha256: None,
            source: (None, None),
            metadata: empty_metadata,
        },
    )
    .await
    .unwrap();
    let error = storage::verify_chain_on(&mut conn, other, None).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    assert_eq!(
        error.message(),
        format!("Invalid legal archive chain at entry {renamed}")
    );
}

/// Inserts a row whose chain digest covers the `hashed` metadata and
/// retention date while the row itself keeps the `stored` ones.
async fn insert_chain_row(
    pool: &sqlx::PgPool,
    schema_id: i64,
    previous: Option<&str>,
    hashed: (&serde_json::Value, jiff::civil::Date),
    stored: (&serde_json::Value, jiff::civil::Date),
    chain_version: i16,
) -> Result<i64, sqlx::Error> {
    use jiff_sqlx::ToSqlx;

    let content: &[u8] = b"raw";
    let content_sha256 = crate::digest::sha256_hex(content);
    let archived_at = jiff::Timestamp::from_microsecond(1_732_990_000_123_456).unwrap();
    let chain_sha256 = chain::digest(
        chain::CURRENT,
        &chain::Envelope {
            previous,
            content_sha256: &content_sha256,
            kind: "file",
            title: "Raw",
            media_type: "text/plain",
            byte_size: content.len() as i64,
            source_table_id: None,
            source_record_id: None,
            metadata: hashed.0,
            archived_by: None,
            archived_at,
            retain_until: Some(hashed.1),
        },
    );
    sqlx::query_scalar(
        "WITH entry AS (
             INSERT INTO legal_archive
                 (schema_id, kind, title, media_type, byte_size, content_sha256,
                  prev_entry_sha256, chain_sha256, chain_version, metadata, archived_at, retain_until)
             VALUES ($1, 'file', 'Raw', 'text/plain', $2, $3, $4, $5, $6, $7, $8, $9)
             RETURNING id
         )
         INSERT INTO legal_archive_pending (id, content) SELECT id, $10 FROM entry RETURNING id",
    )
    .bind(schema_id)
    .bind(content.len() as i64)
    .bind(content_sha256)
    .bind(previous)
    .bind(chain_sha256)
    .bind(chain_version)
    .bind(stored.0)
    .bind(archived_at.to_sqlx())
    .bind(stored.1.to_sqlx())
    .bind(content)
    .fetch_one(pool)
    .await
}

/// The chain covers every stored field, so a record whose metadata or
/// retention date differs from what was hashed breaks the chain there.
#[sqlx::test(migrations = false)]
async fn chain_detects_metadata_and_retention_tampering(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["legal_archive"]).await;
    let mut ids = Vec::new();
    for (title, content) in [("First", "one"), ("Second", "two")] {
        let entry = service::store_file(&db, file(title, content.as_bytes()), None)
            .await
            .unwrap();
        ids.push(entry.id);
    }
    for id in &ids {
        let version: i16 =
            sqlx::query_scalar("SELECT chain_version FROM legal_archive WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version, chain::CURRENT.as_i16());
    }
    let (schema_id, tip): (i64, String) =
        sqlx::query_as("SELECT schema_id, chain_sha256 FROM legal_archive WHERE id = $1")
            .bind(ids[1])
            .fetch_one(&pool)
            .await
            .unwrap();
    let mut conn = pool.acquire().await.unwrap();
    let report = chain::inspect_chain_on(&mut conn, schema_id, None).await.unwrap();
    assert_eq!(
        report,
        chain::ChainReport {
            valid: true,
            verified_count: 2,
            broken_entry_id: None,
            detail: String::new(),
        }
    );

    let honest = serde_json::json!({ "origin": "honest", "nested": { "b": 2, "a": 1 } });
    let forged = serde_json::json!({ "origin": "forged", "nested": { "b": 2, "a": 1 } });
    let retain = jiff::civil::date(2036, 11, 30);

    // Only known chain versions can be stored.
    let error = insert_chain_row(
        &pool,
        schema_id,
        Some(&tip),
        (&honest, retain),
        (&honest, retain),
        2,
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.as_database_error().and_then(|db| db.constraint()),
        Some("legal_archive_chain_version_valid"),
        "{error}"
    );

    // Metadata changed after hashing.
    let tampered = insert_chain_row(
        &pool,
        schema_id,
        Some(&tip),
        (&honest, retain),
        (&forged, retain),
        1,
    )
    .await
    .unwrap();
    let report = chain::inspect_chain_on(&mut conn, schema_id, None).await.unwrap();
    assert!(!report.valid);
    assert_eq!(report.verified_count, 2);
    assert_eq!(report.broken_entry_id, Some(tampered));
    assert!(!report.detail.is_empty());
    let error = storage::verify_chain_on(&mut conn, schema_id, None).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    assert_eq!(
        error.message(),
        format!("Invalid legal archive chain at entry {tampered}")
    );

    // A raw row that matches its digest verifies, so the stored timestamp,
    // date and metadata read back exactly as they were hashed.
    let other: i64 =
        sqlx::query_scalar("INSERT INTO schemas (name) VALUES ('archive_other') RETURNING id")
            .fetch_one(&pool)
            .await
            .unwrap();
    let genesis = insert_chain_row(
        &pool,
        other,
        None,
        (&honest, retain),
        (&honest, retain),
        1,
    )
    .await
    .unwrap();
    assert_eq!(storage::verify_chain_on(&mut conn, other, None).await.unwrap(), 1);

    // Retention changed after hashing.
    let genesis_sha256: String =
        sqlx::query_scalar("SELECT chain_sha256 FROM legal_archive WHERE id = $1")
            .bind(genesis)
            .fetch_one(&pool)
            .await
            .unwrap();
    let shortened = insert_chain_row(
        &pool,
        other,
        Some(&genesis_sha256),
        (&honest, retain),
        (&honest, jiff::civil::date(2030, 1, 1)),
        1,
    )
    .await
    .unwrap();
    let report = chain::inspect_chain_on(&mut conn, other, None).await.unwrap();
    assert!(!report.valid);
    assert_eq!(report.verified_count, 1);
    assert_eq!(report.broken_entry_id, Some(shortened));
}

fn as_user<T>(actor: uuid::Uuid, value: T) -> tonic::Request<T> {
    let mut request = tonic::Request::new(value);
    request.extensions_mut().insert(crate::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

fn code<T>(result: Result<T, tonic::Status>) -> tonic::Code {
    result.err().map_or(tonic::Code::Ok, |status| status.code())
}

async fn grant(pool: &sqlx::PgPool, table: &str, action: &str) {
    let object = crate::auth::rbac::resolve_table_object(pool, PROFILE, table)
        .await
        .unwrap()
        .unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('archivist', $1, $2)")
        .bind(object)
        .bind(action)
        .execute(pool)
        .await
        .unwrap();
    crate::auth::rbac::reload(pool).await.unwrap();
}

/// Archiving needs `insert` on the archive and `read` on what is archived;
/// reading the archive needs `read` on it.
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn grpc_enforces_archive_and_source_permissions(pool: sqlx::PgPool) {
    use crate::auth::rbac::action;
    use api::legal_archive_server::LegalArchive;

    let (db, writer) = setup(&pool, &["xml", "legal_archive"]).await;
    create_table(&db, "invoices", &[("Number", "text")]).await;
    let invoice = insert(&db, "invoices", &[("Number", "FA-9")]).await;
    crate::modules::xml::service::put_mapping(&db, mapping("invoices", "Number"))
        .await
        .unwrap();
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('archivist', 'data', FALSE)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE users SET role = 'archivist' WHERE id = $1")
        .bind(writer.actor)
        .execute(&pool)
        .await
        .unwrap();
    match crate::auth::rbac::init_rbac(&pool).await {
        Ok(()) => {}
        Err(crate::auth::error::AuthError::ConfigError(message))
            if message == "RBAC already initialized" =>
        {
            crate::auth::rbac::reload(&pool).await.unwrap();
        }
        Err(error) => panic!("{error}"),
    }
    let service = super::grpc::LegalArchiveService::new(db.clone());
    let actor = writer.actor;
    let sourced = || api::StoreFileRequest {
        source: Some(api::SourceRecord {
            table_name: "invoices".into(),
            record_id: invoice,
        }),
        ..file("Scan", b"scan")
    };
    let xml = || api::StoreXmlRequest {
        profile_name: PROFILE.into(),
        mapping: "Invoice".into(),
        record_id: invoice,
        title: String::new(),
        retain_until: String::new(),
    };
    let get = |id: i64| api::GetEntryRequest {
        profile_name: PROFILE.into(),
        id,
    };
    let list = || api::ListEntriesRequest {
        profile_name: PROFILE.into(),
        ..Default::default()
    };
    let denied = tonic::Code::PermissionDenied;

    // Without grants nothing is stored or read.
    assert_eq!(code(service.store_file(as_user(actor, file("Note", b"x"))).await), denied);
    assert_eq!(code(service.store_xml(as_user(actor, xml())).await), denied);
    assert_eq!(code(service.get_entry(as_user(actor, get(1))).await), denied);
    assert_eq!(code(service.list_entries(as_user(actor, list())).await), denied);

    // Inserting into the archive does not grant reading what is archived.
    grant(&pool, "legal_archive", action::INSERT).await;
    let note = service
        .store_file(as_user(actor, file("Note", b"x")))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(note.archived_by, actor.to_string());
    assert_eq!(code(service.store_file(as_user(actor, sourced())).await), denied);
    assert_eq!(code(service.store_xml(as_user(actor, xml())).await), denied);
    assert_eq!(code(service.get_entry(as_user(actor, get(note.id))).await), denied);
    assert_eq!(code(service.list_entries(as_user(actor, list())).await), denied);
    assert_eq!(
        code(
            service
                .verify_chain(as_user(
                    actor,
                    api::VerifyChainRequest {
                        profile_name: PROFILE.into(),
                    },
                ))
                .await
        ),
        denied
    );

    grant(&pool, "invoices", action::READ).await;
    grant(&pool, "legal_archive", action::READ).await;
    let scan = service
        .store_file(as_user(actor, sourced()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(scan.source, sourced().source);
    let exported = service
        .store_xml(as_user(actor, xml()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(exported.kind, api::EntryKind::Xml as i32);
    // Two ongoing full scans must leave individual reads available.
    let scans = service.verifications.try_acquire_many(2).unwrap();
    let busy = service.verify_chain(as_user(actor, api::VerifyChainRequest {
        profile_name: PROFILE.into(),
    })).await.unwrap_err();
    assert_eq!(busy.code(), tonic::Code::ResourceExhausted);
    let got = service
        .get_entry(as_user(actor, get(note.id)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(got, note);
    drop(scans);
    let listed = service
        .list_entries(as_user(actor, list()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        listed.entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
        [exported.id, scan.id, note.id]
    );
    let verified = service
        .verify_chain(as_user(
            actor,
            api::VerifyChainRequest {
                profile_name: PROFILE.into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(verified.valid);
    assert_eq!(verified.verified_count, 3);
    assert_eq!(verified.broken_entry_id, None);
    assert!(verified.detail.is_empty());
}
