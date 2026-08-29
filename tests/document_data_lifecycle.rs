#[path = "common/mod.rs"]
mod test_support;

use serde_json::json;
use server::document_data::{
    DocumentDataChangeKind, DocumentDataRunInput, DocumentDataSnapshotInput,
    TypstTemplateVersionInput, create_run, register_typst_template_version,
    save_snapshot_version,
};

use crate::test_support::{setup_isolated_db, test_profile_name};

#[tokio::test]
async fn generated_document_pins_immutable_data_source_and_compiler_versions() {
    let pool = setup_isolated_db().await;
    let profile_name = test_profile_name(&pool).await;
    let schema_id = sqlx::query_scalar::<_, i64>("SELECT id FROM schemas WHERE name = $1")
        .bind(profile_name)
        .fetch_one(&pool)
        .await
        .unwrap();

    let first = register_typst_template_version(
        &pool,
        template_input(schema_id, "#let invoice = 1", "typst 0.13.1"),
    )
    .await
    .unwrap();
    let reused = register_typst_template_version(
        &pool,
        template_input(schema_id, "#let invoice = 1", "typst 0.13.1"),
    )
    .await
    .unwrap();
    assert_eq!(reused.id, first.id);
    assert_eq!(reused.version, 1);

    let changed = register_typst_template_version(
        &pool,
        template_input(schema_id, "#let invoice = 2", "typst 0.13.1"),
    )
    .await
    .unwrap();
    assert_eq!(changed.version, 2);

    let compiler_changed = register_typst_template_version(
        &pool,
        template_input(schema_id, "#let invoice = 2", "typst 0.14.0"),
    )
    .await
    .unwrap();
    assert_eq!(compiler_changed.version, 3);

    let run = create_run(
        &pool,
        DocumentDataRunInput {
            schema_id,
            created_by: None,
        },
    )
    .await
    .unwrap();
    let saved = save_snapshot_version(
        &pool,
        DocumentDataSnapshotInput {
            document_run_id: run.id,
            schema_id,
            source_records: json!([{"table_def_id": 10, "record_id": 55}]),
            template_version_id: first.id,
            data: json!({"number": "INV-001", "total": "42.00"}),
            change_kind: DocumentDataChangeKind::Generated,
            changed_by: None,
        },
    )
    .await
    .unwrap();
    assert_eq!(saved.snapshot.template_version_id, first.id);

    assert_eq!(first.source_code, "#let invoice = 1");
    assert_eq!(saved.snapshot.data["number"], "INV-001");

    assert!(
        sqlx::query(
            "UPDATE document_data_snapshots SET data = '{\"number\":\"changed\"}'::jsonb WHERE id = $1",
        )
        .bind(saved.snapshot.id)
        .execute(&pool)
        .await
        .is_err()
    );
    assert!(
        sqlx::query(
            "UPDATE document_data_snapshots SET version_number = version_number + 1 WHERE id = $1",
        )
        .bind(saved.snapshot.id)
        .execute(&pool)
        .await
        .is_err()
    );
    assert!(
        sqlx::query(
            "UPDATE document_data_snapshots SET created_at = created_at + INTERVAL '1 second' WHERE id = $1",
        )
        .bind(saved.snapshot.id)
        .execute(&pool)
        .await
        .is_err()
    );
    assert!(
        sqlx::query(
            "UPDATE typst_template_versions SET source_code = '#let changed = true' WHERE id = $1",
        )
        .bind(first.id)
        .execute(&pool)
        .await
        .is_err()
    );
}

fn template_input(
    schema_id: i64,
    source_code: &str,
    compiler: &str,
) -> TypstTemplateVersionInput {
    TypstTemplateVersionInput {
        schema_id,
        template_name: "invoice.typ".to_string(),
        source_code: source_code.to_string(),
        typst_compiler_version: compiler.to_string(),
        created_by: None,
    }
}
