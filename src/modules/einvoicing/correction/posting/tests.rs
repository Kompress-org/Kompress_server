use common::cell_input::value_writes;
use common::proto::kompress::{
    einvoicing as api, table_definition as td,
    tables_data::{PostTableDataRequest, PutTableDataRequest},
    xml::{XmlMapping, XmlMappingNode, XmlNamespace},
};
use tokio::sync::mpsc;

use crate::catalog::shared::cell::Cell;
use crate::modules::einvoicing::{
    received::{CAC, CBC, INVOICE},
    service,
    tests::database::{peppol_format, setup_accounts},
};
use crate::modules::xml::{
    service as xml,
    tests::database::{PROFILE, setup},
};
use crate::tables_data::{post_table_data, put_table_data};

#[sqlx::test(migrations = false)]
async fn correction_and_owned_rows_do_not_post_or_replace_an_existing_posting(pool: sqlx::PgPool) {
    let (db, _) = setup(&pool, &["xml", "einvoicing", "accounting"]).await;
    setup_accounts(&db, "EUR").await;
    for (table, name, field_type) in [
        ("bills", "Form", "text"),
        ("bill_rows", "Parent", "link(bills)"),
    ] {
        crate::table_definition::post_table_definition(
            &db,
            td::PostTableDefinitionRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                columns: vec![
                    td::ColumnDefinition {
                        name: name.into(),
                        field_type: field_type.into(),
                        ..Default::default()
                    },
                    td::ColumnDefinition {
                        name: "accounting".into(),
                        field_type: "accounting".into(),
                        ..Default::default()
                    },
                ],
                row_display_columns: vec!["name".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }

    let format = service::put_format(&db, peppol_format()).await.unwrap();
    let mapping = XmlMapping {
        profile_name: PROFILE.into(),
        name: "Bills".into(),
        table_name: "bills".into(),
        root_element: "Invoice".into(),
        namespaces: [("", INVOICE), ("basic", CBC), ("aggregate", CAC)]
            .into_iter()
            .map(|(prefix, uri)| XmlNamespace {
                prefix: prefix.into(),
                uri: uri.into(),
            })
            .collect(),
        nodes: vec![
            XmlMappingNode {
                path: "basic:InvoiceTypeCode".into(),
                column: "Form".into(),
                value: "380".into(),
                ..Default::default()
            },
            XmlMappingNode {
                path: "aggregate:InvoiceLine".into(),
                repeat_table: "bill_rows".into(),
                column: "Parent".into(),
                ..Default::default()
            },
            XmlMappingNode {
                path: "aggregate:InvoiceLine/basic:ID".into(),
                column: "name".into(),
                ..Default::default()
            },
        ],
    };
    let channel = |name: &str| api::Channel {
        profile_name: PROFILE.into(),
        name: name.into(),
        mapping: name.into(),
        format: format.name.clone(),
        protocol: api::Protocol::SapiSk.into(),
        ..Default::default()
    };
    xml::put_mapping(&db, mapping.clone()).await.unwrap();
    service::put_channel(&db, channel("Bills")).await.unwrap();

    let (indexer, _rx) = mpsc::channel(64);
    let insert = |table: &str, number: &str, extra: Option<(&str, Cell)>| {
        let amount =
            common::iso_money::money_from_decimal(rust_decimal::Decimal::ONE, "EUR").unwrap();
        let data = value_writes(
            [
                ("name".into(), Cell::Text(number.into()).to_proto()),
                ("account".into(), Cell::Text("518".into()).to_proto()),
                ("debit".into(), Cell::Money(amount).to_proto()),
                (
                    "tax_point_date".into(),
                    Cell::Temporal("2027-01-05".into()).to_proto(),
                ),
            ]
            .into_iter()
            .chain(extra.map(|(key, value)| (key.to_owned(), value.to_proto()))),
        );
        post_table_data(
            &db,
            PostTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: table.into(),
                data,
            },
            &indexer,
        )
    };
    let row = |id| Some(("Parent", Cell::Link { id, version: None }));
    let correction = || Some(("Form", Cell::Text("384".into())));
    let original = insert("bills", "A1", None).await.unwrap();
    assert_eq!(original.module_records.len(), 1);

    // Updating a posted header must reject the entire edit, including the
    // change in type. A subsequent line under that header still posts.
    let change = |id, revision| {
        put_table_data(
            &db,
            PutTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: "bills".into(),
                id,
                expected_revision: revision,
                data: value_writes([("Form".into(), Cell::Text("384".into()).to_proto())]),
            },
            &indexer,
        )
    };
    let error = change(original.inserted_id, original.row_revision)
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        crate::i18n::text("server-correction-posted")
    );
    let line = insert("bill_rows", "A2", row(original.inserted_id))
        .await
        .unwrap();
    assert_eq!(line.module_records.len(), 1);

    let corrected = insert("bills", "B1", correction()).await.unwrap();
    assert!(corrected.module_records.is_empty());
    let corrected_line = insert("bill_rows", "B2", row(corrected.inserted_id))
        .await
        .unwrap();
    assert!(corrected_line.module_records.is_empty());
    let changed = put_table_data(
        &db,
        PutTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "bill_rows".into(),
            id: corrected_line.inserted_id,
            expected_revision: corrected_line.row_revision,
            data: value_writes([("name".into(), Cell::Text("B3".into()).to_proto())]),
        },
        &indexer,
    )
    .await
    .unwrap();
    assert!(changed.module_records.is_empty());

    // Another outbound mapping of the same records as fixed 380s cannot
    // cause either a missed ordinary posting or a new correction posting.
    let mut conflicting = mapping;
    conflicting.name = "Other bills".into();
    conflicting.nodes[0].column.clear();
    xml::put_mapping(&db, conflicting).await.unwrap();
    service::put_channel(&db, channel("Other bills"))
        .await
        .unwrap();
    let error = insert("bills", "C1", correction()).await.unwrap_err();
    assert_eq!(
        error.message(),
        crate::i18n::text("server-correction-mapping-conflict")
    );

    let lines: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)"
    ).bind(PROFILE).fetch_one(&pool).await.unwrap();
    assert_eq!(lines, 2);
}
