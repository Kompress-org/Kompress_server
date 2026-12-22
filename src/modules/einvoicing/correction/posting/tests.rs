use common::cell_input::value_writes;
use common::proto::kompress::{
    einvoicing as api, table_definition as td,
    tables_data::{PostTableDataRequest, PutTableDataRequest},
    xml::{XmlMapping, XmlMappingNode, XmlNamespace},
};
use tokio::sync::mpsc;

use crate::catalog::shared::cell::Cell;
use crate::db::DatabaseContext;
use crate::modules::einvoicing::{
    received::{CAC, CBC, INVOICE},
    service,
    tests::database::{peppol_format, setup_accounts},
};
use crate::modules::xml::{
    service as xml,
    tests::database::{PROFILE, create_table, insert, setup},
};
use crate::tables_data::{post_table_data, put_table_data};
use crate::tables_data::operations::post_table_data::requires_serializable_insert;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rules {
    Header,
    Lines,
    LinesWithLinkedForm,
}

async fn bills(pool: &sqlx::PgPool, rules: Rules) -> (DatabaseContext, XmlMapping, api::Channel) {
    let (db, _) = setup(pool, &["xml", "einvoicing", "accounting"]).await;
    setup_accounts(&db, "EUR").await;
    for (table, name, field_type) in [
        ("bills", "Form", "text"),
        ("bill_rows", "Parent", "link(bills)"),
    ] {
        if (table == "bill_rows" && rules == Rules::Header) || (table == "bills" && rules == Rules::Lines) {
            create_table(&db, table, &[("name", "text"), (name, field_type)]).await;
            continue;
        }
        if table == "bills" && rules == Rules::LinesWithLinkedForm {
            create_table(&db, "forms", &[("Code", "text")]).await;
            create_table(&db, "bills", &[("name", "text"), ("Form", "link(forms)")]).await;
            continue;
        }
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
    let mut mapping = XmlMapping {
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
    if rules == Rules::LinesWithLinkedForm {
        mapping.nodes[0].via_column = "Form".into();
        mapping.nodes[0].column = "Code".into();
    }
    let channel = api::Channel {
        profile_name: PROFILE.into(),
        name: mapping.name.clone(),
        mapping: mapping.name.clone(),
        format: format.name,
        protocol: api::Protocol::SapiSk.into(),
        ..Default::default()
    };
    xml::put_mapping(&db, mapping.clone()).await.unwrap();
    service::put_channel(&db, channel.clone()).await.unwrap();
    (db, mapping, channel)
}

fn posting(table: &str, number: &str, extra: Option<(&str, Cell)>) -> PostTableDataRequest {
    let amount = common::iso_money::money_from_decimal(rust_decimal::Decimal::ONE, "EUR").unwrap();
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
    PostTableDataRequest {
        profile_name: PROFILE.into(),
        table_name: table.into(),
        data,
    }
}

#[sqlx::test(migrations = false)]
async fn correction_and_owned_rows_do_not_post_or_replace_an_existing_posting(pool: sqlx::PgPool) {
    let (db, mapping, mut channel) = bills(&pool, Rules::Header).await;
    let (indexer, _rx) = mpsc::channel(64);
    let insert = |table: &str, number: &str, extra: Option<(&str, Cell)>| {
        post_table_data(&db, posting(table, number, extra), &indexer)
    };
    let correction = || Some(("Form", Cell::Text("384".into())));
    let original = insert("bills", "A1", None).await.unwrap();
    assert_eq!(original.module_records.len(), 1);

    // Updating a posted header must reject the entire edit, including the change in type.
    let change = |id, revision, code: Cell| {
        put_table_data(
            &db,
            PutTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: "bills".into(),
                id,
                expected_revision: revision,
                data: value_writes([("Form".into(), code.to_proto())]),
            },
            &indexer,
        )
    };
    let error = change(original.inserted_id, original.row_revision, Cell::Text("384".into()))
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        crate::i18n::text("server-correction-posted")
    );
    let corrected = insert("bills", "B1", correction()).await.unwrap();
    assert!(corrected.module_records.is_empty());
    // Another outbound mapping of the same records as fixed 380s cannot
    // cause either a missed ordinary posting or a new correction posting.
    let mut conflicting = mapping;
    conflicting.name = "Other bills".into();
    conflicting.nodes[0].column.clear();
    xml::put_mapping(&db, conflicting).await.unwrap();
    channel.name = "Other bills".into();
    channel.mapping = channel.name.clone();
    service::put_channel(&db, channel)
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
    assert_eq!(lines, 1);
}

#[sqlx::test(migrations = false)]
async fn correction_lines_do_not_post_or_allow_reclassification(pool: sqlx::PgPool) {
    let (db, _, _) = bills(&pool, Rules::Lines).await;
    let (indexer, _rx) = mpsc::channel(64);
    let insert = |table: &str, number: &str, extra: Option<(&str, Cell)>| {
        post_table_data(&db, posting(table, number, extra), &indexer)
    };
    let row = |id| Some(("Parent", Cell::Link { id, version: None }));
    let change = |id, revision, code: Cell| {
        put_table_data(
            &db,
            PutTableDataRequest {
                profile_name: PROFILE.into(),
                table_name: "bills".into(),
                id,
                expected_revision: revision,
                data: value_writes([("Form".into(), code.to_proto())]),
            },
            &indexer,
        )
    };
    let original = crate::modules::xml::tests::database::insert(&db, "bills", &[("name", "A1")]).await;
    let line = insert("bill_rows", "A2", row(original))
        .await
        .unwrap();
    assert_eq!(line.module_records.len(), 1);

    let corrected = post_table_data(&db, PostTableDataRequest {
        profile_name: PROFILE.into(), table_name: "bills".into(),
        data: value_writes([
            ("name".into(), Cell::Text("B1".into()).to_proto()),
            ("Form".into(), Cell::Text("384".into()).to_proto()),
        ]),
    }, &indexer).await.unwrap();
    let corrected_line = insert("bill_rows", "B2", row(corrected.inserted_id))
        .await
        .unwrap();
    assert!(corrected_line.module_records.is_empty());
    // Neither an explicit 380 nor clearing the code may leave ordinary lines unposted.
    for form in [Cell::Text("380".into()), Cell::Empty] {
        let error = change(corrected.inserted_id, corrected.row_revision, form)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(error.message(), crate::i18n::text("server-correction-unposted-lines"));
    }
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

    let lines: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)"
    ).bind(PROFILE).fetch_one(&pool).await.unwrap();
    assert_eq!(lines, 1);
}

#[sqlx::test(migrations = false)]
async fn a_correction_with_automatic_lines_cannot_become_ordinary_without_a_header_rule(
    pool: sqlx::PgPool,
) {
    let (db, _, _) = bills(&pool, Rules::LinesWithLinkedForm).await;
    let template = xml::template(&db, PROFILE, "Bills").await.unwrap();
    {
        let mut connection = pool.acquire().await.unwrap();
        let header = template.scopes[0].table_id;
        let lines = template.scopes[1].table_id;
        assert!(!requires_serializable_insert(&mut connection, &[header]).await.unwrap());
        assert!(requires_serializable_insert(&mut connection, &[lines]).await.unwrap());
    }

    let correction = insert(&db, "forms", &[("Code", "384")]).await;
    let ordinary = insert(&db, "forms", &[("Code", "380")]).await;
    let link = |id| Cell::Link { id, version: None };
    let (indexer, _rx) = mpsc::channel(64);
    let draft = |name: &str| post_table_data(
        &db,
        PostTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "bills".into(),
            data: value_writes([
                ("name".into(), Cell::Text(name.into()).to_proto()),
                ("Form".into(), link(correction).to_proto()),
            ]),
        },
        &indexer,
    );
    let edit = |id, revision, column: &str, value: Cell| put_table_data(
        &db,
        PutTableDataRequest {
            profile_name: PROFILE.into(),
            table_name: "bills".into(),
            id,
            expected_revision: revision,
            data: value_writes([(column.into(), value.to_proto())]),
        },
        &indexer,
    );
    let line = |id, name: &str| post_table_data(
        &db,
        posting("bill_rows", name, Some(("Parent", link(id)))),
        &indexer,
    );

    let populated = draft("C1").await.unwrap();
    let id = populated.inserted_id;
    assert!(line(id, "C2").await.unwrap().module_records.is_empty());
    let before = xml::export(&db, PROFILE, &template, id).await.unwrap();
    assert!(before.contains(">384<") && before.contains(">C2<"));
    let error = edit(id, populated.row_revision, "Form", link(ordinary)).await.unwrap_err();
    assert_eq!(error.message(), crate::i18n::text("server-correction-unposted-lines"));
    assert_eq!(xml::export(&db, PROFILE, &template, id).await.unwrap(), before);
    // The failed edit did not consume the revision or create a posting.
    edit(id, populated.row_revision, "name", Cell::Text("C3".into())).await.unwrap();

    let empty = draft("D1").await.unwrap();
    let id = empty.inserted_id;
    let changed = edit(id, empty.row_revision, "Form", Cell::Empty).await.unwrap();
    assert_eq!(line(id, "D2").await.unwrap().module_records.len(), 1);
    edit(id, changed.row_revision, "name", Cell::Text("D3".into())).await.unwrap();
    let lines: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM journal_lines WHERE schema_id = (SELECT id FROM schemas WHERE name = $1)"
    ).bind(PROFILE).fetch_one(&pool).await.unwrap();
    assert_eq!(lines, 1);
}
