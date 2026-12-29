use super::*;
use crate::modules::connect_tables::setup;
use common::proto::kompress::{table_definition as td, tables_data as rows};
use serde_json::json;

async fn fixture(pool: PgPool) -> (Fixture, api::Connection) {
    let f = Fixture::new(pool).await;
    let db = &f.api.db;
    fixture::table(
        db,
        "global",
        "review_parts",
        &[
            ("Name", "text"),
            ("Line", "link(review_lines)"),
            ("Alternative", "link(review_lines)"),
        ],
    )
    .await;
    fixture::table(
        db,
        "global",
        "review_details",
        &[("Code", "text"), ("Part", "link(review_parts)")],
    )
    .await;
    fixture::table(
        db,
        YEAR,
        "review_entries",
        &[("Code", "text"), ("Type", "text"), ("Product", "text"), ("Attribute", "text")],
    )
    .await;
    let def = serde_json::from_value(json!({
        "name": "details", "profile": YEAR, "source": {"name": "review_documents", "global": true},
        "groups": [{
            "key": "details", "main": "entry", "can_leave_out": true, "link_back": {"name": "Detail"},
            "each": {"table": {"name": "review_details", "global": true}, "name": "Part"},
            "through": [
                {"table": {"name": "review_parts", "global": true}, "name": "Line"},
                {"table": {"name": "review_lines", "global": true}, "name": "Document"}
            ],
            "targets": [{
                "key": "entry", "table": {"name": "review_entries"}, "can_create": true,
                "pairs": [
                    {"column": {"name": "Code"}, "value": {"kind": {"Source": {"table": {"name": "review_details", "global": true}, "name": "Code"}}}},
                    {"column": {"name": "Type"}, "value": {"kind": {"Source": {"table": {"name": "review_documents", "global": true}, "name": "Type"}}}}
                ]
            }]
        }]
    })).unwrap();
    (f, def)
}

pub(super) async fn save(f: &Fixture, def: api::Connection) -> Result<api::Connection> {
    let mut tx = f.api.db.begin().await.unwrap();
    let saved = setup::put(&mut tx, def, "").await?;
    tx.commit().await.unwrap();
    Ok(saved)
}

async fn detail(f: &Fixture, line: i64, code: &str) -> (i64, i64) {
    let part = f
        .insert(
            "global",
            "review_parts",
            &[("Name", text("part")), ("Line", link(line))],
        )
        .await;
    let detail = f
        .insert(
            "global",
            "review_details",
            &[("Code", text(code)), ("Part", link(part))],
        )
        .await;
    (part, detail)
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn nested_review(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), review(pool))
        .await
        .unwrap();
}

async fn review(pool: PgPool) {
    let (f, mut def) = fixture(pool).await;
    let pairs = &mut def.groups[0].targets[0].pairs;
    for (field, table, column) in [("Product", "review_lines", "Code"), ("Attribute", "review_parts", "Name")] {
        pairs.push(serde_json::from_value(json!({
            "column": {"name": field},
            "value": {"kind": {"Source": {"table": {"name": table, "global": true}, "name": column}}}
        })).unwrap());
    }
    let mut saved = save(&f, def).await.unwrap();
    assert!(saved.groups[0].through.iter().all(|c| c.id > 0));
    let unrelated = f.invoice("380", "A").await;
    let mut doc = f.invoice("380", "Chair").await;
    let (part, leaf) = detail(&f, doc.answers[0].source_row, "Blue").await;
    edit(&f, "review_parts", part, "Name", text("Colour")).await;
    doc.connection = saved.name.clone();
    doc.answers = vec![api::Answer {
        group: "details".into(),
        source_row: leaf,
        choice: api::Choice::LeaveOut.into(),
        ..Default::default()
    }];
    let waiting = async || {
        f.api
            .list_sources(request(
                f.actor,
                api::SourcesRequest {
                    profile: YEAR.into(),
                    connection: "details".into(),
                    waiting_only: true,
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .sources
    };
    let other = api::ReviewRequest {
        profile: OTHER.into(),
        connection: "receive".into(),
        source: doc.source,
        ..Default::default()
    };
    let preview = f.preview(&doc).await.unwrap();
    assert_eq!(preview.rows.len(), 1);
    f.allow(&doc, &preview).await.unwrap();
    assert_eq!(
        f.preview(&doc).await.unwrap().rows[0].state(),
        api::RowState::LeftOut
    );
    assert!(waiting().await.is_empty());
    assert!(
        f.preview(&other)
            .await
            .unwrap_err()
            .message()
            .contains(YEAR)
    );
    f.api
        .reopen_row(request(
            f.actor,
            api::ReopenRowRequest {
                profile: YEAR.into(),
                connection: doc.connection.clone(),
                group: "details".into(),
                source_row: leaf,
            },
        ))
        .await
        .unwrap();
    assert!(f.preview(&other).await.is_ok());
    assert_eq!(waiting().await[0].id, doc.source);

    let line = f
        .insert(
            "global",
            "review_lines",
            &[("Code", text("Table")), ("Document", link(doc.source))],
        )
        .await;
    let (other_part, second) = detail(&f, line, "Brown").await;
    edit(&f, "review_parts", other_part, "Name", Cell::Empty).await;
    detail(&f, unrelated.answers[0].source_row, "A1").await;
    doc.answers.clear();
    let shown = f.preview(&doc).await.unwrap();
    assert_eq!(
        shown.rows.iter().map(|r| r.source_row).collect::<Vec<_>>(),
        [leaf, second]
    );
    // The second part has no name. It must not borrow the first one's only nonempty value.
    assert_eq!(shown.rows[1].targets[0].cells[3].after, Some(Cell::Empty.to_proto()));
    let allowed = f.allow(&doc, &shown).await.unwrap();
    assert_eq!(allowed.rows.len(), 2);
    let entry = preset::stored_row(&f, &allowed.rows[0]).await;
    assert_eq!(entry["Detail"], leaf.to_string());
    assert_eq!(entry["Code"], "Blue");
    assert_eq!(entry["Product"], "Chair");
    assert_eq!(entry["Attribute"], "Colour");
    assert_eq!(entry["Type"], "380");
    let entry = preset::stored_row(&f, &allowed.rows[1]).await;
    assert_eq!(entry["Detail"], second.to_string());
    assert_eq!(entry["Code"], "Brown");
    assert_eq!(entry["Product"], "Table");
    assert!(
        f.preview(&doc)
            .await
            .unwrap()
            .rows
            .iter()
            .all(|r| r.state() == api::RowState::Linked)
    );
    assert!(f.allow(&doc, &shown).await.is_err());
    assert_eq!(
        waiting().await.iter().map(|s| s.id).collect::<Vec<_>>(),
        [unrelated.source]
    );
    assert!(
        f.preview(&other)
            .await
            .unwrap_err()
            .message()
            .contains(YEAR)
    );
    saved.groups[0].through[0].id = 0;
    saved.groups[0].through[0].name = "Alternative".into();
    assert_eq!(
        save(&f, saved).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn nested_paths(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), paths(pool))
        .await
        .unwrap();
}

async fn paths(pool: PgPool) {
    let (f, mut def) = fixture(pool).await;
    let mut wrong = def.clone();
    wrong.groups[0].targets[0].pairs[0].value = Some(serde_json::from_value(json!({
        "kind": {"Source": {"table": {"name": "review_firms"}, "name": "Tax"}}
    })).unwrap());
    assert_eq!(
        save(&f, wrong).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut wrong = def.clone();
    wrong.groups[0].through.swap(0, 1);
    assert_eq!(
        save(&f, wrong).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut wrong = def.clone();
    wrong.groups[0].each = None;
    assert_eq!(
        save(&f, wrong).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut wrong = def.clone();
    wrong.groups[0].through[0].name = "Name".into();
    assert_eq!(
        save(&f, wrong).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    // Both links exist, but going back through the document's main line would
    // give a source column on the same table two possible owners.
    crate::table_definition::add_table_columns(&f.api.db, td::AddTableColumnsRequest {
        profile_name: "global".into(),
        table_name: "review_documents".into(),
        columns: vec![td::ColumnDefinition {
            name: "Main line".into(),
            field_type: "link(review_lines)".into(),
            ..Default::default()
        }],
        ..Default::default()
    }).await.unwrap();
    let mut wrong = def.clone();
    wrong.groups[0].through.push(api::Column {
        table: def.source.clone(),
        name: "Main line".into(),
        ..Default::default()
    });
    wrong.groups[0].through.push(def.groups[0].through[1].clone());
    assert_eq!(
        save(&f, wrong).await.unwrap_err().code(),
        Code::InvalidArgument
    );

    let mut alternate = def.groups[0].clone();
    alternate.through[0].name = "Alternative".into();
    alternate.key = "alternate".into();
    alternate.main = "other".into();
    alternate.targets[0].key = alternate.main.clone();
    alternate.link_back = None;
    def.groups.push(alternate);
    save(&f, def).await.unwrap();
    let mut doc = f.invoice("380", "A").await;
    let line = doc.answers[0].source_row;
    let (_, first) = detail(&f, line, "first").await;
    let part = f
        .insert(
            "global",
            "review_parts",
            &[("Name", text("other")), ("Alternative", link(line))],
        )
        .await;
    let second = f
        .insert(
            "global",
            "review_details",
            &[("Code", text("second")), ("Part", link(part))],
        )
        .await;
    doc.connection = "details".into();
    doc.answers.clear();
    let shown = f.preview(&doc).await.unwrap();
    assert_eq!(
        shown
            .rows
            .iter()
            .map(|r| (r.group.as_str(), r.source_row))
            .collect::<Vec<_>>(),
        [("details", first), ("alternate", second)]
    );
}

async fn edit(f: &Fixture, table: &str, id: i64, column: &str, value: Cell) {
    let old = tables_data::get_table_data(
        &f.api.db,
        rows::GetTableDataRequest {
            profile_name: "global".into(),
            table_name: table.into(),
            id,
        },
    )
    .await
    .unwrap();
    tables_data::operations::put_table_data::put_table_data_for_actor_timezone(
        &f.api.db,
        rows::PutTableDataRequest {
            profile_name: "global".into(),
            table_name: table.into(),
            id,
            expected_revision: old.data["row_revision"].parse().unwrap(),
            data: common::cell_input::value_writes([(column.into(), value.to_proto())]),
        },
        f.actor,
        &f.api.indexer,
        "UTC",
        None,
    )
    .await
    .unwrap();
}

fn follow_header(def: &mut api::Connection) {
    def.follow = true;
    def.groups[0].can_leave_out = false;
    def.groups[0].link_back = None;
    def.groups.insert(0, serde_json::from_value(json!({
        "key": "header", "main": "firm",
        "targets": [{"key": "firm", "table": {"name": "review_firms"}, "can_create": true,
            "pairs": [{"column": {"name": "Tax"}, "value": {"kind": {"Source": {"table": {"name": "review_documents", "global": true}, "name": "Tax"}}}}]
        }]
    })).unwrap());
}

async fn entries(f: &Fixture, target: &api::Target) -> Vec<(Cell, Cell)> {
    let rows = f.records(target.table.as_ref().unwrap().id, 10).await;
    rows.iter()
        .map(|row| {
            let read = |i: usize| row.read(target.pairs[i].column.as_ref().unwrap()).unwrap();
            (read(0), read(1))
        })
        .collect()
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn nested_follow(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), follow(pool))
        .await
        .unwrap();
}

async fn follow(pool: PgPool) {
    let (f, mut def) = fixture(pool).await;
    let code = def.groups[0].targets[0].pairs[0].value.as_mut().unwrap();
    code.only_when.push(serde_json::from_value(json!({
        "column": {"table": {"name": "review_parts", "global": true}, "name": "Name"},
        "values": ["part"]
    })).unwrap());
    follow_header(&mut def);
    let saved = save(&f, def).await.unwrap();
    let entries = async || entries(&f, &saved.groups[1].targets[0]).await;
    let first = f.invoice("380", "A").await;
    let second = f.invoice("381", "B").await;
    let (part, leaf) = detail(&f, first.answers[0].source_row, "original").await;
    assert_eq!(entries().await, [(text("original"), text("380"))]);
    edit(
        &f,
        "review_parts",
        part,
        "Line",
        link(second.answers[0].source_row),
    )
    .await;
    assert_eq!(entries().await, [(text("original"), text("381"))]);
    edit(&f, "review_details", leaf, "Code", text("changed")).await;
    assert_eq!(entries().await, [(text("changed"), text("381"))]);
    edit(&f, "review_parts", part, "Name", text("other")).await;
    assert_eq!(entries().await, [(Cell::Empty, text("381"))]);
    edit(&f, "review_parts", part, "Line", Cell::Empty).await;
    assert!(entries().await.is_empty());
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn child_lookup_follows_filters_projected_parent_moves_and_deletion(pool: PgPool) {
    let (f, _) = fixture(pool).await;
    crate::table_definition::post_table_definition(
        &f.api.db,
        td::PostTableDefinitionRequest {
            profile_name: "global".into(), global: true, table_name: "review_picks".into(),
            columns: vec![
                td::ColumnDefinition { name: "Code".into(), field_type: "text".into(), ..Default::default() },
                td::ColumnDefinition { name: "Role".into(), field_type: "text".into(), ..Default::default() },
                td::ColumnDefinition { name: "Line".into(), field_type: "link(review_lines)".into(), ..Default::default() },
                td::ColumnDefinition {
                    name: "Document".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Line".into(), source_column: "Document".into(), ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
    ).await.unwrap();
    let saved = save(&f, serde_json::from_value(json!({
        "name": "pick", "profile": YEAR, "source": {"name": "review_documents", "global": true}, "follow": true,
        "groups": [{"key": "header", "main": "entry", "targets": [{
            "key": "entry", "table": {"name": "review_entries"}, "can_create": true,
            "pairs": [
                {"column": {"name": "Code"}, "value": {"kind": {"First": {"values": [
                    {"kind": {"Child": {
                        "via": {"table": {"name": "review_picks", "global": true}, "name": "Document"},
                        "column": {"name": "Code"},
                        "find": [{"pairs": [{"column": {"name": "Role"}, "value": {"kind": {"Fixed": {"kind": {"Text": "main"}}}}}]}]
                    }}},
                    {"kind": {"Source": {"table": {"name": "review_documents", "global": true}, "name": "Tax"}}}
                ]}}}},
                {"column": {"name": "Type"}, "value": {"kind": {"Source": {"table": {"name": "review_documents", "global": true}, "name": "Type"}}}}
            ]
        }]}]
    })).unwrap()).await.unwrap();
    let first = f.invoice("380", "A").await;
    let second = f.invoice("381", "B").await;
    let line = first.answers[0].source_row;
    let expect = async |a: &str, b: &str| {
        let rows = entries(&f, &saved.groups[0].targets[0]).await;
        assert_eq!(rows.len(), 2);
        assert!(rows.contains(&(text(a), text("380"))));
        assert!(rows.contains(&(text(b), text("381"))));
    };
    let pick = f.insert("global", "review_picks", &[
        ("Code", text("one")), ("Role", text("main")), ("Line", link(line)),
    ]).await;
    expect("one", "123").await;
    edit(&f, "review_picks", pick, "Role", text("other")).await;
    expect("123", "123").await;
    edit(&f, "review_picks", pick, "Role", text("main")).await;
    edit(&f, "review_lines", line, "Document", link(second.source)).await;
    expect("123", "one").await;
    super::outgoing::delete(&f, "review_picks", pick).await.unwrap();
    expect("123", "123").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_row_the_lookup_does_not_count_starts_no_refresh(pool: PgPool) {
    let (f, _) = fixture(pool).await;
    fixture::table(&f.api.db, "global", "review_notes", &[
        ("Code", "text"), ("Role", "text"), ("Document", "link(review_documents)"),
    ]).await;
    let read = |name: &str| json!({"kind": {"Source": {"table": {"name": "review_documents", "global": true}, "name": name}}});
    let fixed = |value: &str| json!({"kind": {"Fixed": {"kind": {"Text": value}}}});
    // The connection adds a note of its own to the table where it looks for the note of a person.
    let saved = save(&f, serde_json::from_value(json!({
        "name": "notes", "profile": YEAR, "source": {"name": "review_documents", "global": true}, "follow": true,
        "groups": [{"key": "header", "main": "entry", "targets": [
            {"key": "entry", "table": {"name": "review_entries"}, "can_create": true, "pairs": [
                {"column": {"name": "Code"}, "value": {"kind": {"First": {"values": [
                    {"kind": {"Child": {
                        "via": {"table": {"name": "review_notes", "global": true}, "name": "Document"},
                        "column": {"name": "Code"},
                        "find": [{"pairs": [{"column": {"name": "Role"}, "value": fixed("main")}]}]
                    }}},
                    read("Tax")
                ]}}}},
                {"column": {"name": "Type"}, "value": read("Type")}
            ]},
            {"key": "note", "table": {"name": "review_notes", "global": true}, "can_create": true, "pairs": [
                {"column": {"name": "Document"}, "value": {"kind": {"ThisRecord": {}}}},
                {"column": {"name": "Role"}, "value": fixed("copy")},
                {"column": {"name": "Code"}, "value": read("Type")}
            ]}
        ]}]
    })).unwrap()).await.unwrap();
    let expect = async |code: &str, kind: &str| {
        assert_eq!(entries(&f, &saved.groups[0].targets[0]).await, [(text(code), text(kind))]);
    };
    let document = f.insert("global", "review_documents", &[("Type", text("380")), ("Tax", text("123"))]).await;
    expect("123", "380").await;
    edit(&f, "review_documents", document, "Type", text("381")).await;
    expect("123", "381").await;
    let note = f.insert("global", "review_notes", &[
        ("Document", link(document)), ("Role", text("main")), ("Code", text("one")),
    ]).await;
    expect("one", "381").await;
    edit(&f, "review_notes", note, "Code", Cell::Empty).await;
    expect("123", "381").await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn nested_lookup(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), lookup(pool))
        .await
        .unwrap();
}

// The link in the row between is itself read from another table.
async fn lookup(pool: PgPool) {
    let (f, mut def) = fixture(pool).await;
    let db = &f.api.db;
    fixture::table(db, "global", "review_batches", &[("Name", "text"), ("Line", "link(review_lines)")]).await;
    let column = |name: &str, field_type: &str| td::ColumnDefinition {
        name: name.into(),
        field_type: field_type.into(),
        ..Default::default()
    };
    crate::table_definition::post_table_definition(
        db,
        td::PostTableDefinitionRequest {
            profile_name: "global".into(),
            global: true,
            table_name: "review_pieces".into(),
            columns: vec![
                column("Name", "text"),
                column("Batch", "link(review_batches)"),
                td::ColumnDefinition {
                    name: "Line".into(),
                    linked_value: Some(td::LinkedValueDefinition {
                        link_column: "Batch".into(),
                        source_column: "Line".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
            row_display_columns: vec!["Name".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    fixture::table(db, "global", "review_marks", &[("Code", "text"), ("Piece", "link(review_pieces)")]).await;
    follow_header(&mut def);
    let group = &mut def.groups[1];
    let each = group.each.as_mut().unwrap();
    each.table.as_mut().unwrap().name = "review_marks".into();
    each.name = "Piece".into();
    group.through[0].table.as_mut().unwrap().name = "review_pieces".into();
    let Some(api::value::Kind::Source(code)) = &mut group.targets[0].pairs[0].value.as_mut().unwrap().kind else {
        unreachable!()
    };
    code.table.as_mut().unwrap().name = "review_marks".into();
    let saved = save(&f, def).await.unwrap();
    let target = &saved.groups[1].targets[0];
    let first = f.invoice("380", "A").await;
    let second = f.invoice("381", "B").await;
    let batch = f
        .insert("global", "review_batches", &[("Name", text("batch")), ("Line", link(first.answers[0].source_row))])
        .await;
    let piece = f.insert("global", "review_pieces", &[("Name", text("piece")), ("Batch", link(batch))]).await;
    f.insert("global", "review_marks", &[("Code", text("mark")), ("Piece", link(piece))]).await;
    assert_eq!(entries(&f, target).await, [(text("mark"), text("380"))]);
    edit(&f, "review_batches", batch, "Line", link(second.answers[0].source_row)).await;
    assert_eq!(entries(&f, target).await, [(text("mark"), text("381"))]);
}
