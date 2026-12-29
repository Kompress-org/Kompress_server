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

// The received list asks about all its documents at once.
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn many_documents_wait_by_the_same_rule_as_one(pool: PgPool) {
    let (f, def) = fixture(pool).await;
    let table = save(&f, def).await.unwrap().source.unwrap().id;
    let db = &f.api.db;
    fixture::years(db, &[(YEAR, "2026-04-01"), (OTHER, "2027-04-01")]).await;

    let document = async |kind: &str, delivered: &str, count: usize| {
        let source = f
            .insert(
                "global",
                "review_documents",
                &[("Type", text(kind)), ("Delivered", Cell::Temporal(delivered.into()))],
            )
            .await;
        let mut lines = Vec::new();
        for _ in 0..count {
            lines.push(f.insert("global", "review_lines", &[("Document", link(source)), ("Code", text("A"))]).await);
        }
        (source, lines)
    };
    let receive = async |profile: &str, line: i64| {
        f.insert(profile, "review_receipts", &[("Line", link(line))]).await
    };
    let leave_out = async |profile: &str, line: i64| {
        sqlx::query(
            "INSERT INTO connect_tables_left_out (source_table_id, source_row_id, schema_id)
             SELECT t.id, $2, s.id FROM table_definitions t CROSS JOIN schemas s
             WHERE t.table_name = 'review_lines' AND s.name = $1",
        ).bind(profile).bind(line).execute(db).await.unwrap();
    };
    // Only one of the details is taken, none of the lines.
    let (nested, lines) = document("380", "2026-12-01", 2).await;
    let (_, taken) = detail(&f, lines[0], "Blue").await;
    detail(&f, lines[1], "Red").await;
    f.insert(YEAR, "review_entries", &[("Code", text("Blue")), ("Detail", link(taken))]).await;
    let (partly, lines) = document("380", "2026-12-01", 2).await;
    receive(YEAR, lines[0]).await;
    let (finished, lines) = document("380", "2026-12-01", 2).await;
    receive(YEAR, lines[0]).await;
    leave_out(YEAR, lines[1]).await;
    let (received_elsewhere, lines) = document("380", "2026-12-01", 1).await;
    receive(OTHER, lines[0]).await;
    let (left_out_elsewhere, lines) = document("380", "2026-12-01", 1).await;
    leave_out(OTHER, lines[0]).await;
    let (later, _) = document("380", "2027-12-01", 1).await;
    let (later_but_started, lines) = document("380", "2027-12-01", 2).await;
    receive(YEAR, lines[0]).await;
    let (credit_note, _) = document("381", "2026-12-01", 1).await;
    let (empty, _) = document("380", "2026-12-01", 0).await;
    let (reopened, lines) = document("380", "2026-12-01", 1).await;
    let receipt = receive(YEAR, lines[0]).await;
    super::outgoing::delete(&f, "review_receipts", receipt).await.unwrap();
    let (untouched, lines) = document("380", "2026-12-01", 1).await;
    detail(&f, lines[0], "Green").await;

    let all = [
        nested, partly, finished, received_elsewhere, left_out_elsewhere, later, later_but_started,
        credit_note, empty, reopened, untouched,
    ].map(|row| (table, row));
    for (profile, connection, expected) in [
        (YEAR, "receive", vec![nested, partly, later, later_but_started, reopened, untouched]),
        (YEAR, "details", vec![nested, untouched]),
        (OTHER, "receive", vec![later, reopened, untouched]),
    ] {
        let mut tx = db.begin().await.unwrap();
        let mut waiting = Waiting::open(&mut tx, "accountant", profile, &[connection.into()]).await.unwrap();
        let rows = |records: std::collections::BTreeSet<(i64, i64)>| records.into_iter().map(|record| record.1);
        let together = rows(waiting.of(&all).await.unwrap()).collect::<Vec<_>>();
        assert_eq!(together, expected, "{profile} {connection}");
        let mut alone = Vec::new();
        for record in all {
            alone.extend(rows(waiting.of(&[record]).await.unwrap()));
        }
        assert_eq!(alone, expected, "{profile} {connection}");
        drop(tx);
        let input = api::SourcesRequest {
            profile: profile.into(),
            connection: connection.into(),
            waiting_only: true,
            ..Default::default()
        };
        let sources = f.api.list_sources(request(f.actor, input)).await.unwrap().into_inner().sources;
        // The page of the connection leaves a later year to its own profile.
        let expected = expected.into_iter().filter(|row| profile == OTHER || *row != later).collect::<Vec<_>>();
        assert_eq!(sources.iter().rev().map(|source| source.id).collect::<Vec<_>>(), expected);
    }
}
