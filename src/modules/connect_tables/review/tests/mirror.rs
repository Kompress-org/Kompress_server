//! Every save of the source rewrites what it supplies, fixed and blank values included.
use super::{
    nested::save,
    outgoing::{edit, get},
    *,
};
use common::proto::kompress::tables_data as rows;
use serde_json::{Value, json};

const COLUMNS: [&str; 7] = ["Item", "Label", "Value", "Kind", "Number", "Unit", "Day"];
const SUPPLIED: [&str; 5] = ["Item", "Label", "Value", "Kind", "Day"];

struct Mirror {
    f: Fixture,
    source: i64,
    copy: i64,
}

impl Mirror {
    async fn new(pool: PgPool, older: bool) -> Self {
        let f = Fixture::new(pool).await;
        let db = &f.api.db;
        let goods = [
            ("Item", "text"),
            ("Batch", "text"),
            ("Kind", "text"),
            ("Number", "text"),
            ("Day", "date"),
        ];
        fixture::table(db, YEAR, "goods", &goods).await;
        let copies = COLUMNS.map(|name| (name, if name == "Day" { "date" } else { "text" }));
        fixture::table(db, YEAR, "copies", &copies).await;

        let source =
            |name: &str| json!({"kind": {"Source": {"table": {"name": "goods"}, "name": name}}});
        let fixed = |text: &str| json!({"kind": {"Fixed": {"kind": {"Text": text}}}});
        let with_batch = |mut value: Value| {
            value["only_when"] = json!([
                {"column": {"table": {"name": "goods"}, "name": "Batch"}, "filled": true}
            ]);
            value
        };
        let first = |values: [Value; 2]| json!({"kind": {"First": {"values": values}}});
        let number = json!({"kind": {"Ask": {"key": "number", "label": "Number"}}});
        let unit =
            json!({"kind": {"Ask": {"key": "unit", "label": "Unit", "initial": fixed("H87")}}});
        let values = [
            source("Item"),
            with_batch(fixed("Batch")),
            with_batch(source("Batch")),
            first([source("Kind"), fixed("380")]),
            first([source("Number"), number]),
            unit,
            source("Day"),
        ];
        let mut pairs = Vec::new();
        for (name, value) in COLUMNS.iter().zip(values) {
            let mut pair = json!({"column": {"name": name}, "value": value});
            if older {
                pair["lock_empty"] = (*name == "Label" || *name == "Day").into();
            }
            pairs.push(pair);
        }
        let connection = json!({
            "name": "mirror", "profile_name": YEAR, "source": {"name": "goods"}, "follow": true,
            "groups": [{"key": "copy", "main": "copy", "targets": [
                {"key": "copy", "table": {"name": "copies"}, "can_create": true, "pairs": pairs}
            ]}]
        });
        save(&f, serde_json::from_value(connection).unwrap())
            .await
            .unwrap();

        let source = f
            .insert(YEAR, "goods", &[("Item", text("Paper"))])
            .await;
        let copy = sqlx::query_scalar(
            "SELECT target_id FROM table_connection_reviews WHERE source_id = $1",
        )
        .bind(source)
        .fetch_one(&f.api.db)
        .await
        .unwrap();
        Self { f, source, copy }
    }

    async fn supply(&self, column: &str, value: &str) {
        let value = cell(column, value).to_proto().into();
        edit(&self.f, "goods", self.source, &[(column, value)])
            .await
            .unwrap();
    }

    async fn type_over(&self, column: &str, value: &str) -> Result<()> {
        let value = cell(column, value).to_proto().into();
        edit(&self.f, "copies", self.copy, &[(column, value)]).await?;
        Ok(())
    }

    async fn refused(&self, columns: &[&str]) {
        for column in columns {
            let value = if *column == "Day" { "2027-02-01" } else { "typed" };
            let error = self.type_over(column, value).await.unwrap_err();
            let key = error.metadata().get("kompress-message-key").unwrap();
            assert_eq!(key, "server-row-lock-source", "{column}");
        }
    }

    /// What the open form learns about its read only fields.
    async fn locked(&self, person: uuid::Uuid) -> Vec<(String, String)> {
        use rows::tables_data_server::TablesData;
        let service = tables_data::grpc::TablesDataService {
            db_pool: self.f.api.db.clone(),
            indexer_tx: self.f.api.indexer.clone(),
        };
        let input = rows::GetTableDataRequest {
            profile_name: YEAR.into(),
            table_name: "copies".into(),
            id: self.copy,
        };
        let status = service.get_record_status(request(person, input)).await;
        let columns = status.unwrap().into_inner().locked_columns;
        columns
            .into_iter()
            .map(|column| (column.column_name, column.source_table))
            .collect()
    }

    async fn expect(&self, values: [&str; 7]) {
        let data = get(&self.f, "copies", self.copy).await.data;
        let found =
            COLUMNS.map(|column| data.get(column).map(String::as_str).unwrap_or_default());
        assert_eq!(found, values);
    }
}

fn cell(column: &str, value: &str) -> Cell {
    match value {
        "" => Cell::Empty,
        day if column == "Day" => Cell::Temporal(day.into()),
        value => text(value),
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn fixed_and_blank_values_follow_the_source_and_stay_locked(pool: PgPool) {
    let copy = Mirror::new(pool, false).await;
    // Nobody can fill in a blank that the source supplies later.
    copy.expect(["Paper", "", "", "380", "", "H87", ""]).await;
    copy.refused(&SUPPLIED).await;
    copy.type_over("Number", "7").await.unwrap();
    copy.type_over("Unit", "KGM").await.unwrap();

    copy.supply("Batch", "S1").await;
    copy.expect(["Paper", "Batch", "S1", "380", "7", "KGM", ""])
        .await;
    copy.refused(&SUPPLIED).await;

    for (column, value) in [("Kind", "381"), ("Number", "22"), ("Day", "2027-01-05")] {
        copy.supply(column, value).await;
    }
    copy.expect(["Paper", "Batch", "S1", "381", "22", "KGM", "2027-01-05"])
        .await;
    copy.refused(&SUPPLIED).await;
    copy.refused(&["Number"]).await;

    // Cleared again, only the questions are left for the person.
    for column in ["Item", "Batch", "Kind", "Number", "Day"] {
        copy.supply(column, "").await;
    }
    copy.expect(["", "", "", "380", "", "KGM", ""]).await;
    copy.refused(&SUPPLIED).await;
    copy.type_over("Number", "8").await.unwrap();
    copy.supply("Item", "Ink").await;
    copy.expect(["Ink", "", "", "380", "8", "KGM", ""]).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn an_older_connection_and_its_copies_follow_the_same_way(pool: PgPool) {
    let copy = Mirror::new(pool, true).await;
    copy.expect(["Paper", "", "", "380", "", "H87", ""]).await;
    copy.refused(&SUPPLIED).await;

    // An earlier server locked neither fixed nor blank values, so a person could change them.
    let db = &copy.f.api.db;
    sqlx::query("DELETE FROM table_row_locks WHERE row_id = $1 AND owner_module = $2")
        .bind(copy.copy)
        .bind(crate::modules::connect_tables::ID)
        .execute(db)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE table_connection_reviews SET taken = jsonb_set(taken, '{rows,0,locked}', '[]')
         WHERE source_id = $1",
    )
    .bind(copy.source)
    .execute(db)
    .await
    .unwrap();
    for (column, value) in [("Label", "typed"), ("Kind", "383"), ("Day", "2027-02-01")] {
        copy.type_over(column, value).await.unwrap();
    }
    copy.supply("Item", "Ink").await;
    copy.expect(["Ink", "", "", "380", "", "H87", ""]).await;
    copy.refused(&SUPPLIED).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn the_record_status_names_locked_columns_and_the_table_they_come_from(pool: PgPool) {
    use crate::auth::rbac;

    let copy = Mirror::new(pool, false).await;
    let (db, actor) = (&copy.f.api.db, copy.f.actor);
    let from = |columns: &[&str], table: &str| -> Vec<(String, String)> {
        columns.iter().map(|column| ((*column).into(), table.into())).collect()
    };
    assert_eq!(copy.locked(actor).await, from(&SUPPLIED, "goods"));
    // The number is a question only while the source has no answer.
    copy.supply("Number", "22").await;
    let supplied = ["Item", "Label", "Value", "Kind", "Number", "Day"];
    assert_eq!(copy.locked(actor).await, from(&supplied, "goods"));

    // Someone who may not read the source still sees what is locked, but not where it is from.
    sqlx::query("INSERT INTO roles (name, kind, built_in) VALUES ('copies_only', 'data', FALSE)")
        .execute(db)
        .await
        .unwrap();
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('copies_only', $1, 'read')")
        .bind(rbac::table_object(YEAR, "copies"))
        .execute(db)
        .await
        .unwrap();
    let reader = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country) VALUES ('reader', 'copies_only', 'SK') RETURNING id",
    )
    .fetch_one(db)
    .await
    .unwrap();
    rbac::reload(db).await.unwrap();
    assert_eq!(copy.locked(reader).await, from(&supplied, ""));
}
