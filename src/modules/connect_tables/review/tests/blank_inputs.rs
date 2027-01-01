//! A check on a copied blank names the place where a person can fill it in.
use super::*;
use super::{nested::save, outgoing::edit};
use crate::{
    auth::rbac,
    table_script::post_table_script,
    table_validation::{config, repo},
};
use common::proto::kompress::{
    common::CellWrite,
    table_script::{PostTableScriptRequest, ScriptEnforcement},
    table_validation::AllowedValues,
};
use serde_json::{Value, json};

const DESCRIPTION: &str = "V tabuľke Zakazka vyplňte dátum dodania (Datum_dodania), vystavenia (Datum_vystavenia), splatnosti (Datum_splatnosti) a číslo faktúry (C.Faktury). Samotné medzery nestačia.";
const DATES: [&str; 3] = ["Datum_dodania", "Datum_vystavenia", "Datum_splatnosti"];

fn source(name: &str) -> Value {
    json!({"kind": {"Source": {"table": {"name": "Zakazka"}, "name": name}}})
}

async fn connected(pool: PgPool, follow: bool, pairs: &[(&str, Value)], script: &str) -> Fixture {
    let f = Fixture::new(pool).await;
    let db = &f.api.db;
    let mut fields = vec![("Stav", "text")];
    fields.extend(DATES.map(|name| (name, "date")));
    fields.push(("C.Faktury", "text"));
    let mut order = fields.clone();
    order.extend([
        ("Variabilny", "text"),
        ("Pocet", "numeric"),
        ("Cena", "numeric"),
    ]);
    fixture::table(db, YEAR, "Zakazka", &order).await;
    fields.extend([("Suma", "numeric"), ("Datumy_zakazky", "text")]);
    fixture::table(db, YEAR, "Fakturacia", &fields).await;
    let pairs = pairs
        .iter()
        .map(|(name, value)| json!({"column": {"name": name}, "value": value}))
        .collect::<Vec<_>>();
    let mut group = json!({
        "key": "dates", "main": "entry",
        "targets": [{"key": "entry", "table": {"name": "Fakturacia"}, "can_create": true, "pairs": pairs}]
    });
    if !follow {
        group["link_back"] = json!({"name": "Zakazka"});
    }
    let def = json!({
        "name": "dates", "profile_name": YEAR, "source": {"name": "Zakazka"}, "follow": follow, "groups": [group]
    });
    let saved = save(&f, serde_json::from_value(def).unwrap())
        .await
        .unwrap();
    let table = saved.groups[0].targets[0].table.as_ref().unwrap().id;
    post_table_script(
        db,
        PostTableScriptRequest {
            table_definition_id: table,
            target_column: "Datumy_zakazky".into(),
            script: script.into(),
            description: DESCRIPTION.into(),
            enforcement: ScriptEnforcement::Strict.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let physical: String = sqlx::query_scalar(
        "UPDATE table_definition_columns SET hidden_from_forms = TRUE
         WHERE table_definition_id = $1 AND display_name = 'Datumy_zakazky' RETURNING physical_name",
    )
    .bind(table)
    .fetch_one(db)
    .await
    .unwrap();
    let mut rule = config::empty_field_validation("Datumy_zakazky".into());
    rule.allowed_values = Some(AllowedValues {
        values: vec!["ano".into()],
        allow_empty: false,
        case_insensitive: false,
    });
    let mut tx = db.begin().await.unwrap();
    repo::store_field_validation(
        &mut tx,
        table,
        &physical,
        rule,
        repo::RequiredSettingSource::User,
        None,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    f
}

fn refused(error: &Status, expected: &str) {
    assert_eq!(error.message(), expected);
    let problem = common::grpc_error::import_row_problem(error).unwrap();
    assert!(problem.column.is_empty() && problem.received.is_none());
    let args = error
        .metadata()
        .get_bin("kompress-message-args-bin")
        .unwrap()
        .to_bytes()
        .unwrap();
    let args = std::str::from_utf8(&args).unwrap();
    assert!(!args.contains("Datumy_zakazky") && !args.contains("Chýba"));
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn copied_blanks_name_the_source_column(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), copied(pool))
        .await
        .unwrap();
}

async fn copied(pool: PgPool) {
    let mut state = source("Stav");
    state["only_when"] =
        json!([{"column": {"table": {"name": "Zakazka"}, "name": "Stav"}, "values": ["k"]}]);
    // The draft state is only suggested, so it can also be changed on the copy.
    let draft = json!({"key": "state", "label": "Stav", "initial": {"kind": {"Fixed": {"kind": {"Text": "draft"}}}}});
    let state = json!({"kind": {"First": {"values": [state, {"kind": {"Ask": draft}}]}}});
    let mut pairs = DATES.map(|name| (name, source(name))).to_vec();
    pairs.extend([("C.Faktury", source("C.Faktury")), ("Stav", state)]);
    let f = connected(
        pool,
        true,
        &pairs,
        r#"(if (member (steel_get_column "Stav") (list "k" "f"))
            (if (has-var? "Datum_dodania") (if (has-var? "Datum_vystavenia") (if (has-var? "Datum_splatnosti")
                (if (has-var? "C.Faktury")
                    (if (string=? (trim (steel_get_column "C.Faktury")) "") "Chýba C.Faktury" "ano")
                    "Chýba C.Faktury")
                "Chýba Datum_splatnosti") "Chýba Datum_vystavenia") "Chýba Datum_dodania")
            "ano")"#,
    )
    .await;
    let missing = |names: &str| format!("{DESCRIPTION}\nNot filled in on Zakazka: {names}");

    let error = f
        .try_insert(YEAR, "Zakazka", &[("Stav", text("k"))])
        .await
        .unwrap_err();
    refused(
        &error,
        &missing("Datum_dodania, Datum_vystavenia, Datum_splatnosti, C.Faktury"),
    );
    let mut order = DATES
        .map(|name| (name, Cell::Temporal("2027-01-03".into())))
        .to_vec();
    order.push(("Stav", text("k")));
    let error = f.try_insert(YEAR, "Zakazka", &order).await.unwrap_err();
    refused(&error, &missing("C.Faktury"));
    order.push(("C.Faktury", text("   ")));
    let error = f.try_insert(YEAR, "Zakazka", &order).await.unwrap_err();
    refused(&error, &missing("C.Faktury"));

    order[3].1 = text("draft");
    let order = f.insert(YEAR, "Zakazka", &order).await;
    let copy: i64 =
        sqlx::query_scalar("SELECT target_id FROM table_connection_reviews WHERE source_id = $1")
            .bind(order)
            .fetch_one(&f.api.db)
            .await
            .unwrap();
    let finish = [("Stav", CellWrite::from(text("k").to_proto()))];
    for (table, row) in [("Zakazka", order), ("Fakturacia", copy)] {
        let error = edit(&f, table, row, &finish).await.unwrap_err();
        refused(&error, &missing("C.Faktury"));
    }

    sqlx::query(
        "UPDATE role_permissions SET object = $1 WHERE role = 'accountant' AND action = 'read'",
    )
    .bind(rbac::table_object(YEAR, "Fakturacia"))
    .execute(&f.api.db)
    .await
    .unwrap();
    rbac::reload(&f.api.db).await.unwrap();
    for (table, row) in [("Zakazka", order), ("Fakturacia", copy)] {
        let error = edit(&f, table, row, &finish).await.unwrap_err();
        refused(
            &error,
            &format!("{DESCRIPTION}\nThis column is not on the form. Contact an administrator."),
        );
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn allowed_blanks_name_their_inputs_and_the_new_record(pool: PgPool) {
    tokio::time::timeout(std::time::Duration::from_secs(58), allowed(pool))
        .await
        .unwrap();
}

async fn allowed(pool: PgPool) {
    let f = connected(
        pool,
        false,
        &[
            ("C.Faktury", json!({"kind": {"First": {"values": [source("C.Faktury"), source("Variabilny")]}}})),
            ("Suma", json!({"kind": {"Multiply": {"left": source("Pocet"), "right": source("Cena")}}})),
        ],
        r#"(if (has-var? "C.Faktury") (if (has-var? "Suma") "ano" "Chýba Suma") "Chýba C.Faktury")"#,
    )
    .await;
    for (number, names) in [
        (Cell::Empty, "C.Faktury, Variabilny, Cena"),
        (text("5"), "Cena"),
    ] {
        let source = f
            .insert(
                YEAR,
                "Zakazka",
                &[("Pocet", Cell::Decimal(dec!(2))), ("Variabilny", number)],
            )
            .await;
        let review = api::ReviewRequest {
            profile_name: YEAR.into(),
            connection: "dates".into(),
            source,
            ..Default::default()
        };
        let shown = f.preview(&review).await.unwrap();
        refused(
            &f.allow(&review, &shown).await.unwrap_err(),
            &format!(
                "The change cannot be saved because of a new record in Fakturacia.\n{DESCRIPTION}\nNot filled in on Zakazka: {names}"
            ),
        );
    }
}
