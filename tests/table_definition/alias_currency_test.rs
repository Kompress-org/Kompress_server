use std::collections::HashMap;

use crate::common::{
    enable_profile_modules, setup_isolated_db, superadmin_request, unique_profile_name,
};
use common::cell_input::value_writes;
use common::proto::kompress::table_definition::{
    AddTableColumnsRequest, ColumnDefinition, ColumnPresentation, CopyProfileRequest,
    ExportProfileBlueprintRequest, GetProfileDetailsRequest, ImportProfileBlueprintRequest,
    MoneyRounding, PlanProfileBlueprintImportRequest, PostTableDefinitionRequest,
    SetColumnPresentationRequest,
};
use common::proto::kompress::table_script::PostTableScriptRequest;
use common::proto::kompress::table_structure::{
    GetTableImportDescriptorRequest, GetTableStructureRequest,
};
use common::proto::kompress::tables_data::tables_data_server::TablesData;
use common::proto::kompress::tables_data::{
    AbortTableDataImportRequest, BeginTableDataImportRequest, CommitTableDataImportRequest,
    GetTableDataRequest, PostTableDataRequest, PostTableDataResponse, PutTableDataRequest,
    StageTableDataImportRequest, TableDataImportRow,
};
use common::proto::kompress::common::{CellValue as Value, cell_value::Kind};
use rust_decimal::Decimal;
use server::db::DatabaseContext;
use server::search::IndexCommand;
use server::table_definition::{
    add_table_columns, copy_profile, export_profile_blueprint, get_profile_details,
    import_profile_blueprint, plan_profile_blueprint_import, post_table_definition,
    set_column_presentation,
};
use server::table_script::post_table_script;
use server::table_structure::{get_table_import_descriptor, get_table_structure};
use server::tables_data::grpc::TablesDataService;
use server::tables_data::{get_table_data, post_table_data, put_table_data};
use tokio::sync::mpsc;
use tonic::{Code, Request};
use uuid::Uuid;

const TABLE: &str = "alias_money";
const ORIGINAL_ALIASES: [&str; 5] = ["Yen🙂", "Dinar", "Exact", "Yen copy", "Dinar copy"];
const CURRENCIES: [&str; 5] = ["JPY", "KWD", "JPY", "JPY", "KWD"];
const ROUNDING: [MoneyRounding; 5] = [
    MoneyRounding::HalfUp,
    MoneyRounding::HalfUp,
    MoneyRounding::None,
    MoneyRounding::HalfUp,
    MoneyRounding::HalfUp,
];

#[derive(Clone, Debug, PartialEq)]
struct MoneyColumn {
    id: i64,
    physical: String,
    alias: String,
    currency: Option<String>,
    rounding: MoneyRounding,
}

struct MoneyFixture {
    db: DatabaseContext,
    profile: String,
    table_id: i64,
    columns: Vec<MoneyColumn>,
    aliases: [String; 5],
    indexer: mpsc::Sender<IndexCommand>,
    actor: Uuid,
}

fn money_column(name: &str, currency: &str, rounding: MoneyRounding) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        field_type: "money".into(),
        currency: currency.into(),
        rounding: rounding.into(),
        ..Default::default()
    }
}

fn text(value: &str) -> Value {
    Value {
        kind: Some(Kind::Text(value.into())),
    }
}

fn quote_identifier(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}

async fn table_id(db: &DatabaseContext, profile: &str, table: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT definition.id FROM table_definitions definition
         JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = $2",
    )
    .bind(profile)
    .bind(table)
    .fetch_one(db)
    .await
    .unwrap()
}

async fn columns(db: &DatabaseContext, table_id: i64) -> Vec<MoneyColumn> {
    sqlx::query_as::<_, (i64, String, String, Option<String>, String)>(
        "SELECT id, physical_name, display_name, currency, rounding
         FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    )
    .bind(table_id)
    .fetch_all(db)
    .await
    .unwrap()
    .into_iter()
    .map(|(id, physical, alias, currency, rounding)| MoneyColumn {
        id,
        physical,
        alias,
        currency,
        rounding: rounding.parse().unwrap(),
    })
    .collect()
}

async fn definition_revision(db: &DatabaseContext, table_id: i64) -> i64 {
    sqlx::query_scalar("SELECT row_revision FROM table_definitions WHERE id = $1")
        .bind(table_id)
        .fetch_one(db)
        .await
        .unwrap()
}

async fn metadata_snapshot(db: &DatabaseContext, profile: &str, table: &str) -> serde_json::Value {
    sqlx::query_scalar(
        "SELECT jsonb_build_object(
             'definition', to_jsonb(definition),
             'columns', (SELECT jsonb_agg(to_jsonb(column_meta) ORDER BY column_meta.id)
                         FROM table_definition_columns column_meta
                         WHERE column_meta.table_definition_id = definition.id),
             'scripts', (SELECT jsonb_agg(to_jsonb(script) ORDER BY script.id)
                         FROM table_scripts script WHERE script.table_definitions_id = definition.id),
             'storage', (SELECT jsonb_agg(to_jsonb(storage) ORDER BY storage.ordinal_position)
                         FROM information_schema.columns storage
                         WHERE storage.table_schema = profile.name
                           AND storage.table_name = definition.table_name),
             'profile_currency', profile.accounting_currency)
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = $2",
    ).bind(profile).bind(table).fetch_one(db).await.unwrap()
}

impl MoneyFixture {
    async fn new() -> Self {
        let isolated = setup_isolated_db().await;
        let db = DatabaseContext::new(isolated.pool().clone());
        let profile = unique_profile_name();
        enable_profile_modules(&db, &profile, &["accounting"]).await;
        post_table_definition(
            &db,
            PostTableDefinitionRequest {
                profile_name: profile.clone(),
                table_name: "currency_anchor".into(),
                accounting_currency: "EUR".into(),
                columns: vec![ColumnDefinition {
                    name: "Note".into(),
                    field_type: "text".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .expect("the fixture profile must use EUR before creating a foreign-currency table");
        post_table_definition(
            &db,
            PostTableDefinitionRequest {
                profile_name: profile.clone(),
                table_name: TABLE.into(),
                accounting_currency: "JPY".into(),
                columns: ORIGINAL_ALIASES
                    .iter()
                    .enumerate()
                    .map(|(index, alias)| {
                        money_column(
                            alias,
                            if CURRENCIES[index] == "KWD" {
                                "KWD"
                            } else {
                                ""
                            },
                            ROUNDING[index],
                        )
                    })
                    .collect(),
                ..Default::default()
            },
        )
        .await
        .expect("money columns must resolve table defaults and explicit currencies independently");
        let (indexer, mut receiver) = mpsc::channel(64);
        tokio::spawn(async move { while receiver.recv().await.is_some() {} });
        let table_id = table_id(&db, &profile, TABLE).await;
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&db)
            .await
            .unwrap();
        let fixture = Self {
            columns: columns(&db, table_id).await,
            db,
            profile,
            table_id,
            aliases: ORIGINAL_ALIASES.map(str::to_owned),
            indexer,
            actor,
        };
        fixture.install_scripts().await;
        fixture.assert_metadata().await;
        fixture
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request.extensions_mut().insert(server::auth::jwt::Claims {
            sub: self.actor,
            exp: i64::MAX,
            iat: 0,
            epoch: 0,
        });
        request
            .extensions_mut()
            .insert(server::auth::middleware::AuthenticatedUser {
                id: self.actor,
                role: server::auth::rbac::SUPERADMIN.into(),
            });
        request
    }

    fn service(&self) -> TablesDataService {
        TablesDataService {
            db_pool: self.db.clone(),
            indexer_tx: self.indexer.clone(),
        }
    }

    fn row(&self, amount: &str) -> HashMap<String, Value> {
        self.row_values(amount, amount, amount)
    }

    fn row_values(&self, yen: &str, dinar: &str, exact: &str) -> HashMap<String, Value> {
        self.aliases
            .iter()
            .zip([yen, dinar, exact, yen, dinar])
            .zip(CURRENCIES)
            .map(|((alias, value), currency)| (alias.clone(), crate::common::money_cell(value, currency)))
            .collect()
    }

    async fn insert(&self, amount: &str) -> PostTableDataResponse {
        self.insert_data(self.row(amount)).await
    }

    async fn insert_data(&self, data: HashMap<String, Value>) -> PostTableDataResponse {
        post_table_data(
            &self.db,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: TABLE.into(),
                data: value_writes(data),
            },
            &self.indexer,
        )
        .await
        .expect("the public money row must be insertable")
    }

    async fn install_scripts(&self) {
        for (source, target) in [(0, 3), (1, 4)] {
            post_table_script(
                &self.db,
                PostTableScriptRequest {
                    table_definition_id: self.table_id,
                    target_column: self.aliases[target].clone(),
                    script: format!(
                        "(steel_get_column \"{}\")",
                        self.aliases[source]
                    ),
                    description: "Copy money without changing its currency".into(),
                    enforcement: Default::default(),
                    display_equation: String::new(),
                },
            )
            .await
            .expect("script inputs and targets must resolve the public aliases");
        }
    }

    async fn rename(&mut self) {
        let aliases = [
            "Total🙂".into(),
            self.columns[0].physical.clone(),
            "Unrounded".into(),
            "Calculated yen".into(),
            "Calculated dinar".into(),
        ];
        let order = [1, 4, 0, 3, 2];
        let response = set_column_presentation(
            &self.db,
            SetColumnPresentationRequest {
                profile_name: self.profile.clone(),
                table_name: TABLE.into(),
                expected_table_revision: definition_revision(&self.db, self.table_id).await,
                columns: order
                    .iter()
                    .map(|&index| ColumnPresentation {
                        column_id: self.columns[index].id,
                        alias: aliases[index].clone(),
                    })
                    .collect(),
            },
        )
        .await
        .expect("populated money columns and their script targets must be renameable");
        assert_eq!(
            response
                .columns
                .iter()
                .map(|column| column.column_id)
                .collect::<Vec<_>>(),
            order.map(|index| self.columns[index].id)
        );
        self.aliases = aliases;
        self.assert_metadata().await;
    }

    async fn assert_metadata(&self) {
        let defaults: (String, String) = sqlx::query_as(
            "SELECT profile.accounting_currency, definition.default_currency
             FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
             WHERE definition.id = $1",
        ).bind(self.table_id).fetch_one(&self.db).await.unwrap();
        assert_eq!(defaults, ("EUR".into(), "JPY".into()));
        let saved = columns(&self.db, self.table_id).await;
        let details = get_profile_details(
            &self.db,
            superadmin_request(GetProfileDetailsRequest {
                profile_name: self.profile.clone(),
            }),
        )
        .await
        .unwrap()
        .into_inner();
        let public = &details
            .tables
            .iter()
            .find(|table| table.id == self.table_id)
            .unwrap()
            .columns;
        let structure = get_table_structure(
            &self.db,
            GetTableStructureRequest {
                profile_name: self.profile.clone(),
                table_names: vec![TABLE.into()],
            },
        )
        .await
        .unwrap();
        for index in 0..self.aliases.len() {
            let column = saved
                .iter()
                .find(|column| column.id == self.columns[index].id)
                .unwrap();
            assert_eq!(column.physical, self.columns[index].physical);
            assert_eq!(column.alias, self.aliases[index]);
            assert_eq!(column.currency.as_deref(), Some(CURRENCIES[index]));
            assert_eq!(column.rounding, ROUNDING[index]);
            let public_column = public
                .iter()
                .find(|column| column.name == self.aliases[index])
                .unwrap();
            assert_eq!(public_column.currency, CURRENCIES[index]);
            assert_eq!(public_column.rounding, i32::from(ROUNDING[index]));
            let described = structure.table_structures[TABLE]
                .columns
                .iter()
                .find(|described| described.column_id == column.id)
                .unwrap();
            assert_eq!(described.name, self.aliases[index]);
        }
    }

    async fn assert_row(&self, id: i64, yen: &str, dinar: &str, exact: &str) {
        let expected = [yen, dinar, exact, yen, dinar];
        let public = get_table_data(
            &self.db,
            GetTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: TABLE.into(),
                id,
            },
        )
        .await
        .expect("money values must be readable under the current aliases");
        for (index, value) in expected.iter().enumerate() {
            let expected: Decimal = value.parse().unwrap();
            assert_eq!(
                public.data[&self.aliases[index]]
                    .parse::<Decimal>()
                    .unwrap(),
                expected,
                "wrong public amount for {}",
                self.aliases[index]
            );
            let stored: Decimal = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT {} FROM {}.{} WHERE id = $1",
                quote_identifier(&self.columns[index].physical),
                quote_identifier(&self.profile),
                quote_identifier(TABLE),
            )))
            .bind(id)
            .fetch_one(&self.db)
            .await
            .unwrap();
            assert_eq!(
                stored, expected,
                "wrong stored amount for {}",
                self.aliases[index]
            );
            for non_alias in [&self.columns[index].physical, &self.columns[index].alias] {
                if !self.aliases.contains(non_alias) {
                    assert!(
                        !public.data.contains_key(non_alias),
                        "unexpected public key {non_alias}"
                    );
                }
            }
        }
    }

    async fn data_snapshot(&self) -> serde_json::Value {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT jsonb_build_object(
                 'rows', (SELECT jsonb_agg(to_jsonb(row_data) ORDER BY row_data.id) FROM {}.{} row_data),
                 'outbox', (SELECT jsonb_agg(to_jsonb(pending) ORDER BY pending.id)
                            FROM search_index_outbox pending WHERE profile_name = $1 AND table_name = $2),
                 'archives', (SELECT jsonb_agg(to_jsonb(archive) ORDER BY archive.row_id, archive.number)
                              FROM record_versions archive WHERE table_id = $3))",
            quote_identifier(&self.profile), quote_identifier(TABLE),
        ))).bind(&self.profile).bind(TABLE).bind(self.table_id).fetch_one(&self.db).await.unwrap()
    }

    async fn begin_import(&self) -> String {
        self.service()
            .begin_table_data_import(self.request(BeginTableDataImportRequest {
                profile_name: self.profile.clone(),
            }))
            .await
            .unwrap()
            .into_inner()
            .import_id
    }

    async fn stage(
        &self,
        import_id: &str,
        rows: Vec<HashMap<String, Value>>,
    ) -> Result<(), tonic::Status> {
        let descriptor = get_table_import_descriptor(
            &self.db,
            GetTableImportDescriptorRequest {
                profile_name: self.profile.clone(),
                table_name: TABLE.into(),
            },
        )
        .await
        .unwrap();
        self.service()
            .stage_table_data_import(
                self.request(StageTableDataImportRequest {
                    import_id: import_id.into(),
                    table_name: TABLE.into(),
                    table_id: descriptor.table_id,
                    expected_import_revision: descriptor.import_revision,
                    rows: rows
                        .into_iter()
                        .map(|data| TableDataImportRow {
                            data: value_writes(data),
                            reference_match:
                                common::proto::kompress::tables_data::ImportReferenceMatch::Key
                                    as i32,
                            link_matches: Vec::new(),
                        })
                        .collect(),
                }),
            )
            .await
            .map(|_| ())
    }

    async fn abort(&self, import_id: String) {
        assert!(
            self.service()
                .abort_table_data_import(self.request(AbortTableDataImportRequest { import_id }))
                .await
                .unwrap()
                .into_inner()
                .success
        );
    }

    async fn destination(&self, db: DatabaseContext, profile: String) -> Self {
        let table_id = table_id(&db, &profile, TABLE).await;
        let saved = columns(&db, table_id).await;
        let source = columns(&self.db, self.table_id).await;
        let contract = |columns: &[MoneyColumn]| {
            columns
                .iter()
                .map(|column| {
                    (
                        column.alias.clone(),
                        column.currency.clone(),
                        column.rounding,
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            contract(&saved),
            contract(&source),
            "copying must preserve aliases, order, and money metadata"
        );
        let columns = self
            .aliases
            .iter()
            .map(|alias| {
                saved
                    .iter()
                    .find(|column| &column.alias == alias)
                    .unwrap()
                    .clone()
            })
            .collect();
        let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&db)
            .await
            .unwrap();
        let fixture = Self {
            db,
            profile,
            table_id,
            columns,
            actor,
            aliases: self.aliases.clone(),
            indexer: self.indexer.clone(),
        };
        fixture.assert_metadata().await;
        let scripts: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM table_scripts WHERE table_definitions_id = $1",
        )
        .bind(table_id)
        .fetch_one(&fixture.db)
        .await
        .unwrap();
        assert_eq!(
            scripts, 2,
            "both currency-specific script bindings must survive copying"
        );
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {}.{}",
            quote_identifier(&fixture.profile),
            quote_identifier(TABLE),
        )))
        .fetch_one(&fixture.db)
        .await
        .unwrap();
        assert_eq!(
            count, 0,
            "copying the table contract must not copy source rows"
        );
        fixture
    }

    async fn assert_future_defaults(&self) {
        add_table_columns(
            &self.db,
            AddTableColumnsRequest {
                profile_name: self.profile.clone(),
                table_name: TABLE.into(),
                columns: vec![
                    money_column("Added yen", "", MoneyRounding::HalfUp),
                    money_column("Added dinar", "KWD", MoneyRounding::HalfUp),
                ],
                ..Default::default()
            },
        )
        .await
        .expect("new money columns must use the copied table default and explicit override");
        self.assert_metadata().await;
        let mut data = self.row("12.3455");
        data.insert("Added yen".into(), crate::common::money_cell("12.3455", "JPY"));
        data.insert("Added dinar".into(), crate::common::money_cell("12.3455", "KWD"));
        let inserted = post_table_data(
            &self.db,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: TABLE.into(),
                data: value_writes(data),
            },
            &self.indexer,
        )
        .await
        .expect("copied scripts and subsequently added columns must work together");
        self.assert_row(inserted.inserted_id, "12", "12.346", "12.3455")
            .await;
        let public = get_table_data(
            &self.db,
            GetTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: TABLE.into(),
                id: inserted.inserted_id,
            },
        )
        .await
        .unwrap();
        let saved = columns(&self.db, self.table_id).await;
        let details = get_profile_details(
            &self.db,
            superadmin_request(GetProfileDetailsRequest {
                profile_name: self.profile.clone(),
            }),
        )
        .await
        .unwrap()
        .into_inner();
        let described = &details
            .tables
            .iter()
            .find(|table| table.id == self.table_id)
            .unwrap()
            .columns;
        for (alias, currency, amount) in
            [("Added yen", "JPY", "12"), ("Added dinar", "KWD", "12.346")]
        {
            let column = saved.iter().find(|column| column.alias == alias).unwrap();
            assert_eq!(column.currency.as_deref(), Some(currency));
            assert_eq!(column.rounding, MoneyRounding::HalfUp);
            let description = described
                .iter()
                .find(|column| column.name == alias)
                .unwrap();
            assert_eq!(description.currency, currency);
            assert_eq!(description.rounding, i32::from(MoneyRounding::HalfUp));
            let expected: Decimal = amount.parse().unwrap();
            assert_eq!(public.data[alias].parse::<Decimal>().unwrap(), expected);
            let stored: Decimal = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT {} FROM {}.{} WHERE id = $1",
                quote_identifier(&column.physical),
                quote_identifier(&self.profile),
                quote_identifier(TABLE),
            )))
            .bind(inserted.inserted_id)
            .fetch_one(&self.db)
            .await
            .unwrap();
            assert_eq!(stored, expected);
        }
    }
}

#[tokio::test]
#[parallel(db)]
async fn cached_money_renames_preserve_identity_values_metadata_and_scripts() {
    let mut fixture = MoneyFixture::new().await;
    let inserted = fixture
        .insert_data(fixture.row_values("12.3455", "98.7655", "42.123456789"))
        .await;
    for _ in 0..2 {
        fixture
            .assert_row(inserted.inserted_id, "12", "98.766", "42.123456789")
            .await;
    }
    let scripts: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT id, target_column, script FROM table_scripts WHERE table_definitions_id = $1 ORDER BY id",
    ).bind(fixture.table_id).fetch_all(&fixture.db).await.unwrap();
    fixture.rename().await;
    let renamed_scripts: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT id, target_column, script FROM table_scripts WHERE table_definitions_id = $1 ORDER BY id",
    ).bind(fixture.table_id).fetch_all(&fixture.db).await.unwrap();
    assert_eq!(
        renamed_scripts, scripts,
        "renaming must preserve stored script bindings"
    );
    fixture
        .assert_row(inserted.inserted_id, "12", "98.766", "42.123456789")
        .await;
    let mut data = fixture.row_values("-12.3455", "-98.7655", "-42.123456789");
    data.remove(&fixture.aliases[0]);
    data.insert("TOTAL".into(), crate::common::money_cell("-12.3455", "JPY"));
    put_table_data(
        &fixture.db,
        PutTableDataRequest {
            profile_name: fixture.profile.clone(),
            table_name: TABLE.into(),
            id: inserted.inserted_id,
            expected_revision: inserted.record_revision,
            data: value_writes(data),
        },
        &fixture.indexer,
    )
    .await
    .expect("updates must still execute scripts against the same money columns");
    fixture
        .assert_row(inserted.inserted_id, "-12", "-98.766", "-42.123456789")
        .await;
}

#[tokio::test]
#[parallel(db)]
async fn money_rounding_uses_column_currency_before_and_after_alias_rename() {
    let mut fixture = MoneyFixture::new().await;
    for renamed in [false, true] {
        if renamed {
            fixture.rename().await;
        }
        for (amount, yen, dinar) in [
            ("12.3455", "12", "12.346"),
            ("-12.3455", "-12", "-12.346"),
            ("12.5", "13", "12.5"),
            ("-12.5", "-13", "-12.5"),
            ("0.0005", "0", "0.001"),
            ("-0.0005", "0", "-0.001"),
            ("12.345678901234567890123456", "12", "12.346"),
        ] {
            let inserted = fixture.insert(amount).await;
            fixture
                .assert_row(inserted.inserted_id, yen, dinar, amount)
                .await;
        }
    }
}

#[tokio::test]
#[parallel(db)]
async fn staged_money_imports_resolve_renamed_aliases_once_and_match_direct_writes() {
    let mut fixture = MoneyFixture::new().await;
    fixture.rename().await;
    fixture.install_scripts().await;
    let import_id = fixture.begin_import().await;
    let mut positive = fixture.row_values("12.3455", "98.7655", "42.123456789");
    positive.remove(&fixture.aliases[0]);
    positive.insert("TOTAL".into(), crate::common::money_cell("12.3455", "JPY"));
    fixture
        .stage(
            &import_id,
            vec![
                positive,
                fixture.row_values("-12.3455", "-98.7655", "-42.123456789"),
            ],
        )
        .await
        .unwrap();
    let payloads: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT row_payload FROM table_data_import_staged_rows WHERE import_id = $1 ORDER BY ordinal",
    ).bind(Uuid::parse_str(&import_id).unwrap()).fetch_all(&fixture.db).await.unwrap();
    assert_eq!(payloads.len(), 2);
    for (payload, amounts) in payloads.iter().zip([
        ["12.3455", "98.7655", "42.123456789", "12.3455", "98.7655"],
        [
            "-12.3455",
            "-98.7655",
            "-42.123456789",
            "-12.3455",
            "-98.7655",
        ],
    ]) {
        let staged = <TableDataImportRow as prost::Message>::decode(
            payload
                .strip_prefix(b"physical-columns-v3\0")
                .expect("staged keys must be marked physical"),
        )
        .unwrap();
        let expected: HashMap<_, _> = fixture
            .columns
            .iter()
            .zip(amounts)
            .map(|(column, amount)| (column.physical.clone(), crate::common::money_cell(amount, column.currency.as_deref().unwrap())))
            .collect();
        assert_eq!(staged.data, value_writes(expected));
    }
    let committed = fixture
        .service()
        .commit_table_data_import(fixture.request(CommitTableDataImportRequest { import_id }))
        .await
        .expect("physical-looking aliases must not be resolved a second time at commit")
        .into_inner();
    assert_eq!(committed.inserted_rows, 2);
    let imported_ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {}.{} ORDER BY id",
        quote_identifier(&fixture.profile),
        quote_identifier(TABLE),
    )))
    .fetch_all(&fixture.db)
    .await
    .unwrap();
    assert_eq!(imported_ids.len(), 2);
    fixture
        .assert_row(imported_ids[0], "12", "98.766", "42.123456789")
        .await;
    fixture
        .assert_row(imported_ids[1], "-12", "-98.766", "-42.123456789")
        .await;
    let direct = fixture
        .insert_data(fixture.row_values("12.3455", "98.7655", "42.123456789"))
        .await;
    fixture
        .assert_row(direct.inserted_id, "12", "98.766", "42.123456789")
        .await;
}

#[tokio::test]
#[parallel(db)]
async fn money_write_paths_reject_stale_duplicate_unknown_and_unmapped_names_atomically() {
    let mut fixture = MoneyFixture::new().await;
    fixture.rename().await;
    let inserted = fixture.insert("12.3455").await;
    let before = fixture.data_snapshot().await;
    for rejected in [
        ORIGINAL_ALIASES[0].to_owned(),
        "TOTAL".into(),
        "missing".into(),
        fixture.columns[1].physical.clone(),
    ] {
        let mut data = fixture.row("-12.3455");
        data.insert(rejected.clone(), crate::common::money_cell("999", "JPY"));
        let error = post_table_data(
            &fixture.db,
            PostTableDataRequest {
                profile_name: fixture.profile.clone(),
                table_name: TABLE.into(),
                data: value_writes(data.clone()),
            },
            &fixture.indexer,
        )
        .await
        .expect_err("POST must reject unresolved or duplicate aliases");
        assert_eq!(
            error.code(),
            Code::InvalidArgument,
            "POST accepted or misclassified {rejected}"
        );
        assert_eq!(fixture.data_snapshot().await, before);
        let error = put_table_data(
            &fixture.db,
            PutTableDataRequest {
                profile_name: fixture.profile.clone(),
                table_name: TABLE.into(),
                id: inserted.inserted_id,
                expected_revision: inserted.record_revision,
                data: value_writes(data.clone()),
            },
            &fixture.indexer,
        )
        .await
        .expect_err("PUT must reject unresolved or duplicate aliases");
        assert_eq!(
            error.code(),
            Code::InvalidArgument,
            "PUT accepted or misclassified {rejected}"
        );
        assert_eq!(fixture.data_snapshot().await, before);
        let import_id = fixture.begin_import().await;
        let error = fixture
            .stage(&import_id, vec![fixture.row("12.3455"), data])
            .await
            .expect_err("one invalid alias must reject the complete staged chunk");
        assert_eq!(
            error.code(),
            Code::InvalidArgument,
            "staging accepted or misclassified {rejected}"
        );
        let staged: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT COUNT(*) FROM table_data_import_staged_rows WHERE import_id = $1),
                    (SELECT COUNT(*) FROM table_data_import_staged_tables WHERE import_id = $1)",
        )
        .bind(Uuid::parse_str(&import_id).unwrap())
        .fetch_one(&fixture.db)
        .await
        .unwrap();
        assert_eq!(
            staged,
            (0, 0),
            "a rejected chunk must not persist its valid row or table snapshot"
        );
        fixture.abort(import_id).await;
        assert_eq!(fixture.data_snapshot().await, before);
    }
    fixture
        .assert_row(inserted.inserted_id, "12", "12.346", "12.3455")
        .await;
}

#[tokio::test]
#[parallel(db)]
async fn money_scripts_use_the_same_current_aliases_as_public_rows() {
    let mut fixture = MoneyFixture::new().await;
    fixture.rename().await;
    fixture.install_scripts().await;
    let before = metadata_snapshot(&fixture.db, &fixture.profile, TABLE).await;
    for rejected in [
        ORIGINAL_ALIASES[1].to_owned(),
        "missing".into(),
        fixture.columns[1].physical.clone(),
    ] {
        let error = post_table_script(
            &fixture.db,
            PostTableScriptRequest {
                table_definition_id: fixture.table_id,
                target_column: fixture.aliases[4].clone(),
                script: format!("(steel_get_column \"{rejected}\")"),
                description: String::new(),
                enforcement: Default::default(),
                display_equation: String::new(),
            },
        )
        .await
        .expect_err("script inputs must reject aliases that public rows cannot resolve");
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(
            metadata_snapshot(&fixture.db, &fixture.profile, TABLE).await,
            before
        );
    }
    for rejected in [
        ORIGINAL_ALIASES[4].to_owned(),
        "missing".into(),
        fixture.columns[4].physical.clone(),
    ] {
        let error = post_table_script(
            &fixture.db,
            PostTableScriptRequest {
                table_definition_id: fixture.table_id,
                target_column: rejected,
                script: format!("(steel_get_column \"{}\")", fixture.aliases[1]),
                description: String::new(),
                enforcement: Default::default(),
                display_equation: String::new(),
            },
        )
        .await
        .expect_err("script targets must use current public aliases");
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(
            metadata_snapshot(&fixture.db, &fixture.profile, TABLE).await,
            before
        );
    }
    post_table_script(
        &fixture.db,
        PostTableScriptRequest {
            table_definition_id: fixture.table_id,
            target_column: "CALCULATED YEN🙂".into(),
            script: "(steel_get_column \"TOTAL\")".to_string(),
            description: String::new(),
            enforcement: Default::default(),
            display_equation: String::new(),
        },
    )
    .await
    .expect("canonical-equivalent aliases must work in script targets and inputs");
    let inserted = fixture.insert("12.3455").await;
    fixture
        .assert_row(inserted.inserted_id, "12", "12.346", "12.3455")
        .await;
}

#[tokio::test]
#[parallel(db)]
async fn copying_money_tables_preserves_renamed_contracts_and_future_currency_defaults() {
    let mut source = MoneyFixture::new().await;
    source.rename().await;
    let source_row = source.insert("-12.3455").await;
    let before = metadata_snapshot(&source.db, &source.profile, TABLE).await;
    let target_profile = unique_profile_name();
    let copied = copy_profile(
        &source.db,
        CopyProfileRequest {
            source_profile_name: source.profile.clone(),
            target_profile_name: target_profile.clone(),
            table_names: vec![TABLE.into()],
        },
    )
    .await
    .expect("copying a table must preserve currencies independently of the profile currency");
    assert!(copied.success);
    let destination = source.destination(source.db.clone(), target_profile).await;
    destination.assert_future_defaults().await;
    assert_eq!(
        metadata_snapshot(&source.db, &source.profile, TABLE).await,
        before
    );
    source
        .assert_row(source_row.inserted_id, "-12", "-12.346", "-12.3455")
        .await;
}

#[tokio::test]
#[parallel(db)]
async fn portable_money_blueprints_preserve_renamed_contracts_and_future_currency_defaults() {
    let mut source = MoneyFixture::new().await;
    source.rename().await;
    let source_row = source.insert("-12.3455").await;
    let exported = export_profile_blueprint(
        &source.db,
        ExportProfileBlueprintRequest {
            profile_name: source.profile.clone(),
            table_names: vec![TABLE.into()],
        },
    )
    .await
    .expect("renamed money columns and scripts must be exportable");
    let blueprint: serde_json::Value = serde_json::from_str(&exported.blueprint_json).unwrap();
    let table = blueprint["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|table| table["name"] == TABLE)
        .unwrap();
    assert_eq!(table["default_currency"], "JPY");
    let isolated = setup_isolated_db().await;
    let target_db = DatabaseContext::new(isolated.pool().clone());
    let actor = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
        .fetch_one(&target_db)
        .await
        .unwrap();
    let target_profile = unique_profile_name();
    enable_profile_modules(&target_db, &target_profile, &["accounting"]).await;
    let plan = plan_profile_blueprint_import(
        &target_db,
        PlanProfileBlueprintImportRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json: exported.blueprint_json.clone(),
        },
    )
    .await
    .unwrap();
    assert!(
        plan.can_import,
        "money blueprint conflicts: {:?}",
        plan.actions
    );
    let imported = import_profile_blueprint(
        &target_db,
        ImportProfileBlueprintRequest { keep_existing_tables: Vec::new(),
            target_profile_name: target_profile.clone(),
            blueprint_json: exported.blueprint_json,
            expected_plan_sha256: plan.plan_sha256,
        },
        actor,
    )
    .await
    .expect("the blueprint must preserve the source table currency in another database");
    assert_eq!(imported.tables_created, 1);
    let destination = source.destination(target_db, target_profile).await;
    destination.assert_future_defaults().await;
    source.assert_metadata().await;
    source
        .assert_row(source_row.inserted_id, "-12", "-12.346", "-12.3455")
        .await;
}

#[tokio::test]
#[parallel(db)]
async fn invalid_currency_and_alias_batches_do_not_create_partial_tables() {
    let fixture = MoneyFixture::new().await;
    let before = metadata_snapshot(&fixture.db, &fixture.profile, TABLE).await;
    for (default_currency, requested) in [
        (
            "AAA",
            vec![money_column("Valid", "KWD", MoneyRounding::HalfUp)],
        ),
        (
            "JPY",
            vec![
                money_column("Valid", "", MoneyRounding::HalfUp),
                money_column("Invalid", "AAA", MoneyRounding::HalfUp),
            ],
        ),
        (
            "JPY",
            vec![
                money_column("Amount", "", MoneyRounding::HalfUp),
                money_column("AMOUNT🙂", "KWD", MoneyRounding::HalfUp),
            ],
        ),
    ] {
        let error = post_table_definition(
            &fixture.db,
            PostTableDefinitionRequest {
                profile_name: fixture.profile.clone(),
                table_name: "rejected_money".into(),
                accounting_currency: default_currency.into(),
                columns: requested,
                ..Default::default()
            },
        )
        .await
        .expect_err("invalid currencies and duplicate aliases must reject the complete definition");
        assert_eq!(error.code(), Code::InvalidArgument);
        let remains: (bool, bool) = sqlx::query_as(
            "SELECT EXISTS (SELECT 1 FROM table_definitions definition
                            JOIN schemas profile ON profile.id = definition.schema_id
                            WHERE profile.name = $1 AND definition.table_name = 'rejected_money'),
                    EXISTS (SELECT 1 FROM information_schema.tables
                            WHERE table_schema = $1 AND table_name = 'rejected_money')",
        )
        .bind(&fixture.profile)
        .fetch_one(&fixture.db)
        .await
        .unwrap();
        assert_eq!(remains, (false, false));
        assert_eq!(
            metadata_snapshot(&fixture.db, &fixture.profile, TABLE).await,
            before
        );
    }
}

#[tokio::test]
#[parallel(db)]
async fn invalid_currency_and_alias_additions_preserve_existing_money_metadata_and_storage() {
    let fixture = MoneyFixture::new().await;
    let inserted = fixture.insert("12.3455").await;
    fixture
        .assert_row(inserted.inserted_id, "12", "12.346", "12.3455")
        .await;
    let metadata = metadata_snapshot(&fixture.db, &fixture.profile, TABLE).await;
    let data = fixture.data_snapshot().await;
    for (expected_code, requested) in [
        (
            Code::InvalidArgument,
            vec![
                money_column("New amount", "", MoneyRounding::HalfUp),
                money_column("Invalid", "AAA", MoneyRounding::HalfUp),
            ],
        ),
        (
            Code::InvalidArgument,
            vec![
                money_column("New amount", "", MoneyRounding::HalfUp),
                money_column("NEW AMOUNT🙂", "KWD", MoneyRounding::HalfUp),
            ],
        ),
        (
            Code::AlreadyExists,
            vec![
                money_column("New amount", "", MoneyRounding::HalfUp),
                money_column("YEN", "KWD", MoneyRounding::HalfUp),
            ],
        ),
    ] {
        let error = add_table_columns(
            &fixture.db,
            AddTableColumnsRequest {
                profile_name: fixture.profile.clone(),
                table_name: TABLE.into(),
                columns: requested,
                ..Default::default()
            },
        )
        .await
        .expect_err("one invalid addition must reject the complete batch");
        assert_eq!(error.code(), expected_code);
        assert_eq!(
            metadata_snapshot(&fixture.db, &fixture.profile, TABLE).await,
            metadata
        );
        assert_eq!(fixture.data_snapshot().await, data);
        fixture.assert_metadata().await;
    }
}

#[tokio::test]
#[parallel(db)]
async fn conflicting_money_alias_renames_preserve_cached_values_currencies_and_revisions() {
    let fixture = MoneyFixture::new().await;
    let inserted = fixture.insert("12.3455").await;
    fixture
        .assert_row(inserted.inserted_id, "12", "12.346", "12.3455")
        .await;
    let metadata = metadata_snapshot(&fixture.db, &fixture.profile, TABLE).await;
    let data = fixture.data_snapshot().await;
    let mut requested: Vec<_> = fixture
        .columns
        .iter()
        .rev()
        .map(|column| ColumnPresentation {
            column_id: column.id,
            alias: column.alias.clone(),
        })
        .collect();
    requested[0].alias = "Amount".into();
    requested[1].alias = "AMOUNT🙂".into();
    let error = set_column_presentation(
        &fixture.db,
        SetColumnPresentationRequest {
            profile_name: fixture.profile.clone(),
            table_name: TABLE.into(),
            columns: requested,
            expected_table_revision: definition_revision(&fixture.db, fixture.table_id).await,
        },
    )
    .await
    .expect_err("canonical alias conflicts must reject the entire rename and reorder");
    assert_eq!(error.code(), Code::AlreadyExists);
    assert_eq!(
        metadata_snapshot(&fixture.db, &fixture.profile, TABLE).await,
        metadata
    );
    assert_eq!(fixture.data_snapshot().await, data);
    fixture.assert_metadata().await;
    fixture
        .assert_row(inserted.inserted_id, "12", "12.346", "12.3455")
        .await;
}

#[tokio::test]
#[parallel(db)]
async fn failed_money_import_rolls_back_earlier_rows_and_search_outbox_changes() {
    let mut fixture = MoneyFixture::new().await;
    fixture.rename().await;
    let inserted = fixture.insert("12.3455").await;
    let before = fixture.data_snapshot().await;
    let import_id = fixture.begin_import().await;
    let mut invalid = fixture.row("-12.3455");
    invalid.insert(fixture.aliases[1].clone(), crate::common::money_cell("-12.3455", "EUR"));
    fixture
        .stage(&import_id, vec![fixture.row("12.5"), invalid])
        .await
        .unwrap();
    let error = fixture
        .service()
        .commit_table_data_import(fixture.request(CommitTableDataImportRequest {
            import_id: import_id.clone(),
        }))
        .await
        .expect_err("an invalid second money row must reject the import");
    assert_eq!(
        error
            .metadata()
            .get(common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY)
            .and_then(|value| value.to_str().ok()),
        Some("1"),
        "the first staged row must succeed before the failure: {error}"
    );
    assert_eq!(
        error.code(),
        Code::InvalidArgument,
        "money in a different currency must be an input error: {error}"
    );
    assert_eq!(
        fixture.data_snapshot().await,
        before,
        "failed imports must not leave rows or outbox effects"
    );
    fixture.abort(import_id).await;
    fixture
        .assert_row(inserted.inserted_id, "12", "12.346", "12.3455")
        .await;
}

#[tokio::test]
#[parallel(db)]
async fn malformed_money_is_rejected_before_scripts_in_post_and_put() {
    let mut fixture = MoneyFixture::new().await;
    fixture.rename().await;
    let inserted = fixture.insert("12.3455").await;
    let before = fixture.data_snapshot().await;
    for column_index in [1, 2] {
        for invalid in [
            crate::common::money_cell("not a decimal", CURRENCIES[column_index]),
            crate::common::money_cell("NaN", CURRENCIES[column_index]),
            crate::common::money_cell("1e2", CURRENCIES[column_index]),
            Value {
                kind: Some(Kind::Decimal("12.5".into())),
            },
        ] {
            let mut data = fixture.row("-12.3455");
            data.insert(fixture.aliases[column_index].clone(), invalid.clone());
            let error = post_table_data(
                &fixture.db,
                PostTableDataRequest {
                    profile_name: fixture.profile.clone(),
                    table_name: TABLE.into(),
                    data: value_writes(data.clone()),
                },
                &fixture.indexer,
            )
            .await
            .expect_err("malformed money must be rejected whether or not a script reads it");
            assert_eq!(
                error.code(),
                Code::InvalidArgument,
                "POST returned the wrong error: {error}"
            );
            assert!(
                error
                    .message()
                    .contains(&format!("'{}'", fixture.aliases[column_index]))
            );
            assert_eq!(fixture.data_snapshot().await, before);
            let error = put_table_data(
                &fixture.db,
                PutTableDataRequest {
                    profile_name: fixture.profile.clone(),
                    table_name: TABLE.into(),
                    id: inserted.inserted_id,
                    expected_revision: inserted.record_revision,
                    data: value_writes(data),
                },
                &fixture.indexer,
            )
            .await
            .expect_err("invalid updates must not reach script snapshot conversion");
            assert_eq!(
                error.code(),
                Code::InvalidArgument,
                "PUT returned the wrong error: {error}"
            );
            assert!(
                error
                    .message()
                    .contains(&format!("'{}'", fixture.aliases[column_index]))
            );
            assert_eq!(fixture.data_snapshot().await, before);
        }
    }
    fixture
        .assert_row(inserted.inserted_id, "12", "12.346", "12.3455")
        .await;
}

#[tokio::test]
#[parallel(db)]
async fn tables_without_money_columns_keep_defaults_for_the_first_money_addition() {
    let fixture = MoneyFixture::new().await;
    for (table, default_currency, expected_currency, expected_amount) in [
        ("late_table_currency", "JPY", "JPY", "12"),
        ("late_profile_currency", "", "EUR", "12.35"),
    ] {
        post_table_definition(
            &fixture.db,
            PostTableDefinitionRequest {
                profile_name: fixture.profile.clone(),
                table_name: table.into(),
                accounting_currency: default_currency.into(),
                columns: vec![ColumnDefinition {
                    name: "Note".into(),
                    field_type: "text".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let id = table_id(&fixture.db, &fixture.profile, table).await;
        let before = columns(&fixture.db, id).await;
        let inserted = post_table_data(
            &fixture.db,
            PostTableDataRequest {
                profile_name: fixture.profile.clone(),
                table_name: table.into(),
                data: value_writes([("Note".into(), text("keep this row"))]),
            },
            &fixture.indexer,
        )
        .await
        .unwrap();
        let saved_default: String =
            sqlx::query_scalar("SELECT default_currency FROM table_definitions WHERE id = $1")
                .bind(id)
                .fetch_one(&fixture.db)
                .await
                .unwrap();
        assert_eq!(
            saved_default, expected_currency,
            "the default must exist even before a money column does"
        );
        add_table_columns(
            &fixture.db,
            AddTableColumnsRequest {
                profile_name: fixture.profile.clone(),
                table_name: table.into(),
                columns: vec![
                    money_column("Inherited", "", MoneyRounding::HalfUp),
                    money_column("Explicit", "KWD", MoneyRounding::HalfUp),
                ],
                ..Default::default()
            },
        )
        .await
        .expect("a populated text-only table must retain its default for later money columns");
        let saved = columns(&fixture.db, id).await;
        assert_eq!(
            saved[0], before[0],
            "adding money must preserve the existing text column identity"
        );
        assert_eq!(saved[1].currency.as_deref(), Some(expected_currency));
        assert_eq!(saved[2].currency.as_deref(), Some("KWD"));
        let old: (String, Option<Decimal>, Option<Decimal>) =
            sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT {}, {}, {} FROM {}.{} WHERE id = $1",
                quote_identifier(&saved[0].physical),
                quote_identifier(&saved[1].physical),
                quote_identifier(&saved[2].physical),
                quote_identifier(&fixture.profile),
                quote_identifier(table),
            )))
            .bind(inserted.inserted_id)
            .fetch_one(&fixture.db)
            .await
            .unwrap();
        assert_eq!(old, ("keep this row".into(), None, None));
        put_table_data(
            &fixture.db,
            PutTableDataRequest {
                profile_name: fixture.profile.clone(),
                table_name: table.into(),
                id: inserted.inserted_id,
                expected_revision: inserted.record_revision,
                data: value_writes([
                    ("Inherited".into(), crate::common::money_cell("12.3455", expected_currency)),
                    ("Explicit".into(), crate::common::money_cell("12.3455", "KWD")),
                ]),
            },
            &fixture.indexer,
        )
        .await
        .unwrap();
        let public = get_table_data(
            &fixture.db,
            GetTableDataRequest {
                profile_name: fixture.profile.clone(),
                table_name: table.into(),
                id: inserted.inserted_id,
            },
        )
        .await
        .unwrap();
        assert_eq!(public.data["Note"], "keep this row");
        assert_eq!(
            public.data["Inherited"].parse::<Decimal>().unwrap(),
            expected_amount.parse::<Decimal>().unwrap()
        );
        assert_eq!(
            public.data["Explicit"].parse::<Decimal>().unwrap(),
            "12.346".parse::<Decimal>().unwrap()
        );
        let stored: (Decimal, Decimal) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {}, {} FROM {}.{} WHERE id = $1",
            quote_identifier(&saved[1].physical),
            quote_identifier(&saved[2].physical),
            quote_identifier(&fixture.profile),
            quote_identifier(table),
        )))
        .bind(inserted.inserted_id)
        .fetch_one(&fixture.db)
        .await
        .unwrap();
        assert_eq!(
            stored,
            (
                expected_amount.parse::<Decimal>().unwrap(),
                "12.346".parse::<Decimal>().unwrap()
            )
        );
    }
    fixture.assert_metadata().await;
}

#[tokio::test]
#[parallel(db)]
async fn missing_currency_defaults_reject_creation_and_addition_without_partial_changes() {
    let db = setup_isolated_db().await;
    let profile = unique_profile_name();
    post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "no_currency".into(),
            columns: vec![ColumnDefinition {
                name: "Note".into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await
    .expect("a profile without accounting may contain tables without a default currency");
    let defaults: (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT profile.accounting_currency, definition.default_currency
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE profile.name = $1 AND definition.table_name = 'no_currency'",
    )
    .bind(&profile)
    .fetch_one(&db)
    .await
    .unwrap();
    assert_eq!(defaults, (None, None));
    let before = metadata_snapshot(&db, &profile, "no_currency").await;
    let error = post_table_definition(
        &db,
        PostTableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: "missing_currency".into(),
            columns: vec![
                money_column("Explicit", "KWD", MoneyRounding::HalfUp),
                money_column("Missing", "", MoneyRounding::HalfUp),
            ],
            ..Default::default()
        },
    )
    .await
    .expect_err("an explicit currency on one column cannot supply another column's default");
    assert_eq!(error.code(), Code::InvalidArgument);
    let created: (bool, bool) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM table_definitions definition
                        JOIN schemas profile ON profile.id = definition.schema_id
                        WHERE profile.name = $1 AND definition.table_name = 'missing_currency'),
                EXISTS (SELECT 1 FROM information_schema.tables
                        WHERE table_schema = $1 AND table_name = 'missing_currency')",
    )
    .bind(&profile)
    .fetch_one(&db)
    .await
    .unwrap();
    assert_eq!(created, (false, false));
    let error = add_table_columns(
        &db,
        AddTableColumnsRequest {
            profile_name: profile.clone(),
            table_name: "no_currency".into(),
            columns: vec![
                money_column("Explicit", "KWD", MoneyRounding::HalfUp),
                money_column("Missing", "", MoneyRounding::HalfUp),
            ],
            ..Default::default()
        },
    )
    .await
    .expect_err(
        "a missing default must roll back all additions, including explicitly denominated columns",
    );
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(
        metadata_snapshot(&db, &profile, "no_currency").await,
        before
    );
    add_table_columns(
        &db,
        AddTableColumnsRequest {
            profile_name: profile.clone(),
            table_name: "no_currency".into(),
            columns: vec![money_column("Explicit", "KWD", MoneyRounding::HalfUp)],
            ..Default::default()
        },
    )
    .await
    .expect("a column with an explicit currency needs no table or profile default");
    let saved = columns(&db, table_id(&db, &profile, "no_currency").await).await;
    assert_eq!(saved[1].currency.as_deref(), Some("KWD"));
    let profile_currency: Option<String> =
        sqlx::query_scalar("SELECT accounting_currency FROM schemas WHERE name = $1")
            .bind(&profile)
            .fetch_one(&db)
            .await
            .unwrap();
    assert_eq!(
        profile_currency, None,
        "an explicit column currency must not establish a profile currency"
    );
}
