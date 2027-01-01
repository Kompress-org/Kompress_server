use super::*;
use crate::{auth::rbac, db::DatabaseContext, modules::connect_tables::setup};
use common::proto::kompress::{table_definition as td, tables_data as rows};
use tonic::Request;
use uuid::Uuid;

pub(super) fn request<T>(actor: Uuid, input: T) -> Request<T> {
    let mut request = Request::new(input);
    request.extensions_mut().insert(crate::auth::jwt::Claims {
        sub: actor,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request
}

pub(super) const YEAR: &str = "review_year";
pub(super) const OTHER: &str = "review_other";

pub(super) struct Fixture {
    pub(super) api: ReviewService,
    pub(super) actor: Uuid,
}

pub(super) fn warehouse_year() -> String {
    let path = std::path::PathBuf::from(std::env::var_os("CONNECT_ERP2").unwrap());
    let connections = path.with_file_name("sklad_a_predaj2.kompress-connections.json");
    let blueprint = common::blueprint::parse_with_connections(
        &std::fs::read_to_string(path).unwrap(), &std::fs::read_to_string(connections).unwrap(),
    ).unwrap();
    serde_json::to_string(&blueprint).unwrap()
}

/// Import both complete blueprints so the global table declarations must agree.
pub(super) async fn warehouse(pool: &PgPool) -> Fixture {
    use common::proto::kompress::accounting::{AccountingPeriodType, ConfigureAccountingPeriodRequest};
    use crate::modules::{einvoicing, xml};

    let (db, writer) = xml::tests::database::setup(pool, &[]).await;
    setup::tests::import(&db, "global", einvoicing::warehouse_preset().into(), writer.actor).await;
    setup::tests::import(&db, YEAR, warehouse_year(), writer.actor).await;
    crate::modules::accounting::configure_accounting_period(pool, ConfigureAccountingPeriodRequest {
        profile_name: YEAR.into(),
        period_start: "2027-01-01".into(),
        period_type: AccountingPeriodType::Year.into(),
        ..Default::default()
    }).await.unwrap();
    let actor = reviewer(&db).await;
    let (indexer, _rx) = tokio::sync::mpsc::channel(128);
    Fixture { api: ReviewService { db, indexer }, actor }
}

pub(super) async fn table(db: &DatabaseContext, profile: &str, name: &str, fields: &[(&str, &str)]) {
    crate::table_definition::post_table_definition(
        db,
        td::PostTableDefinitionRequest {
            profile_name: profile.into(),
            global: profile == "global",
            table_name: name.into(),
            columns: fields
                .iter()
                .map(|(name, ty)| {
                    let mut column = td::ColumnDefinition {
                        name: (*name).into(),
                        field_type: (*ty).into(),
                        ..Default::default()
                    };
                    if common::field_type::FieldType::parse(ty).unwrap().is_money() {
                        column.currency = "EUR".into();
                        column.rounding = td::MoneyRounding::HalfUp.into();
                    }
                    column
                })
                .collect(),
            row_display_columns: vec![fields[0].0.into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

/// Financial years that follow each other, each in its own profile.
pub(super) async fn years(db: &DatabaseContext, years: &[(&str, &str)]) {
    use common::proto::kompress::accounting::{AccountingPeriodType, ConfigureAccountingPeriodRequest};
    let mut previous_period_id = None;
    for (profile, start) in years {
        crate::capabilities::runtime::configuration::set_configuration(
            db,
            td::SetModuleConfigurationRequest {
                scope: Some(td::ModuleScope {
                    target: Some(td::module_scope::Target::ProfileName(profile.to_string())),
                }),
                enabled_modules: vec!["connect_tables".into(), "accounting".into()],
                accounting_currency: "EUR".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let year = crate::modules::accounting::configure_accounting_period(
            db.pool(),
            ConfigureAccountingPeriodRequest {
                profile_name: profile.to_string(),
                period_start: start.to_string(),
                period_type: AccountingPeriodType::Year.into(),
                previous_period_id,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        previous_period_id = Some(year.id);
    }
}

pub(super) async fn reviewer(db: &DatabaseContext) -> Uuid {
    let actor = sqlx::query_scalar(
        "INSERT INTO users (username, role, phone_country)
    VALUES ('receiver', 'accountant', 'SK') RETURNING id",
    )
    .fetch_one(db)
    .await
    .unwrap();
    for action in ["read", "insert", "update", "delete"] {
        sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('accountant', 'data:*', $1) ON CONFLICT DO NOTHING")
        .bind(action).execute(db).await.unwrap();
    }
    if rbac::init_rbac(db).await.is_err() {
        rbac::reload(db).await.unwrap();
    }
    actor
}

impl Fixture {
    pub(super) async fn new(pool: PgPool) -> Self {
        crate::db::migrate(&pool).await.unwrap();
        let db = DatabaseContext::uncached(pool);
        let actor = reviewer(&db).await;
        table(
            &db,
            "global",
            "review_documents",
            &[
                ("Type", "text"),
                ("Tax", "text"),
                ("Delivered", "date"),
                ("Issued", "date"),
            ],
        )
        .await;
        table(
            &db,
            "global",
            "review_lines",
            &[
                ("Code", "text"),
                ("Quantity", "numeric"),
                ("Document", "link(review_documents)"),
            ],
        )
        .await;
        for profile in [YEAR, OTHER] {
            sqlx::query("INSERT INTO schemas (name) VALUES ($1)")
                .bind(profile)
                .execute(&db)
                .await
                .unwrap();
            crate::capabilities::runtime::configuration::set_configuration(
                &db,
                td::SetModuleConfigurationRequest {
                    scope: Some(td::ModuleScope {
                        target: Some(td::module_scope::Target::ProfileName(profile.into())),
                    }),
                    enabled_modules: vec!["connect_tables".into()],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            table(&db, profile, "review_items", &[("Label", "text")]).await;
            table(&db, profile, "review_firms", &[("Tax", "text")]).await;
            table(
                &db,
                profile,
                "review_cards",
                &[
                    ("Number", "text"),
                    ("Item", "link(review_items)"),
                    ("Firm", "link(review_firms)"),
                ],
            )
            .await;
            table(
                &db,
                profile,
                "review_receipts",
                &[("Quantity", "numeric"), ("Card", "link(review_cards)"), ("Rate", "money")],
            )
            .await;
            let mut def: api::Connection =
                serde_json::from_str(include_str!("receipts.json")).unwrap();
            def.profile_name = profile.into();
            let mut tx = db.begin().await.unwrap();
            setup::put(&mut tx, def, "").await.unwrap();
            tx.commit().await.unwrap();
        }
        let (indexer, _) = tokio::sync::mpsc::channel(64);
        Self {
            api: ReviewService { db, indexer },
            actor,
        }
    }

    pub(super) async fn insert(&self, profile: &str, name: &str, cells: &[(&str, Cell)]) -> i64 {
        self.try_insert(profile, name, cells).await.unwrap()
    }

    pub(super) async fn try_insert(&self, profile: &str, name: &str, cells: &[(&str, Cell)]) -> Result<i64> {
        tables_data::operations::post_table_data::post_table_data_idempotent_for_timezone(
            &self.api.db,
            rows::PostTableDataRequest {
                profile_name: profile.into(),
                table_name: name.into(),
                data: common::cell_input::value_writes(
                    cells.iter().map(|(k, v)| ((*k).into(), v.to_proto())),
                ),
            },
            self.actor,
            Uuid::new_v4(),
            &self.api.indexer,
            "UTC",
            None,
        )
        .await
        .map(|row| row.inserted_id)
    }

    pub(super) async fn records(&self, table: i64, limit: usize) -> Vec<data::Record> {
        let mut tx = self.api.db.begin().await.unwrap();
        let mut store = data::Store::new(&mut tx, crate::auth::rbac::SUPERADMIN);
        store
            .rows(
                table,
                data::Filter {
                    page: Some((0, limit)),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
    }

    pub(super) async fn invoice(&self, kind: &str, code: &str) -> api::ReviewRequest {
        let source = self
            .insert(
                "global",
                "review_documents",
                &[("Type", text(kind)), ("Tax", text("123"))],
            )
            .await;
        let source_row = self
            .insert(
                "global",
                "review_lines",
                &[
                    ("Document", link(source)),
                    ("Code", text(code)),
                    ("Quantity", Cell::Decimal(dec!(5))),
                ],
            )
            .await;
        api::ReviewRequest {
            profile_name: YEAR.into(),
            connection: "receive".into(),
            source,
            answers: vec![api::Answer {
                group: "goods".into(),
                source_row,
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    pub(super) async fn delivery(&self, item: i64, firm: i64, number: &str, quantity: i64) -> i64 {
        let card = self
            .insert(
                YEAR,
                "review_cards",
                &[
                    ("Item", link(item)),
                    ("Firm", link(firm)),
                    ("Number", text(number)),
                ],
            )
            .await;
        self.insert(
            YEAR,
            "review_receipts",
            &[
                ("Card", link(card)),
                ("Quantity", Cell::Decimal(quantity.into())),
            ],
        )
        .await
    }

    pub(super) async fn preview(&self, review: &api::ReviewRequest) -> Result<api::Review> {
        Ok(self
            .api
            .preview_review(request(self.actor, review.clone()))
            .await?
            .into_inner())
    }

    pub(super) async fn allow(
        &self,
        review: &api::ReviewRequest,
        shown: &api::Review,
    ) -> Result<api::Allowed> {
        Ok(self
            .api
            .allow_review(request(
                self.actor,
                api::AllowRequest {
                    review: Some(review.clone()),
                    digest: shown.digest.clone(),
                },
            ))
            .await?
            .into_inner())
    }

    pub(super) async fn receipt(&self, id: i64) -> rows::GetTableDataResponse {
        tables_data::get_table_data(
            &self.api.db,
            rows::GetTableDataRequest {
                profile_name: YEAR.into(),
                table_name: "review_receipts".into(),
                id,
            },
        )
        .await
        .unwrap()
    }
}
