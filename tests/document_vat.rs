#[path = "common/mod.rs"]
mod support;
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::{
    common::{CellValue, LinkValue, cell_value::Kind::*},
    table_definition::{ColumnDefinition, PostTableDefinitionRequest},
    tables_data::*,
    vat::{self, Role::*, vat_server::Vat},
};
use server::{
    db::DatabaseContext,
    modules::vat::grpc::VatService,
    table_definition::post_table_definition,
    tables_data::{get_table_data, post_table_data, put_table_data},
};
use support::{enable_profile_modules, setup_isolated_db, superadmin_request, test_profile_name};
use tonic::Status;

struct Fixture {
    db: DatabaseContext,
    profile: String,
    service: VatService,
}
impl Fixture {
    async fn new() -> Self {
        let db = setup_isolated_db().await;
        let profile = test_profile_name(&db).await;
        enable_profile_modules(&db, &profile, &["vat"]).await;
        Self {
            service: VatService {
                db_pool: db.clone(),
            },
            db,
            profile,
        }
    }
    async fn table(&self, name: &str, fields: &[(&str, &str)]) {
        post_table_definition(
            &self.db,
            PostTableDefinitionRequest {
                profile_name: self.profile.clone(),
                table_name: name.into(),
                columns: fields
                    .iter()
                    .map(|(n, t)| ColumnDefinition {
                        name: n.to_string(),
                        field_type: t.to_string(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    async fn family(&self, name: &str) -> vat::Document {
        self.table(name, &[("Date", "date"), ("Note", "text")])
            .await;
        let lines = format!("{name}_lines");
        self.table(
            &lines,
            &[
                ("Owner", &format!("link({name})")),
                ("Net", "numeric"),
                ("Rate", "numeric"),
                ("Category", "text"),
            ],
        )
        .await;
        vat::Document {
            header: name.into(),
            lines,
            fixed_currency: "EUR".into(),
            columns: [
                (Date, "Date"),
                (Owner, "Owner"),
                (Amount, "Net"),
                (Rate, "Rate"),
                (Category, "Category"),
            ]
            .into_iter()
            .map(|(role, name)| vat::Binding {
                role: role as i32,
                name: name.into(),
            })
            .collect(),
            ..Default::default()
        }
    }
    async fn enable(&self, document: vat::Document) {
        self.service
            .enable_vat(superadmin_request(vat::EnableRequest {
                profile_name: self.profile.clone(),
                document: Some(document),
            }))
            .await
            .unwrap();
    }
    async fn post(&self, name: &str, data: Vec<(&str, Kind)>) -> Result<i64, Status> {
        let (sender, _) = tokio::sync::mpsc::channel(10);
        Ok(post_table_data(
            &self.db,
            PostTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: name.into(),
                data: common::cell_input::value_writes(
                    data.into_iter()
                        .map(|(k, v)| (k.to_owned(), CellValue { kind: Some(v) })),
                ),
                ..Default::default()
            },
            &sender,
        )
        .await?
        .inserted_id)
    }
    async fn get(&self, table: &str, id: i64) -> GetTableDataResponse {
        get_table_data(
            &self.db,
            GetTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.into(),
                id,
            },
        )
        .await
        .unwrap()
    }
    async fn edit(&self, table: &str, id: i64, column: &str, value: Kind) -> Result<(), Status> {
        let (sender, _) = tokio::sync::mpsc::channel(10);
        let revision = self.get(table, id).await.data["row_revision"]
            .parse()
            .unwrap();
        put_table_data(
            &self.db,
            PutTableDataRequest {
                profile_name: self.profile.clone(),
                table_name: table.into(),
                id,
                expected_revision: revision,
                data: common::cell_input::value_writes([(
                    column.into(),
                    CellValue { kind: Some(value) },
                )]),
            },
            &sender,
        )
        .await?;
        Ok(())
    }
    async fn line(&self, owner: i64, amount: &str, rate: &str) -> Result<i64, Status> {
        self.post(
            "quotes_lines",
            vec![
                ("Owner", link(owner)),
                ("Net", Decimal(amount.into())),
                ("Rate", Decimal(rate.into())),
                ("Category", Text("S".into())),
            ],
        )
        .await
    }
}
fn link(id: i64) -> Kind {
    Link(LinkValue { id, version: None })
}

#[tokio::test]
async fn vat_writes_are_atomic_and_serialize_per_header() {
    let f = Fixture::new().await;
    f.enable(f.family("quotes").await).await;
    let id = f
        .post("quotes", vec![("Date", Temporal("2025-01-01".into()))])
        .await
        .unwrap();
    let (a, b) = tokio::join!(f.line(id, "0.02", "23"), f.line(id, "0.02", "23.00"));
    let first = a.unwrap();
    b.unwrap();
    let header = f.get("quotes", id).await;
    assert_eq!(header.data["Gross"], "0.05");
    assert_eq!(header.data["VAT"], "0.01");
    assert_eq!(f.get("quotes_vat", 1).await.data["Base"], "0.04");
    f.edit("quotes_lines", first, "Rate", Decimal("23.0".into()))
        .await
        .unwrap();
    assert_eq!(
        f.get("quotes", id).await.data["row_revision"],
        header.data["row_revision"]
    );
    assert!(
        f.line(id, "1", "20")
            .await
            .unwrap_err()
            .message()
            .contains("2025-01-01")
    );
    assert!(
        f.edit("quotes", id, "Date", Temporal("2024-12-31".into()))
            .await
            .is_err()
    );
    assert!(
        f.edit("quotes_vat", 1, "Category", Text("E".into()))
            .await
            .is_err()
    );
    assert!(
        f.edit(
            "quotes",
            id,
            "Gross",
            Money(common::iso_money::money_to_proto(
                &common::iso_money::money_from_strings("EUR", "1").unwrap()
            ))
        )
        .await
        .is_err()
    );
    assert!(
        f.post("quotes_vat", vec![("Document", link(id))])
            .await
            .is_err()
    );
    let other = f
        .post("quotes", vec![("Date", Temporal("2025-01-02".into()))])
        .await
        .unwrap();
    f.edit("quotes_lines", first, "Owner", link(other))
        .await
        .unwrap();
    for doc in [id, other] {
        assert_eq!(f.get("quotes", doc).await.data["Gross"], "0.02");
    }
    let incomplete = f
        .post("quotes_lines", vec![("Owner", link(other))])
        .await
        .unwrap();
    assert!(
        f.get("quotes", other)
            .await
            .data
            .get("Gross")
            .is_none_or(String::is_empty)
    );
    f.edit("quotes_lines", incomplete, "Category", Text("E".into()))
        .await
        .unwrap();
    f.edit("quotes_lines", incomplete, "Rate", Decimal("0".into()))
        .await
        .unwrap();
    f.edit("quotes_lines", incomplete, "Net", Decimal("-1".into()))
        .await
        .unwrap();
    assert_eq!(f.get("quotes", other).await.data["Gross"], "-0.98");
    f.enable(f.family("orders").await).await;
    let setup = f
        .service
        .get_vat_setup(superadmin_request(vat::Profile {
            profile_name: f.profile.clone(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(setup.documents.len(), 2);
    assert_eq!(setup.rates, "sadzby_dph");
    f.service
        .disable_vat(superadmin_request(vat::DisableRequest {
            profile_name: f.profile.clone(),
            header: "quotes".into(),
        }))
        .await
        .unwrap();
    f.edit(
        "quotes",
        id,
        "Gross",
        Money(common::iso_money::money_to_proto(
            &common::iso_money::money_from_strings("EUR", "1").unwrap(),
        )),
    )
    .await
    .unwrap();
}
