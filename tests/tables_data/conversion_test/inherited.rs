use super::*;
use common::proto::kompress::table_definition::{
    CreateOwnedTableRequest, table_definition_server::TableDefinition,
};
use server::table_definition::grpc::TableDefinitionService;

fn grouped(currency: &str, group: &str, inherited: bool) -> ColumnDefinition {
    let mut price = converted_price(currency, "EUR");
    let conversion = price.conversion.as_mut().unwrap();
    conversion.rate_group = group.into();
    conversion.inherit_owner_rate = inherited;
    price
}

async fn owned(f: &Fixture, table: &str, amount: ColumnDefinition) -> Result<(), tonic::Status> {
    let request = CreateOwnedTableRequest {
        definition: Some(PostTableDefinitionRequest {
            profile_name: f.profile.clone(),
            table_name: table.into(),
            columns: vec![column("Invoice", "link(quotes)"), quote_date(), amount],
            ..Default::default()
        }),
        owner_link_column: "Invoice".into(),
        nonnegative_ledger_columns: vec![],
    };
    TableDefinitionService::new(f.pool.clone())
        .create_owned_table(superadmin_request(request))
        .await
        .map(|_| ())
}

#[tokio::test]
#[serial_test::serial(db)]
async fn inheritance_requires_a_declared_owner_with_the_same_named_pair() {
    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), grouped("USD", "Sale", false)])
        .await
        .unwrap();
    let err = f
        .create(
            "items",
            vec![
                column("Invoice", "link(quotes)"),
                quote_date(),
                grouped("USD", "Sale", true),
            ],
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    for amount in [grouped("USD", "Other", true), grouped("CZK", "Sale", true)] {
        let err = owned(&f, "items", amount).await.unwrap_err();
        assert_eq!(message_key(&err), "server-conversion-inherited");
    }
    owned(&f, "items", grouped("USD", "Sale", true))
        .await
        .unwrap();
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_child_uses_the_accepted_owner_quote_and_basis_only_by_explicit_opt_in() {
    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), grouped("USD", "Sale", false)])
        .await
        .unwrap();
    owned(&f, "items", grouped("USD", "Sale", true))
        .await
        .unwrap();
    owned(&f, "fees", grouped("USD", "Sale", false))
        .await
        .unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let (parent, _) = f.post("quotes", quote_row("110.00")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-11-02", "USD", "2.20").await;
    let line = || {
        vec![
            ("Invoice", link(parent)),
            ("Quote date", temporal_cell("2026-11-03")),
            ("Price", money_cell("55.00", "USD")),
        ]
    };
    let (item, _) = f.post("items", line()).await.unwrap();
    let (fee, _) = f.post("fees", line()).await.unwrap();
    let (converted, proof) = f.stored("items", item).await;
    assert_eq!(converted.as_deref(), Some("50"));
    assert_eq!(f.stored("fees", fee).await.0.as_deref(), Some("25"));
    assert_ne!(proof, f.stored("quotes", parent).await.1);
    let basis: jiff_sqlx::Date = sqlx::query_scalar(
        "SELECT evidence.basis_date FROM conversions proof
         JOIN rate_evidence evidence ON evidence.id = proof.metadata_id WHERE proof.id = $1",
    )
    .bind(proof.unwrap())
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(basis.to_jiff(), jiff::civil::Date::constant(2026, 11, 2));
    let read = f
        .service
        .get_table_data(authorized(
            f.actor,
            GetTableDataRequest {
                profile_name: f.profile.clone(),
                table_name: "items".into(),
                id: item,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(read.data["Quote date"], "2026-11-03");
    assert_eq!(read.data["Sale rate date"], "2026-10-30");
    let mut overridden = line();
    overridden.extend([
        ("Sale rate mode", text("date")),
        ("Sale rate date", temporal_cell("2026-11-02")),
    ]);
    let err = f.post("items", overridden).await.unwrap_err();
    assert_eq!(message_key(&err), "server-conversion-inherited");
}

#[tokio::test]
#[serial_test::serial(db)]
async fn a_waiting_owner_never_allows_the_child_to_pick_a_newer_publication() {
    use common::proto::kompress::exchange_rates::{
        WaitingConversionsRequest, WaitingReason, exchange_rate_service_server::ExchangeRateService,
    };
    use server::modules::exchange_rates::application::grpc::ExchangeRateServiceImpl;
    let f = Fixture::new().await;
    f.create("quotes", vec![quote_date(), grouped("USD", "Sale", false)])
        .await
        .unwrap();
    owned(&f, "items", grouped("USD", "Sale", true))
        .await
        .unwrap();
    let (parent, _) = f.post("quotes", quote_row("110.00")).await.unwrap();
    publish_ecb_rate(&f.pool, "2026-10-30", "USD", "1.10").await;
    let mut line = quote_row("55.00");
    line.push(("Invoice", link(parent)));
    let (item, _) = f.post("items", line).await.unwrap();
    assert_eq!(f.stored("items", item).await, (None, None));
    f.grant_rates().await;
    let service = ExchangeRateServiceImpl { db_pool: f.pool.pool().clone() };
    let request = WaitingConversionsRequest { profile_name: f.profile.clone() };
    let listed = service.list_waiting_conversions(authorized(f.actor, request)).await.unwrap().into_inner();
    let reason = |table: &str| listed.rows.iter().find(|row| row.table_name == table).unwrap().reason();
    assert_eq!(reason("quotes"), WaitingReason::Ready);
    assert_eq!(reason("items"), WaitingReason::Owner);
    assert_eq!(f.conversion_count().await, 0);
}
