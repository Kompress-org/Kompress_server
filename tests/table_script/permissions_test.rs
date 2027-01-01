use std::collections::HashMap;

use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::table_script::table_script_server::TableScript;
use common::proto::kompress::table_script::{
    GetTableScriptsRequest, HydrateScriptDependenciesRequest,
};
use server::auth::jwt::Claims;
use server::auth::middleware::AuthenticatedUser;
use server::auth::rbac;
use server::table_script::grpc::TableScriptService;
use tonic::Request;
use uuid::Uuid;

use super::post_scripts_integration_tests::TableScriptTestHelper;

fn read_only_request<T>(user_id: Uuid, message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.extensions_mut().insert(Claims {
        sub: user_id,
        exp: i64::MAX,
        iat: 0,
        epoch: 0,
    });
    request.extensions_mut().insert(AuthenticatedUser {
        id: user_id,
        role: rbac::GUEST.to_string(),
    });
    request
}

#[tokio::test]
#[serial(db)]
async fn a_read_only_role_can_get_and_hydrate_table_scripts() {
    let helper = TableScriptTestHelper::new().await;
    let table_name = "readable_orders";
    let table_id = helper
        .create_table_with_types(
            table_name,
            vec![
                ColumnDefinition {
                    link_conditions: Vec::new(),
                    link_mode: 0,
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    child_reference: None,
                    accounting: None,
                    exchange_rate: None,
                    required: false,
                    unique: false,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    rounding: 0,
                    name: "amount".to_string(),
                    field_type: "numeric".to_string(),
                    currency: String::new(),
                },
                ColumnDefinition {
                    link_conditions: Vec::new(),
                    link_mode: 0,
                    linked_value: None,
                    row_currency: None,
                    ledger_postings: Vec::new(),
                    child_reference: None,
                    accounting: None,
                    exchange_rate: None,
                    required: false,
                    unique: false,
                    quantity_ledger: false,
                    boolean_ledger: 0,
                    rounding: 0,
                    name: "total".to_string(),
                    field_type: "numeric".to_string(),
                    currency: String::new(),
                },
            ],
        )
        .await;
    helper
        .create_script(
            table_id,
            "total",
            r#"(steel_get_column "amount")"#,
        )
        .await
        .expect("the scripted table must be created");

    let table_object = rbac::table_object(&helper.schema_name, table_name);
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ($1, $2, $3)")
        .bind(rbac::GUEST)
        .bind(&table_object)
        .bind(rbac::action::READ)
        .execute(&helper.pool)
        .await
        .expect("the test role must receive read access only");

    let _ = rbac::init_rbac(&helper.pool).await;
    rbac::reload(&helper.pool)
        .await
        .expect("RBAC must include the read-only grant");
    assert!(rbac::enforce(rbac::GUEST, &table_object, rbac::action::READ).unwrap());
    assert!(!rbac::enforce(rbac::GUEST, &table_object, rbac::action::INSERT).unwrap());
    assert!(!rbac::enforce(rbac::GUEST, &table_object, rbac::action::UPDATE).unwrap());
    assert!(!rbac::enforce(rbac::GUEST, rbac::area::SCRIPT, rbac::MANAGE).unwrap());

    let service = TableScriptService {
        db_pool: helper.pool.pool().clone(),
    };
    let user_id = Uuid::new_v4();
    let scripts = service
        .get_table_scripts(read_only_request(
            user_id,
            GetTableScriptsRequest {
                profile_name: helper.schema_name.clone(),
                table_name: table_name.to_string(),
            },
        ))
        .await
        .expect("read access must include scripts needed to render the table")
        .into_inner()
        .scripts;
    assert_eq!(scripts.len(), 1);
    assert_eq!(scripts[0].target_column, "total");

    let hydrated = service
        .hydrate_script_dependencies(read_only_request(
            user_id,
            HydrateScriptDependenciesRequest {
                profile_name: helper.schema_name.clone(),
                table_name: table_name.to_string(),
                row_id: 0,
                row_data: HashMap::from([("amount".to_string(), server::catalog::shared::cell::Cell::Decimal("12.50".parse().unwrap()).to_proto())]),
                ..Default::default()
            },
        ))
        .await
        .expect("read access must include dependency hydration for computed fields")
        .into_inner();
    assert!(hydrated.columns.is_empty());
    assert!(hydrated.aggregates.is_empty());
}
