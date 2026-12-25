use common::proto::kompress::{connect_tables as api, table_definition::UniqueGroup};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::table_definition::models::{ColumnDeclaration, TableDefinitionRequest};
use crate::table_definition::operations::{
    add_table_columns::{execute_add_columns, prepare_typed_add_columns},
    post_table_definition::{execute_table_definition, prepare_table_definition},
};

use super::{invalid, values::Type};

#[derive(Default)]
pub(super) struct Changes {
    pub links: Vec<TableDefinitionRequest>,
    pub tables: Vec<TableDefinitionRequest>,
}

impl Changes {
    pub fn link(
        &mut self,
        profile: &str,
        table: &api::Table,
        column: &api::Column,
        to: &api::Table,
    ) {
        self.links.push(TableDefinitionRequest {
            profile_name: profile.into(),
            table_name: table.name.clone(),
            columns: vec![ColumnDeclaration::new(&column.name, Type::link(to).field)],
            ..Default::default()
        });
    }

    pub fn memory(
        &mut self,
        profile: &str,
        table: &api::Table,
        fields: Vec<(&api::Column, Type)>,
        keys: usize,
    ) -> Result<(), Status> {
        let mut columns = Vec::new();
        for (index, (column, ty)) in fields.into_iter().enumerate() {
            if ty.field.is_money() && ty.currency.is_none() {
                return Err(invalid());
            }
            let mut declaration = ColumnDeclaration::new(&column.name, ty.field);
            declaration.currency = ty.currency.unwrap_or_default();
            declaration.required = index < keys;
            declaration.unique = index == 0 && keys == 1;
            columns.push(declaration);
        }
        let unique_groups = if keys > 1 {
            vec![UniqueGroup {
                columns: columns[..keys].iter().map(|c| c.name.clone()).collect(),
            }]
        } else {
            Vec::new()
        };
        self.tables.push(TableDefinitionRequest {
            profile_name: profile.into(),
            table_name: table.name.clone(),
            columns,
            unique_groups,
            ..Default::default()
        });
        Ok(())
    }

    pub async fn apply(
        self,
        tx: &mut Transaction<'_, Postgres>,
        profile: &str,
    ) -> Result<(), Status> {
        let modules = crate::capabilities::for_profile_on(tx, profile).await?;
        for request in self.links {
            execute_add_columns(tx, prepare_typed_add_columns(request)?).await?;
        }
        for request in self.tables {
            execute_table_definition(tx, prepare_table_definition(request, &modules)?).await?;
        }
        Ok(())
    }
}
