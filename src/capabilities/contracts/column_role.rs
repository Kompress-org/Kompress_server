use crate::modules::accounting::AccountingColumnRole;
use common::proto::kompress::table_definition::ModuleColumnRole as ProtoRole;
use tonic::Status;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub(crate) enum ModuleColumnRole {
    Accounting(AccountingColumnRole),
}

impl ModuleColumnRole {
    pub(crate) fn new(module_id: &str, name: &str) -> Result<Self, Status> {
        match module_id {
            "accounting" => AccountingColumnRole::parse(name).map(Self::Accounting),
            _ => Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-83c2e50ceb40")),
        }
    }

    pub(crate) fn from_proto(value: Option<ProtoRole>) -> Result<Option<Self>, Status> {
        value
            .map(|role| Self::new(&role.module_id, &role.name))
            .transpose()
    }

    pub(crate) const fn module_id(self) -> &'static str {
        match self {
            Self::Accounting(_) => "accounting",
        }
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Accounting(role) => role.name(),
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Accounting(AccountingColumnRole::Name) => "accounting:name",
            Self::Accounting(AccountingColumnRole::TaxPointDate) => "accounting:tax_point_date",
            Self::Accounting(AccountingColumnRole::AccountingAmount) => "accounting:accounting_amount",
            Self::Accounting(AccountingColumnRole::Account) => "accounting:account",
            Self::Accounting(AccountingColumnRole::Debit) => "accounting:debit",
            Self::Accounting(AccountingColumnRole::Credit) => "accounting:credit",
        }
    }
}

impl TryFrom<String> for ModuleColumnRole {
    type Error = Status;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let (module_id, name) = value.split_once(':').ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7040d9c2d1de")
        })?;
        Self::new(module_id, name)
    }
}

impl From<ModuleColumnRole> for String {
    fn from(value: ModuleColumnRole) -> Self {
        value.as_str().to_string()
    }
}

impl sqlx::Type<sqlx::Postgres> for ModuleColumnRole {
    fn type_info() -> sqlx::postgres::PgTypeInfo {
        <String as sqlx::Type<sqlx::Postgres>>::type_info()
    }

    fn compatible(ty: &sqlx::postgres::PgTypeInfo) -> bool {
        <String as sqlx::Type<sqlx::Postgres>>::compatible(ty)
    }
}

impl<'r> sqlx::Decode<'r, sqlx::Postgres> for ModuleColumnRole {
    fn decode(value: sqlx::postgres::PgValueRef<'r>) -> Result<Self, sqlx::error::BoxDynError> {
        let value = <String as sqlx::Decode<'r, sqlx::Postgres>>::decode(value)?;
        Self::try_from(value).map_err(Into::into)
    }
}

impl<'q> sqlx::Encode<'q, sqlx::Postgres> for ModuleColumnRole {
    fn encode_by_ref(
        &self,
        buffer: &mut sqlx::postgres::PgArgumentBuffer,
    ) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
        <&str as sqlx::Encode<'q, sqlx::Postgres>>::encode_by_ref(&self.as_str(), buffer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_boundaries_preserve_every_accounting_role() {
        for (name, accounting) in [
            ("name", AccountingColumnRole::Name),
            ("tax_point_date", AccountingColumnRole::TaxPointDate),
            ("accounting_amount", AccountingColumnRole::AccountingAmount),
            ("account", AccountingColumnRole::Account),
            ("debit", AccountingColumnRole::Debit),
            ("credit", AccountingColumnRole::Credit),
        ] {
            let role = ModuleColumnRole::Accounting(accounting);
            let stored = format!("accounting:{name}");
            assert_eq!(role.module_id(), "accounting");
            assert_eq!(role.name(), name);
            assert_eq!(role.as_str(), stored);
            assert_eq!(ModuleColumnRole::try_from(stored.clone()).unwrap(), role);
            assert_eq!(
                ModuleColumnRole::from_proto(Some(ProtoRole {
                    module_id: "accounting".into(),
                    name: name.into(),
                }))
                .unwrap(),
                Some(role)
            );
            let json = serde_json::Value::String(stored.clone());
            assert_eq!(serde_json::to_value(role).unwrap(), json);
            assert_eq!(
                serde_json::from_value::<ModuleColumnRole>(json).unwrap(),
                role
            );
            let mut buffer = sqlx::postgres::PgArgumentBuffer::default();
            assert!(matches!(
                sqlx::Encode::<sqlx::Postgres>::encode_by_ref(&role, &mut buffer).unwrap(),
                sqlx::encode::IsNull::No
            ));
            assert_eq!(&buffer[..], stored.as_bytes());
        }
        assert_eq!(ModuleColumnRole::from_proto(None).unwrap(), None);
    }

    #[test]
    fn unknown_modules_and_roles_are_rejected_at_boundaries() {
        for (module, name) in [
            ("accounting", "debti"),
            ("accounting", ""),
            ("accounting", "Debit"),
            ("accounting", "debit:credit"),
            ("exchange_rates", "debit"),
            ("unknown", "debit"),
            ("", "debit"),
        ] {
            assert!(
                ModuleColumnRole::from_proto(Some(ProtoRole {
                    module_id: module.into(),
                    name: name.into(),
                }))
                .is_err()
            );
            let stored = format!("{module}:{name}");
            assert!(ModuleColumnRole::try_from(stored.clone()).is_err());
            assert!(
                serde_json::from_value::<ModuleColumnRole>(serde_json::Value::String(stored))
                    .is_err()
            );
        }
        assert!(ModuleColumnRole::try_from("debit".to_string()).is_err());
    }
}
