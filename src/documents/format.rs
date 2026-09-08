use sqlx::PgConnection;
use tonic::Status;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::Type)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub enum DocumentFormat {
    Typst,
    PlainText,
}

impl DocumentFormat {
    pub const fn module_id(self) -> &'static str {
        match self {
            Self::Typst => "documents_typst",
            Self::PlainText => "documents_text",
        }
    }

    pub fn fields(self, source: &str) -> Result<Vec<String>, Status> {
        match self {
            Self::Typst => common::typst_contract::parse(source)
                .map(|contract| contract.field_paths)
                .map_err(|error| Status::invalid_argument(error.to_string())),
            Self::PlainText => crate::modules::documents_text::template::fields(source),
        }
    }

    pub fn validate_renderer(self, renderer_version: &str) -> Result<(), Status> {
        match self {
            Self::Typst if renderer_version.trim().is_empty() => Err(Status::invalid_argument(
                "Typst compiler version is required",
            )),
            Self::PlainText
                if renderer_version != crate::modules::documents_text::template::VERSION =>
            {
                Err(Status::invalid_argument(
                    "Unsupported plain-text renderer version",
                ))
            }
            _ => Ok(()),
        }
    }

    pub(crate) async fn require_on(
        self,
        connection: &mut PgConnection,
        profile_name: &str,
    ) -> Result<(), Status> {
        crate::capabilities::runtime::selection::require_enabled_on(
            connection,
            profile_name,
            self.module_id(),
        )
        .await
    }
}

impl TryFrom<i32> for DocumentFormat {
    type Error = Status;

    fn try_from(value: i32) -> Result<Self, Self::Error> {
        use common::proto::komp_ac::document_data::DocumentFormat as ProtoFormat;
        match ProtoFormat::try_from(value) {
            Ok(ProtoFormat::Typst) => Ok(Self::Typst),
            Ok(ProtoFormat::PlainText) => Ok(Self::PlainText),
            _ => Err(Status::invalid_argument(
                "A valid document format is required",
            )),
        }
    }
}

impl From<DocumentFormat> for common::proto::komp_ac::document_data::DocumentFormat {
    fn from(value: DocumentFormat) -> Self {
        match value {
            DocumentFormat::Typst => Self::Typst,
            DocumentFormat::PlainText => Self::PlainText,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::Type)]
#[serde(rename_all = "snake_case")]
#[sqlx(type_name = "text", rename_all = "snake_case")]
pub(crate) enum AccountingBindingRole {
    Name,
    TaxPointDate,
    Account,
    Debit,
    Credit,
}

impl AccountingBindingRole {
    pub(crate) fn from_proto(value: i32) -> Result<Option<Self>, Status> {
        use common::proto::komp_ac::table_definition::InvoiceTemplateAccountingRole as ProtoRole;
        Ok(
            match ProtoRole::try_from(value)
                .map_err(|_| Status::invalid_argument("Unknown accounting role"))?
            {
                ProtoRole::Unspecified => None,
                ProtoRole::InvoiceTemplateAccountingName => Some(Self::Name),
                ProtoRole::InvoiceTemplateAccountingTaxPointDate => Some(Self::TaxPointDate),
                ProtoRole::InvoiceTemplateAccountingAccount => Some(Self::Account),
                ProtoRole::InvoiceTemplateAccountingDebit => Some(Self::Debit),
                ProtoRole::InvoiceTemplateAccountingCredit => Some(Self::Credit),
            },
        )
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Name => "name",
            Self::TaxPointDate => "tax_point_date",
            Self::Account => "account",
            Self::Debit => "debit",
            Self::Credit => "credit",
        }
    }
}
