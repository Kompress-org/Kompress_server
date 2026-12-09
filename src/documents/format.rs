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
            Self::Typst if renderer_version.trim().is_empty() => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-bcc6fd609577",
            )),
            Self::PlainText
                if renderer_version != crate::modules::documents_text::template::VERSION =>
            {
                Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-a6eef9044f47",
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
        use common::proto::kompress::document_data::DocumentFormat as ProtoFormat;
        match ProtoFormat::try_from(value) {
            Ok(ProtoFormat::Typst) => Ok(Self::Typst),
            Ok(ProtoFormat::PlainText) => Ok(Self::PlainText),
            _ => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-cdb02b9c06ee",
            )),
        }
    }
}

impl From<DocumentFormat> for common::proto::kompress::document_data::DocumentFormat {
    fn from(value: DocumentFormat) -> Self {
        match value {
            DocumentFormat::Typst => Self::Typst,
            DocumentFormat::PlainText => Self::PlainText,
        }
    }
}
