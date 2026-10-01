use common::proto::komp_ac::table_definition::ModuleColumnRole as ProtoRole;
use tonic::Status;

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize, sqlx::Type)]
#[serde(try_from = "String", into = "String")]
#[sqlx(transparent)]
pub(crate) struct ModuleColumnRole(String);

impl ModuleColumnRole {
    pub(crate) fn new(module_id: &str, name: &str) -> Result<Self, Status> {
        fn valid(value: &str) -> bool {
            value.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        }
        if !valid(module_id) || !valid(name) {
            return Err(Status::invalid_argument("Invalid module column role"));
        }
        Ok(Self(format!("{module_id}:{name}")))
    }

    pub(crate) fn from_proto(value: Option<ProtoRole>) -> Result<Option<Self>, Status> {
        value
            .map(|role| Self::new(&role.module_id, &role.name))
            .transpose()
    }

    pub(crate) fn parts(&self) -> Result<(&str, &str), Status> {
        self.0
            .split_once(':')
            .ok_or_else(|| Status::invalid_argument("Invalid module column role"))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ModuleColumnRole {
    type Error = Status;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let (module_id, name) = value.split_once(':').ok_or_else(|| {
            Status::invalid_argument("A module column role must include its module")
        })?;
        Self::new(module_id, name)
    }
}

impl From<ModuleColumnRole> for String {
    fn from(value: ModuleColumnRole) -> Self {
        value.0
    }
}
