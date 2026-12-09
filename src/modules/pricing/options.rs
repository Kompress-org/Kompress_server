use serde::{Deserialize, Serialize};
use tonic::Status;

use crate::currency_conversion::CurrencyConversionOptions;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum PriceChoice {
    Suggestion {
        fingerprint: String,
    },
    Manual {
        reason: String,
        fingerprint: Option<String>,
    },
    Keep {
        reason: String,
        fingerprint: Option<String>,
    },
}

impl PriceChoice {
    pub(super) fn expected_fingerprint(&self) -> Option<&str> {
        match self {
            Self::Suggestion { fingerprint } => Some(fingerprint),
            Self::Manual { fingerprint, .. } | Self::Keep { fingerprint, .. } => {
                fingerprint.as_deref()
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BindingChoice {
    pub binding_id: i64,
    pub choice: PriceChoice,
    pub conversion_options: Option<CurrencyConversionOptions>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SaveOptions {
    pub choices: Vec<BindingChoice>,
}

impl SaveOptions {
    pub(super) fn from_proto(
        choices: Vec<common::proto::kompress::pricing::PricingChoice>,
    ) -> Result<Self, Status> {
        use common::proto::kompress::pricing::PricingChoiceKind;
        let choices = choices
            .into_iter()
            .map(|input| {
                let choice = match PricingChoiceKind::try_from(input.kind).map_err(|_| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-a2e7f2e272b2")
                })? {
                    PricingChoiceKind::Suggestion if input.reason.is_empty() => {
                        PriceChoice::Suggestion {
                            fingerprint: input.fingerprint,
                        }
                    }
                    PricingChoiceKind::Manual => PriceChoice::Manual {
                        reason: input.reason,
                        fingerprint: (!input.fingerprint.is_empty()).then_some(input.fingerprint),
                    },
                    PricingChoiceKind::Keep => PriceChoice::Keep {
                        reason: input.reason,
                        fingerprint: (!input.fingerprint.is_empty()).then_some(input.fingerprint),
                    },
                    _ => {
                        return Err(crate::i18n::status(
                            tonic::Code::InvalidArgument,
                            "server-674d005a90e2",
                        ));
                    }
                };
                Ok(BindingChoice {
                    binding_id: input.binding_id,
                    choice,
                    conversion_options: input.conversion_options,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let result = Self { choices };
        result.validate()?;
        Ok(result)
    }

    pub(crate) fn validate(&self) -> Result<(), Status> {
        if self.choices.is_empty() || self.choices.len() > 128 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-0112d8a9e9e1",
            ));
        }
        let mut bindings = std::collections::HashSet::new();
        for choice in &self.choices {
            if choice.binding_id <= 0 || !bindings.insert(choice.binding_id) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-577673e5e885",
                ));
            }
            if let Some(fingerprint) = choice.choice.expected_fingerprint() {
                if fingerprint.len() != 64
                    || !fingerprint
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-2f4dd76eaa7e",
                    ));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn fingerprint(&self) -> Result<Vec<u8>, Status> {
        self.validate()?;
        let mut sorted = self.clone();
        sorted.choices.sort_by_key(|choice| choice.binding_id);
        serde_json::to_vec(&sorted).map_err(crate::error::internal)
    }
}
