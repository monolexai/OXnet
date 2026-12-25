#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResidentMode {
    Enabled,
    Paused,
    Retired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResidentModeParseError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResidentTransitionRefusal {
    Retired,
}

impl ResidentMode {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Enabled => "enabled",
            Self::Paused => "paused",
            Self::Retired => "retired",
        }
    }

    #[must_use]
    pub fn permits_dispatch(self) -> bool {
        matches!(self, Self::Enabled)
    }

    pub fn transition(self, next: Self) -> Result<bool, ResidentTransitionRefusal> {
        if self == next {
            Ok(false)
        } else if self == Self::Retired {
            Err(ResidentTransitionRefusal::Retired)
        } else {
            Ok(true)
        }
    }
}

impl core::str::FromStr for ResidentMode {
    type Err = ResidentModeParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "enabled" => Ok(Self::Enabled),
            "paused" => Ok(Self::Paused),
            "retired" => Ok(Self::Retired),
            _ => Err(ResidentModeParseError),
        }
    }
}

