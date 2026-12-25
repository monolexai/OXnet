#[derive(Clone, Copy, Debug)]
pub struct AdoptionEvidence {
    pub different_host: bool,
    pub exclusive_executor: bool,
    pub safe_boundary: bool,
    pub family_closed: bool,
    pub no_external_effects: bool,
    pub no_cancel: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdoptionRefusal {
    CurrentHost,
    Executor,
    Boundary,
    Family,
    ResidentFamily,
    ExternalEffects,
    Cancelled,
}
impl AdoptionRefusal {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CurrentHost => "already_current_host",
            Self::Executor => "executor_unverified",
            Self::Boundary => "unsafe_boundary",
            Self::Family => "family_not_terminal",
            Self::ResidentFamily => "family_frontier_unverified",
            Self::ExternalEffects => "external_effects_unverified",
            Self::Cancelled => "cancelled",
        }
    }
}
impl AdoptionEvidence {
    pub fn decide(self) -> Result<(), AdoptionRefusal> {
        self.decide_under(self.family_closed, AdoptionRefusal::Family)
    }
    pub fn decide_resident(
        self,
        family_safe_frontiers: bool,
    ) -> Result<(), AdoptionRefusal> {
        self.decide_under(
            family_safe_frontiers,
            AdoptionRefusal::ResidentFamily,
        )
    }
    fn decide_under(
        self,
        family_proof: bool,
        family_refusal: AdoptionRefusal,
    ) -> Result<(), AdoptionRefusal> {
        for (valid, reason) in [
            (self.different_host, AdoptionRefusal::CurrentHost),
            (self.safe_boundary, AdoptionRefusal::Boundary),
            (family_proof, family_refusal),
            (self.no_external_effects, AdoptionRefusal::ExternalEffects),
            (self.no_cancel, AdoptionRefusal::Cancelled),
            (self.exclusive_executor, AdoptionRefusal::Executor),
        ] {
            if !valid {
                return Err(reason);
            }
        }
        Ok(())
    }
}
