use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    UncertainReruns = 1,
    ProposalsReland,
    IdReuseAccepted,
    FenceIgnored,
    ReopenSkipsLast,
    UncertainToolSilent,
    HaltWritesPartly,
}

impl Mutation {
    pub const ALL: [Self; 7] = [
        Self::UncertainReruns,
        Self::ProposalsReland,
        Self::IdReuseAccepted,
        Self::FenceIgnored,
        Self::ReopenSkipsLast,
        Self::UncertainToolSilent,
        Self::HaltWritesPartly,
    ];

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::UncertainReruns => "uncertain-reruns",
            Self::ProposalsReland => "proposals-reland",
            Self::IdReuseAccepted => "id-reuse-accepted",
            Self::FenceIgnored => "fence-ignored",
            Self::ReopenSkipsLast => "reopen-skips-last",
            Self::UncertainToolSilent => "uncertain-tool-silent",
            Self::HaltWritesPartly => "halt-writes-partly",
        }
    }

    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|mutation| mutation.name() == name)
    }
}

static ACTIVE: AtomicU8 = AtomicU8::new(0);

pub fn set(mutation: Option<Mutation>) {
    ACTIVE.store(
        mutation.map_or(0, |mutation| mutation as u8),
        Ordering::Relaxed,
    );
}

#[must_use]
pub fn mutated(mutation: Mutation) -> bool {
    ACTIVE.load(Ordering::Relaxed) == mutation as u8
}
