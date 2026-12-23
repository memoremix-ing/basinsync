//! The Reservoirs with server-owned sequences and databases, and where each keeps them.
use s3::Bucket;
use std::ops::Deref;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reservoir {
    #[default]
    Basin,
    Jet,
}

impl Reservoir {
    /// Its key segment, its internal owner in KernelSpace, and its databases' table
    /// of the applied Milestone.
    pub fn name(self) -> &'static str {
        match self {
            Self::Basin => "basin",
            Self::Jet => "jet",
        }
    }
    pub fn timeline(self) -> String {
        format!("kernelspace/{}/timeline/", self.name())
    }
    pub fn analogue(self) -> String {
        format!("kernelspace/{}/analogue/", self.name())
    }
    pub fn epilogue(self) -> String {
        format!("kernelspace/{}/epilogue/", self.name())
    }
    pub fn heap(self) -> String {
        format!("kernelspace/{}/heap/", self.name())
    }
    /// The Reservoir that writes the sequence holding `key`.
    pub fn writing(key: &str) -> Self {
        let jet = match key.strip_prefix("userspace/flows/") {
            // `${flow}/${revision}/${sequence}/…`
            Some(rest) => !matches!(rest.split('/').nth(2), Some("epilogue")),
            None => key.starts_with("kernelspace/jet/"),
        };
        if jet { Self::Jet } else { Self::Basin }
    }
    /// An operation's name in metrics, where the Basin's go unprefixed.
    pub fn operation(self, basin: &'static str, jet: &'static str) -> &'static str {
        match self {
            Self::Basin => basin,
            Self::Jet => jet,
        }
    }
}

/// A bucket as one of its Reservoirs sees it.
#[derive(Clone)]
pub struct Site {
    bucket: Box<Bucket>,
    pub reservoir: Reservoir,
    /// Without one, a server that loses a race stops.
    pub identity: Option<crate::follower::Identity>,
}

impl Site {
    pub fn new(bucket: &Bucket, reservoir: Reservoir) -> Self {
        Self {
            bucket: Box::new(bucket.clone()),
            reservoir,
            identity: None,
        }
    }
    pub fn basin(bucket: &Bucket) -> Self {
        Self::new(bucket, Reservoir::Basin)
    }
}

impl Deref for Site {
    type Target = Bucket;
    fn deref(&self) -> &Bucket {
        &self.bucket
    }
}
