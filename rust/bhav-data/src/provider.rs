use std::collections::HashSet;

/// Identifier type determines which INDstocks endpoint batch limit applies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentifierKind {
    LiveScripCode,
    ExpiredTradingSymbol,
}

impl IdentifierKind {
    pub const fn max_per_request(self) -> usize {
        match self {
            Self::LiveScripCode => 5,
            Self::ExpiredTradingSymbol => 50,
        }
    }
}

/// Deduplicate identifiers in first-seen order, then split them to the
/// corresponding INDstocks request cap.
pub fn batch_identifiers(ids: &[String], kind: IdentifierKind) -> Vec<Vec<String>> {
    let mut seen = HashSet::with_capacity(ids.len());
    let unique: Vec<&String> = ids.iter().filter(|id| seen.insert(id.as_str())).collect();
    unique
        .chunks(kind.max_per_request())
        .map(|chunk| chunk.iter().map(|id| (*id).clone()).collect())
        .collect()
}
