use super::*;
use proptest::{collection::vec, prelude::*};

/// A few keys, some of which begin others.
fn key() -> impl Strategy<Value = Vec<u8>> {
    vec(prop::sample::select(vec![0u8, 1, 0xff]), 0..4)
}
fn edits() -> impl Strategy<Value = Edits> {
    // Some values are longer than a page.
    let length = prop_oneof![9 => 0usize..300, 1 => 0usize..40_000];
    let value = prop::option::weighted(0.7, (any::<u8>(), length));
    let edit = (key(), value).prop_map(|(key, value)| (key, value.map(|(of, n)| vec![of; n])));
    vec(edit, 0..12).prop_map(|edits| edits.into_iter().collect())
}
/// A range, a limit, and whether it goes back.
type Asked = (Vec<u8>, Vec<u8>, usize, bool);
fn asked() -> impl Strategy<Value = Vec<Asked>> {
    let limit = prop_oneof![3 => 0usize..9, 1 => Just(usize::MAX)];
    vec((key(), key(), limit, any::<bool>()), 8)
}
fn make(all: &mut BTreeMap<Vec<u8>, Vec<u8>>, edits: &Edits) {
    for (key, value) in edits {
        match value {
            Some(value) => all.insert(key.clone(), value.clone()),
            None => all.remove(key),
        };
    }
}
/// That a version answers as a map of all its entries does.
fn agree(version: &dyn Version, all: &BTreeMap<Vec<u8>, Vec<u8>>, asked: &[Asked]) {
    for (start, end, limit, back) in asked {
        assert_eq!(version.get(start).unwrap().as_ref(), all.get(start));
        let within = all.iter().filter(|(key, _)| *key >= start && *key < end);
        let within = within.map(|(key, value)| (key.clone(), value.clone()));
        let range = &**start..&**end;
        let (found, wanted): (_, Vec<_>) = match back {
            true => (
                version.last(range, *limit),
                within.rev().take(*limit).collect(),
            ),
            false => (version.first(range, *limit), within.take(*limit).collect()),
        };
        // Long values would fill the message.
        assert!(
            found.unwrap() == wanted,
            "{start:?}..{end:?}, {limit}, {back}"
        );
    }
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(std::env::var("PROPTEST_CASES").ok().and_then(|c| c.parse().ok()).unwrap_or(32)))]
    /// An engine has what it was given, each version of it stays as it was, and it goes on in its file.
    #[test]
    fn engines_keep_entries_in_order(
        steps in vec((edits(), any::<bool>(), any::<bool>()), 1..8),
        asked in asked(),
    ) {
        let mut engine = create().unwrap();
        let (mut all, mut held) = (BTreeMap::new(), vec![]);
        for (edits, hold, reopen) in steps {
            engine.apply(&edits).unwrap();
            make(&mut all, &edits);
            if hold {
                held.push((engine.version().unwrap(), all.clone()));
            }
            for (version, all) in &held {
                agree(&**version, all, &asked);
            }
            if reopen {
                held.clear();
                engine = open(engine.close().unwrap()).unwrap();
            }
            agree(&*engine.version().unwrap(), &all, &asked);
        }
    }
    /// Edits that wait read as they will once an engine has them.
    #[test]
    fn what_waits_reads_as_made(
        first in edits(), waiting in vec(edits(), 0..5), asked in asked(),
    ) {
        let (mut all, mut over) = (BTreeMap::new(), vec![]);
        make(&mut all, &first);
        // The layers below are a version like any other.
        let mut layers = Layers::default().with(Arc::new(first));
        for edits in waiting {
            make(&mut all, &edits);
            over.push(edits);
        }
        layers = Layers::of(Arc::new(layers));
        for edits in over {
            layers = layers.with(Arc::new(edits));
        }
        agree(&layers, &all, &asked);
        for (start, end, limit, _) in &asked {
            let mut passed = vec![];
            layers.pass(&**start..&**end, |key, value| {
                passed.push((key, value));
                Ok(passed.len() < *limit)
            }).unwrap();
            let wanted = all.iter().filter(|(key, _)| *key >= start && *key < end);
            let wanted = wanted.take((*limit).max(1)).map(|(key, value)| (key.clone(), value.clone()));
            prop_assert!(passed == wanted.collect::<Vec<_>>());
        }
    }
}
/// Threads may read one version at once, as reads of a Flow do.
#[test]
fn threads_share_a_version() -> Result<()> {
    let keys: Vec<_> = (0..600u32)
        .map(|n| [n.to_be_bytes(), [7; 4]].concat())
        .collect();
    let mut engine = create()?;
    engine.apply(
        &keys
            .iter()
            .map(|key| (key.clone(), Some(vec![9; 200])))
            .collect(),
    )?;
    for _ in 0..4 {
        let version = engine.version()?;
        std::thread::scope(|scope| {
            for n in 0..8 {
                let (version, keys) = (&version, &keys);
                scope.spawn(move || {
                    for key in keys.iter().skip(n).step_by(4) {
                        assert_eq!(version.get(key).unwrap(), Some(vec![9; 200]));
                    }
                });
            }
        });
    }
    Ok(())
}
