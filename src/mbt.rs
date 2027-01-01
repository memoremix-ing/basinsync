//! Replays traces of a server's spec, `specs/NAME.qnt`, against a driver.
//!
//! `BASINSYNC_MBT_TRACES` deepens a run; `QUINT_SEED` reproduces one.
use quint_connect::{
    Driver,
    runner::{Config, RunConfig, gen_random_seed, run_test},
};

/// Run a test's traces of `steps` steps at most, from `init` or a `start_…` of the spec's.
pub(crate) fn replay(
    driver: impl Driver,
    test: &str,
    (spec, init): (&str, Option<&str>),
    (traces, steps): (usize, usize),
) {
    // The runner directly rather than #[quint_run], whose seed is fixed at compile time.
    let env = |name: &str| std::env::var(name).ok();
    let traces = env("BASINSYNC_MBT_TRACES").map_or(traces, |n| n.parse().unwrap());
    let config = Config {
        test_name: test.into(),
        gen_config: RunConfig {
            spec: format!("{}/specs/{spec}.qnt", env!("CARGO_MANIFEST_DIR")),
            main: Some(spec.into()),
            init: init.map(Into::into),
            step: Some("serverStep".into()),
            max_samples: Some(traces),
            max_steps: Some(steps),
            seed: env("QUINT_SEED").unwrap_or_else(gen_random_seed),
        },
    };
    if let Err(error) = run_test(driver, config) {
        panic!("{error:#}");
    }
}
