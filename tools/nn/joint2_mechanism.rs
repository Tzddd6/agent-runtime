// Appended to a private copy of bundle_dispatch.rs, so Ledger::admit stays
// identical to the measured source and no production visibility changes.
fn replay_frame(ledger: &mut Ledger, cap: Resources, input: Value) -> Value {
    let now = input["now"].as_u64().unwrap();
    let ready: Vec<Job> = serde_json::from_value(input["ready"].clone()).unwrap();
    let reports: BTreeMap<String, Value> =
        serde_json::from_value(input["reports"].clone()).unwrap();

    // The real ledger advances exactly once, and only on the original path.
    // Rebuild its pre-choice feedback snapshot in the same sorted ID order.
    let mut snapshot = ledger.feedback.clone();
    let receipt = ledger.admit("joint2", cap, input).expect("recorded input");
    for (id, report) in reports {
        assert!(snapshot.settle(
            &id,
            report["end_ns"].as_u64().unwrap(),
            report["verified"].as_bool().unwrap(),
        ));
    }
    let free: Resources = serde_json::from_value(receipt["free"].clone()).unwrap();
    let plan = snapshot.joint2(now, &ready, free, cap);
    assert_eq!(json!(plan), receipt["plan"]);
    let releases = snapshot.replay_releases(now);
    let pick = |f: crate::Selector| f(now, &ready, free, cap, &plan, &releases);
    assert_eq!(pick(crate::joint2::select), plan.take);
    let mut variants = BTreeMap::new();
    for &(name, select) in crate::VARIANTS {
        variants.insert(name, pick(select));
    }
    // Only reset the online correction for this forecast. Keep the priors,
    // observed credits, outstanding flights and their original predictions.
    snapshot.reset_replay_correction();
    let cold = snapshot.joint2(now, &ready, free, cap);
    variants.insert("no_online", cold.take);
    json!({
        "take": receipt["take"], "plan": receipt["plan"], "free": receipt["free"],
        "long_calls": receipt["long_calls"], "releases": releases, "variants": variants,
        "cold_estimates": cold.estimates,
    })
}

pub(super) fn replay() {
    let arms: BTreeMap<String, Value> = serde_json::from_reader(io::stdin().lock()).unwrap();
    let mut result = BTreeMap::new();
    for (name, arm) in arms {
        let cap = serde_json::from_value(arm["capacity"].clone()).unwrap();
        let mut ledger = Ledger::default();
        let frames: Vec<_> = arm["frames"]
            .as_array()
            .unwrap()
            .iter()
            .map(|input| replay_frame(&mut ledger, cap, input.clone()))
            .collect();
        result.insert(name, frames);
    }
    serde_json::to_writer(io::stdout().lock(), &result).unwrap();
}
