use aios_workflow::dag::{DagNodeSpec, TaskState, WorkflowDag};
use std::time::Instant;

fn node(id: &str, deps: &[&str], joins: &[&str]) -> DagNodeSpec {
    let mut spec = DagNodeSpec::new(id);
    spec.depends_on = deps.iter().map(|s| s.to_string()).collect();
    spec.wire_into = joins.iter().map(|s| s.to_string()).collect();
    spec
}

#[test]
fn a_cycle_crossing_old_branches_rolls_back_the_entire_batch() {
    let mut dag = WorkflowDag::new(
        "cross",
        vec![
            node("parent", &[], &[]),
            node("left", &["parent"], &[]),
            node("right", &["parent"], &[]),
            node("bridge", &["left", "right"], &[]),
            node("downstream", &["bridge"], &[]),
            node("finished", &["parent"], &[]),
        ],
    )
    .unwrap();
    dag.get_mut("finished").unwrap().state = TaskState::Succeeded;
    let before = dag.graph_snapshot();
    let error = dag
        .spawn_batch(
            "parent",
            vec![
                node("good", &[], &["left", "right", "finished"]),
                node("closes-loop", &["downstream"], &["right"]),
            ],
        )
        .unwrap_err();
    assert_eq!(error, "Dynamic task 'closes-loop' introduced a cycle");
    assert_eq!(dag.graph_snapshot(), before);
    assert_eq!(
        dag.node_ids(),
        [
            "parent",
            "left",
            "right",
            "bridge",
            "downstream",
            "finished"
        ]
    );
    assert!(!dag.contains("good"));
    assert!(!dag.contains("closes-loop"));
    assert!(dag.detect_cycle().unwrap().is_none());

    let added = dag
        .spawn_batch(
            "parent",
            vec![
                node("good", &[], &["right", "right", "finished"]),
                node("closes-loop", &["good"], &["left"]),
            ],
        )
        .unwrap();
    assert_eq!(added, ["good", "closes-loop"]);
    assert_eq!(
        dag.get("right").unwrap().spec.depends_on,
        ["parent", "good"]
    );
    assert_eq!(dag.get("finished").unwrap().spec.depends_on, ["parent"]);
    assert!(dag.detect_cycle().unwrap().is_none());
}

#[test]
fn missing_and_cyclic_forward_references_restore_the_original_graph() {
    let mut dag = WorkflowDag::new("forward", vec![node("p", &[], &[])]).unwrap();
    let before = dag.graph_snapshot();
    let missing = dag
        .spawn_batch(
            "p",
            vec![node("a", &["b"], &[]), node("b", &["absent"], &["a"])],
        )
        .unwrap_err();
    assert_eq!(missing, "Task 'b' depends on non-existent task 'absent'");
    assert_eq!(dag.graph_snapshot(), before);
    let cycle = dag
        .spawn_batch("p", vec![node("a", &["b"], &[]), node("b", &["a"], &[])])
        .unwrap_err();
    assert_eq!(cycle, "Dynamic task 'a' introduced a cycle");
    assert_eq!(dag.graph_snapshot(), before);
    dag.spawn_batch("p", vec![node("a", &["b"], &[]), node("b", &[], &[])])
        .unwrap();
    assert!(dag.detect_cycle().unwrap().is_none());
}

#[test]
fn a_new_observer_of_an_old_join_cycle_is_not_blamed_for_it() {
    let mut dag = WorkflowDag::new(
        "observer",
        vec![node("parent", &[], &[]), node("join", &["parent"], &[])],
    )
    .unwrap();
    let before = dag.graph_snapshot();
    let err = dag
        .spawn_batch(
            "parent",
            vec![
                node("observer", &["loop"], &[]),
                node("loop", &["join"], &["join"]),
            ],
        )
        .unwrap_err();
    assert_eq!(err, "Dynamic task 'loop' introduced a cycle");
    assert_eq!(dag.graph_snapshot(), before);
}

#[test]
fn a_dynamic_edge_closing_a_deep_chain_rolls_back() {
    const DEPTH: usize = 8_000;
    let mut specs = vec![node("parent", &[], &[]), node("join", &["parent"], &[])];
    let mut previous = String::from("join");
    for i in 0..DEPTH {
        let id = format!("link-{i}");
        specs.push(node(&id, &[&previous], &[]));
        previous = id;
    }
    let mut dag = WorkflowDag::new("deep", specs).unwrap();
    let error = dag
        .spawn_batch("parent", vec![node("loop", &[&previous], &["join"])])
        .unwrap_err();
    assert_eq!(error, "Dynamic task 'loop' introduced a cycle");
    assert!(!dag.contains("loop"));
    assert_eq!(dag.get("join").unwrap().spec.depends_on, ["parent"]);
    assert_eq!(dag.node_ids().len(), DEPTH + 2);
    assert!(dag.detect_cycle().unwrap().is_none());
}

#[test]
fn unrelated_components_stay_unchanged_across_sparse_spawns() {
    const UNRELATED: usize = 5000;
    const BATCHES: usize = 128;
    let mut specs = vec![node("parent", &[], &[]), node("join", &["parent"], &[])];
    for i in 0..UNRELATED {
        let mut spec = DagNodeSpec::new(format!("unrelated-{i}"));
        if i % 5 != 0 {
            spec.depends_on.push(format!("unrelated-{}", i - 1));
        }
        specs.push(spec);
    }
    let mut dag = WorkflowDag::new("sparse", specs).unwrap();
    let start = Instant::now();
    for i in 0..BATCHES {
        dag.spawn_batch("parent", vec![node(&format!("child-{i}"), &[], &["join"])])
            .unwrap();
    }
    let elapsed = start.elapsed();
    assert_eq!(dag.node_ids().len(), UNRELATED + BATCHES + 2);
    assert_eq!(dag.get("join").unwrap().spec.depends_on.len(), BATCHES + 1);
    for i in 0..UNRELATED {
        let id = format!("unrelated-{i}");
        assert_eq!(dag.node_ids()[i + 2], id);
        let deps = &dag.get(&id).unwrap().spec.depends_on;
        if i % 5 == 0 {
            assert!(deps.is_empty());
        } else {
            assert_eq!(deps, &[format!("unrelated-{}", i - 1)]);
        }
    }
    assert!(dag.detect_cycle().unwrap().is_none());
    eprintln!("{BATCHES} sparse spawns with {UNRELATED} unrelated nodes: {elapsed:?}");
}
