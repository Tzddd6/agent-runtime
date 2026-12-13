//! Per-run DAG indices. A public WorkflowDag permits arbitrary get_mut edits, so
//! these indices belong to the engine, where all transitions are serialized.
use crate::dag::{TaskState, WorkflowDag};
use std::collections::{BTreeSet, HashMap};

pub(crate) struct Frontier {
    positions: HashMap<String, usize>,
    children: Vec<Vec<usize>>,
    remaining: Vec<usize>,
    ready: BTreeSet<usize>,
    blocked: BTreeSet<(usize, usize)>,
    depth: Option<Vec<usize>>,
}

impl Frontier {
    pub(crate) fn new(dag: &WorkflowDag, critical_path: bool) -> Self {
        let ids = dag.node_ids();
        let positions: HashMap<_, _> = ids
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, s)| (s, i))
            .collect();
        let mut next = Self {
            positions,
            children: vec![Vec::new(); ids.len()],
            remaining: vec![0; ids.len()],
            ready: BTreeSet::new(),
            blocked: BTreeSet::new(),
            depth: None,
        };
        for (i, id) in ids.iter().enumerate() {
            let Some(node) = dag.get(id) else { continue };
            for parent in &node.spec.depends_on {
                let parent_i = next.positions[parent];
                next.children[parent_i].push(i);
                if let Some(p) = dag.get(parent) {
                    if p.state != TaskState::Succeeded {
                        next.remaining[i] += 1;
                    }
                    if p.state.blocks_downstream() && node.state == TaskState::Waiting {
                        next.blocked.insert((0, i));
                    }
                }
            }
            if next.remaining[i] == 0 && node.state == TaskState::Waiting {
                next.ready.insert(i);
            }
        }
        if critical_path {
            // Reverse topological traversal avoids recursion even on deep chains.
            let mut pending: Vec<_> = next.children.iter().map(Vec::len).collect();
            let mut stack: Vec<_> = (0..ids.len()).filter(|i| pending[*i] == 0).collect();
            let mut depths = vec![1; ids.len()];
            while let Some(i) = stack.pop() {
                if let Some(node) = dag.get(&ids[i]) {
                    for parent in &node.spec.depends_on {
                        let p = next.positions[parent];
                        depths[p] = depths[p].max(depths[i] + 1);
                        pending[p] -= 1;
                        if pending[p] == 0 {
                            stack.push(p);
                        }
                    }
                }
            }
            next.depth = Some(depths);
        }
        next
    }

    pub(crate) fn depth(&self, id: &str) -> usize {
        self.depth.as_ref().map_or(0, |d| d[self.positions[id]])
    }

    pub(crate) fn ready_ids(&self, dag: &WorkflowDag) -> Vec<String> {
        self.ready
            .iter()
            .map(|i| dag.node_ids()[*i].clone())
            .collect()
    }

    pub(crate) fn downstream_agents(&self, dag: &WorkflowDag, id: &str) -> Vec<String> {
        let Some(node) = dag.get(id) else {
            return vec![];
        };
        let mut out = node.spec.authorize_agents.clone();
        out.extend(self.children[self.positions[id]].iter().filter_map(|&i| {
            dag.get(&dag.node_ids()[i])
                .map(|n| n.spec.agent_name().to_owned())
        }));
        out
    }

    // Exactly once for each committed transition. A dynamic spawn can rewire
    // an existing waiting join. Rebuild at that topology boundary before
    // returning to dispatch, never for ordinary state changes.
    pub(crate) fn committed(&mut self, dag: &WorkflowDag, ids: &[String]) {
        if dag.node_ids().len() != self.positions.len() {
            *self = Self::new(dag, self.depth.is_some());
            return;
        }
        for id in ids {
            let i = self.positions[id];
            self.ready.remove(&i);
            let Some(node) = dag.get(id) else { continue };
            match node.state {
                TaskState::Waiting if self.remaining[i] == 0 => {
                    self.ready.insert(i);
                }
                TaskState::Succeeded => {
                    for &child in &self.children[i] {
                        self.remaining[child] -= 1;
                        if self.remaining[child] == 0
                            && dag
                                .get(&dag.node_ids()[child])
                                .is_some_and(|n| n.state == TaskState::Waiting)
                        {
                            self.ready.insert(child);
                        }
                    }
                }
                state if state.blocks_downstream() => {
                    self.blocked
                        .extend(self.children[i].iter().map(|&child| (0, child)));
                }
                _ => {}
            }
        }
    }

    pub(crate) fn isolate(&mut self, dag: &mut WorkflowDag) -> Vec<String> {
        let mut skipped = Vec::new();
        // Preserve the scan implementation's insertion order, including back
        // edges in insertion order that were previously seen on the next pass.
        while let Some((pass, i)) = self.blocked.pop_first() {
            let id = dag.node_ids()[i].clone();
            let Some(node) = dag.get_mut(&id) else {
                continue;
            };
            if node.state != TaskState::Waiting {
                continue;
            }
            node.state = TaskState::IsolatedSkipped;
            self.ready.remove(&i);
            skipped.push(id);
            for &child in &self.children[i] {
                self.blocked.insert((pass + usize::from(child < i), child));
            }
        }
        skipped
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::DagNodeSpec;

    #[test]
    fn frontier_matches_reference_through_failures_retries_and_dynamic_rewires() {
        for seed in 0..8 {
            let tasks = (0..56)
                .rev()
                .map(|i| {
                    let mut spec = DagNodeSpec::new(i.to_string());
                    if i >= 6 {
                        spec.depends_on = vec![(i - 6).to_string(), (i - 4).to_string()];
                    }
                    spec
                })
                .collect();
            let mut dag = WorkflowDag::new("frontier", tasks).unwrap();
            let mut index = Frontier::new(&dag, true);
            let mut did_retry = false;
            let mut did_spawn = false;
            loop {
                let mut reference = dag.clone();
                assert_eq!(
                    index.isolate(&mut dag),
                    reference.propagate_fault_isolation()
                );
                assert_eq!(dag.states_map(), reference.states_map());
                assert_eq!(index.ready_ids(&dag), dag.ready_ids());
                let Some(next) = dag.ready_ids().first().cloned() else {
                    break;
                };
                assert_eq!(index.depth(&next), dag.critical_path_depths()[&next]);
                let mut downstream = index.downstream_agents(&dag, &next);
                downstream.sort();
                downstream.dedup();
                assert_eq!(downstream, dag.downstream_agents_for(&next));
                let ids = std::slice::from_ref(&next);
                dag.get_mut(&next).unwrap().state = TaskState::Running;
                index.committed(&dag, ids);
                if !did_retry {
                    did_retry = true;
                    dag.get_mut(&next).unwrap().state = TaskState::Waiting;
                } else if !did_spawn {
                    did_spawn = true;
                    let mut child = DagNodeSpec::new("spawn");
                    child.wire_into.push("7".into());
                    dag.spawn_batch(&next, vec![child]).unwrap();
                    dag.get_mut(&next).unwrap().state = TaskState::Succeeded;
                } else {
                    dag.get_mut(&next).unwrap().state = if next == seed.to_string() {
                        TaskState::Failed
                    } else {
                        TaskState::Succeeded
                    };
                }
                index.committed(&dag, ids);
            }
            assert!(!dag.has_pending());
        }
    }
}
