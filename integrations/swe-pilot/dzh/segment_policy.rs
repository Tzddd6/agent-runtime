const MAX_NO_DEADLINE_WAIT_MS: u64 = 30_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Policy {
    Fifo,
    SegmentFifo,
    Edf,
    Dzh,
}

impl Policy {
    pub(crate) fn parse(name: &str) -> Option<Self> {
        match name {
            "fifo" => Some(Self::Fifo),
            "segment-fifo" => Some(Self::SegmentFifo),
            "edf" => Some(Self::Edf),
            "dzh" => Some(Self::Dzh),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Candidate {
    pub(crate) workflow_order: u64,
    pub(crate) ready_order: u64,
    pub(crate) ready_since_ms: u64,
    pub(crate) deadline_ms: Option<u64>,
    pub(crate) remaining_path_ms: u64,
    pub(crate) restore_cost_ms: u64,
    pub(crate) continuation: bool,
    pub(crate) next_segment_ms: u64,
}

impl Candidate {
    fn arrival_order(&self) -> (u64, u64) {
        (self.ready_order, self.workflow_order)
    }

    fn slack_ms(&self, now_ms: u64) -> Option<i128> {
        let restore_cost_ms = if self.continuation {
            0
        } else {
            self.restore_cost_ms
        };
        self.deadline_ms.map(|deadline| {
            i128::from(deadline)
                - i128::from(now_ms)
                - i128::from(self.remaining_path_ms)
                - i128::from(restore_cost_ms)
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Decision {
    pub(crate) index: usize,
    pub(crate) reason: &'static str,
    pub(crate) slack_ms: Option<i128>,
}

pub(crate) fn select(policy: Policy, now_ms: u64, candidates: &[Candidate]) -> Option<Decision> {
    let ready = candidates.iter().enumerate();
    let decision = |(index, candidate): (usize, &Candidate), reason| Decision {
        index,
        reason,
        slack_ms: candidate.slack_ms(now_ms),
    };
    match policy {
        Policy::Fifo => ready
            .min_by_key(|(_, candidate)| (candidate.workflow_order, candidate.ready_order))
            .map(|choice| decision(choice, "workflow_arrival")),
        Policy::SegmentFifo => ready
            .min_by_key(|(_, candidate)| candidate.arrival_order())
            .map(|choice| decision(choice, "ready_order")),
        Policy::Edf => ready
            .min_by_key(|(_, candidate)| {
                (
                    candidate.deadline_ms.is_none(),
                    candidate.deadline_ms,
                    candidate.arrival_order(),
                )
            })
            .map(|choice| decision(choice, "earliest_deadline")),
        Policy::Dzh => {
            let aged = ready
                .clone()
                .filter(|(_, candidate)| {
                    candidate.deadline_ms.is_none()
                        && now_ms.saturating_sub(candidate.ready_since_ms)
                            >= MAX_NO_DEADLINE_WAIT_MS
                })
                .min_by_key(|(_, candidate)| candidate.arrival_order());
            if let Some(choice) = aged {
                return Some(decision(choice, "aged"));
            }

            let preferred = ready.clone().min_by_key(|(_, candidate)| {
                (
                    candidate.slack_ms(now_ms).unwrap_or(i128::MAX),
                    candidate.arrival_order(),
                )
            })?;
            if !preferred.1.continuation {
                if let Some(slack) = preferred.1.slack_ms(now_ms) {
                    let continuation = ready
                        .filter(|(_, candidate)| candidate.continuation)
                        .min_by_key(|(_, candidate)| candidate.arrival_order());
                    if let Some(choice) = continuation {
                        let finish_without_switch_ms =
                            choice.1.remaining_path_ms.max(choice.1.next_segment_ms);
                        if finish_without_switch_ms < choice.1.restore_cost_ms
                            && i128::from(finish_without_switch_ms) < slack
                        {
                            return Some(decision(choice, "avoid_restore_cost"));
                        }
                    }
                }
            }
            Some(decision(preferred, "critical_path_slack"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(order: u64, deadline_ms: Option<u64>, remaining_path_ms: u64) -> Candidate {
        Candidate {
            workflow_order: order,
            ready_order: order,
            ready_since_ms: 0,
            deadline_ms,
            remaining_path_ms,
            restore_cost_ms: 0,
            continuation: false,
            next_segment_ms: remaining_path_ms,
        }
    }

    #[test]
    fn fifo_controls_differ_only_by_queue_order() {
        assert_eq!(Policy::parse("fifo"), Some(Policy::Fifo));
        assert_eq!(Policy::parse("segment-fifo"), Some(Policy::SegmentFifo));
        assert_eq!(Policy::parse("unsupported"), None);
        let new_workflow = candidate(2, None, 25);
        let old_successor = Candidate {
            ready_order: 3,
            ..candidate(1, None, 30)
        };
        assert_eq!(
            select(Policy::Fifo, 0, &[old_successor, new_workflow])
                .unwrap()
                .index,
            0
        );
        assert_eq!(
            select(Policy::SegmentFifo, 0, &[old_successor, new_workflow])
                .unwrap()
                .index,
            1
        );
        assert!(select(Policy::Fifo, 0, &[]).is_none());
    }

    #[test]
    fn edf_and_dzh_both_take_the_urgent_request_when_switching_is_cheap() {
        let background = Candidate {
            continuation: true,
            ..candidate(1, None, 150)
        };
        let urgent = candidate(2, Some(200), 20);
        let pending = [background, urgent];
        for policy in [Policy::Edf, Policy::Dzh] {
            assert_eq!(select(policy, 0, &pending).unwrap().index, 1);
        }
    }

    #[test]
    fn slack_distinguishes_remaining_work_with_the_same_boundaries() {
        let pending = [candidate(1, Some(100), 10), candidate(2, Some(130), 90)];
        assert_eq!(select(Policy::Edf, 5, &pending).unwrap().index, 0);
        assert_eq!(select(Policy::Dzh, 5, &pending).unwrap().index, 1);
    }

    #[test]
    fn deferral_requires_actual_restoration_cost_and_enough_deadline_slack() {
        let background = Candidate {
            continuation: true,
            next_segment_ms: 28,
            restore_cost_ms: 30,
            ..candidate(1, None, 28)
        };
        let near_due = candidate(2, Some(70), 41);
        let pending = [background, near_due];
        let defer = select(Policy::Dzh, 0, &pending).unwrap();
        assert_eq!((defer.index, defer.reason), (0, "avoid_restore_cost"));
        assert_eq!(select(Policy::Dzh, 1, &pending).unwrap().index, 1);
        let cheap_background = Candidate {
            restore_cost_ms: 1,
            ..background
        };
        assert_eq!(
            select(Policy::Dzh, 0, &[cheap_background, near_due])
                .unwrap()
                .index,
            1
        );
    }

    #[test]
    fn no_deadline_aging_and_signed_slack_are_deterministic() {
        let waiting = candidate(1, None, 4);
        let urgent = candidate(2, Some(20), 15);
        let pending = [waiting, urgent];
        assert_eq!(
            select(Policy::Dzh, 25, &pending).unwrap().slack_ms,
            Some(-20)
        );
        let aged = select(Policy::Dzh, MAX_NO_DEADLINE_WAIT_MS, &pending).unwrap();
        assert_eq!((aged.index, aged.reason), (0, "aged"));
    }
}
