//! Gate 5.2-B deterministic graph localization prototype.
//!
//! Shadow-only pure evaluator. It ranks service candidates from typed evidence,
//! never treats timestamp proximity or shared trace/request membership as causality.

use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnosticEvent {
    pub id: u64,
    pub service: String,
    pub instance: Option<String>,
    pub timestamp_ms: i64,
    pub is_failure: bool,
    pub error_code: Option<String>,
    pub dependency: Option<String>,
    pub version: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvidenceEdge {
    /// Direction is explicitly parent -> child from parent_span_id/span_id.
    ParentChild { parent: u64, child: u64 },
    /// Direction inferred from structured/prose dependency mention (callee -> caller).
    InferredDependencyCall { parent: u64, child: u64 },
    /// Correlation-only links; intentionally do not establish cause.
    SameTrace { a: u64, b: u64 },
    SameRequest { a: u64, b: u64 },
    SameBusinessEntity { a: u64, b: u64 },
    SameMessage { a: u64, b: u64 },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Candidate {
    pub service: String,
    pub score: f64,
    pub direct_failures: usize,
    pub upstream_failure_links: usize,
    pub downstream_failure_links: usize,
    pub contrast_evidence: usize,
    pub healthy_peer_events: usize,
    pub reasons: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Diagnosis {
    pub abstained: bool,
    pub likely_initiator: Option<String>,
    pub candidates: Vec<Candidate>,
    pub note: &'static str,
}

const ABSTAIN_SCORE: f64 = 2.0;

/// Conservative deterministic ranking. Same-trace/request/entity/message edges
/// only establish context. Only explicit directed parent-child structure can
/// add upstream localization evidence; timestamps are corroborative.
pub fn rank(events: &[DiagnosticEvent], edges: &[EvidenceEdge]) -> Diagnosis {
    let by_id: BTreeMap<u64, &DiagnosticEvent> = events.iter().map(|e| (e.id, e)).collect();
    let mut scores: BTreeMap<String, Candidate> = BTreeMap::new();

    for event in events {
        let candidate = scores.entry(event.service.clone()).or_insert(Candidate {
            service: event.service.clone(), score: 0.0, direct_failures: 0,
            upstream_failure_links: 0, downstream_failure_links: 0,
            contrast_evidence: 0, healthy_peer_events: 0, reasons: Vec::new(),
        });
        if event.is_failure {
            candidate.direct_failures += 1;
            candidate.score += 1.0;
            candidate.reasons.push(format!("direct failure event {}", event.id));
            if event.error_code.is_some() || event.dependency.is_some() {
                candidate.score += 0.5;
                candidate.reasons.push(format!("failure {} has error/dependency detail", event.id));
            }
        } else {
            candidate.healthy_peer_events += 1;
        }
    }

    for edge in edges {
        let (parent, child, parent_bonus, child_penalty, is_inferred) = match edge {
            EvidenceEdge::ParentChild { parent, child } => (*parent, *child, 1.5, 0.75, false),
            EvidenceEdge::InferredDependencyCall { parent, child } => (*parent, *child, 1.0, 0.5, true),
            _ => continue,
        };
        let (Some(parent_event), Some(child_event)) = (by_id.get(&parent), by_id.get(&child)) else {
            continue;
        };
        if parent_event.service == child_event.service
            || !child_event.is_failure
            || (!is_inferred && parent_event.timestamp_ms > child_event.timestamp_ms)
        {
            continue;
        }
        if parent_event.is_failure {
            let parent_candidate = scores.get_mut(&parent_event.service).expect("candidate exists");
            parent_candidate.upstream_failure_links += 1;
            parent_candidate.score += parent_bonus;
            parent_candidate.reasons.push(if is_inferred {
                format!("failing dependency event {parent} precedes downstream failure {child}")
            } else {
                format!("failed parent event {parent} structurally precedes failed child event {child}")
            });
            let child_candidate = scores.get_mut(&child_event.service).expect("candidate exists");
            child_candidate.downstream_failure_links += 1;
            child_candidate.score -= child_penalty;
            child_candidate.reasons.push(format!("failure {child} has a failing dependency {parent}"));
        }
        // Time only corroborates structural / inferred dependency links.
        if !is_inferred && parent_event.timestamp_ms <= child_event.timestamp_ms && parent_event.is_failure {
            scores.get_mut(&parent_event.service).expect("candidate exists").score += 0.25;
        }
    }

    // Typed cohort contrast: failures isolated to a version or replica while
    // comparable healthy peers exist. This is stronger than raw failure volume.
    let mut failed_versions: BTreeMap<String, std::collections::BTreeSet<String>> = BTreeMap::new();
    let mut healthy_versions: BTreeMap<String, std::collections::BTreeSet<String>> = BTreeMap::new();
    let mut failed_instances: BTreeMap<(String, String), std::collections::BTreeSet<String>> = BTreeMap::new();
    let mut healthy_instances: BTreeMap<(String, String), std::collections::BTreeSet<String>> = BTreeMap::new();
    for event in events {
        if let Some(version) = event.version.as_ref() {
            if event.is_failure {
                failed_versions.entry(event.service.clone()).or_default().insert(version.clone());
                if let Some(instance) = event.instance.as_ref() {
                    failed_instances.entry((event.service.clone(), version.clone())).or_default().insert(instance.clone());
                }
            } else {
                healthy_versions.entry(event.service.clone()).or_default().insert(version.clone());
                if let Some(instance) = event.instance.as_ref() {
                    healthy_instances.entry((event.service.clone(), version.clone())).or_default().insert(instance.clone());
                }
            }
        }
    }
    for candidate in scores.values_mut() {
        let version_contrast = failed_versions.get(&candidate.service).is_some_and(|failed|
            healthy_versions.get(&candidate.service).is_some_and(|healthy|
                failed.iter().any(|fv| healthy.iter().any(|hv| fv != hv))));
        let instance_contrast = failed_instances.iter().any(|((service, version), failed)|
            service == &candidate.service && healthy_instances.get(&(service.clone(), version.clone()))
                .is_some_and(|healthy| failed.iter().any(|fi| healthy.iter().any(|hi| fi != hi))));
        if version_contrast || instance_contrast {
            candidate.contrast_evidence += 1;
            candidate.score += 1.5;
            candidate.reasons.push(if version_contrast {
                "failure isolated to version with healthy alternate-version peers".into()
            } else {
                "failure isolated to replica with healthy same-version peers".into()
            });
        }
    }

    // Healthy peer counts are retained as context, not a penalty that obscures a replica/version contrast.
    // metadata is present. It never removes candidates or proves root cause.
    let snapshot: Vec<(String, Option<String>, bool)> = events.iter()
        .map(|e| (e.service.clone(), e.version.clone(), e.is_failure)).collect();
    for candidate in scores.values_mut() {
        if let Some(version) = events.iter().find(|e| e.service == candidate.service).and_then(|e| e.version.as_ref()) {
            let successes = snapshot.iter().filter(|(service, v, failure)| service == &candidate.service && v.as_ref() == Some(version) && !failure).count();
            candidate.healthy_peer_events = successes;
            if successes > 0 {
                candidate.reasons.push(format!("{} healthy same-service/version control events", successes));
            }
        }
    }

    let mut candidates: Vec<Candidate> = scores.into_values().collect();
    candidates.sort_by(|a,b| b.score.total_cmp(&a.score).then_with(|| a.service.cmp(&b.service)));
    let top_is_eligible = candidates.first().is_some_and(|c| c.score >= ABSTAIN_SCORE
        && (c.upstream_failure_links > 0 || c.contrast_evidence > 0));
    let ambiguous_top = candidates.get(1).is_some_and(|second|
        candidates.first().is_some_and(|first| (first.score - second.score).abs() < 1e-9));
    let winner = if top_is_eligible && !ambiguous_top {
        candidates.first().map(|c| c.service.clone())
    } else {
        None
    };
    let abstained = winner.is_none();
    Diagnosis {
        abstained,
        likely_initiator: winner,
        candidates,
        note: if ambiguous_top {
            "Top candidates are tied; abstain instead of choosing by lexical order."
        } else if abstained {
            "Insufficient graph-supported evidence; abstain rather than infer cause from temporal or correlation-only links."
        } else {
            "Ranked hypothesis only; graph support does not prove causality."
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn e(id: u64, service: &str, ts: i64, failure: bool, version: Option<&str>) -> DiagnosticEvent {
        DiagnosticEvent { id, service: service.into(), instance: None, timestamp_ms: ts, is_failure: failure,
            error_code: failure.then(|| "E_FAIL".into()), dependency: None, version: version.map(str::to_string) }
    }

    #[test]
    fn explicit_failed_parent_ranks_upstream_over_downstream_symptom() {
        let events = vec![e(1,"tax",10,true,Some("v1")), e(2,"checkout",20,true,Some("v1"))];
        let d = rank(&events, &[EvidenceEdge::ParentChild { parent:1, child:2 }]);
        assert_eq!(d.likely_initiator.as_deref(), Some("tax"));
        assert!(!d.abstained);
        assert!(d.candidates[0].upstream_failure_links > 0);
        assert!(d.candidates.iter().find(|c| c.service=="checkout").unwrap().score < d.candidates[0].score);
    }

    #[test]
    fn tied_multiple_failure_services_abstain_instead_of_lexical_winner() {
        let events = vec![
            e(1,"identity",10,true,Some("v1")), e(2,"identity",11,true,Some("v1")),
            e(3,"payments",12,true,Some("v1")), e(4,"payments",13,true,Some("v1")),
        ];
        let d = rank(&events, &[]);
        assert!(d.abstained);
        assert_eq!(d.likely_initiator, None);
        assert_eq!(d.candidates[0].score, d.candidates[1].score);
    }

    #[test]
    fn inferred_dependency_call_localizes_untraced_dependency() {
        let pay = DiagnosticEvent {
            id: 1, service: "payment-adapter".into(), instance: None, timestamp_ms: 50,
            is_failure: true, error_code: None, dependency: None, version: None,
        };
        let chk = DiagnosticEvent {
            id: 2, service: "checkout-service".into(), instance: None, timestamp_ms: 40,
            is_failure: true, error_code: None, dependency: Some("payment-adapter".into()), version: None,
        };
        let d = rank(&[pay, chk], &[EvidenceEdge::InferredDependencyCall { parent: 1, child: 2 }]);
        assert!(!d.abstained);
        assert_eq!(d.likely_initiator.as_deref(), Some("payment-adapter"));
    }

    #[test]
    fn failure_volume_without_typed_causal_or_cohort_evidence_abstains() {
        let events = vec![
            e(1,"identity",10,true,Some("v1")), e(2,"identity",11,true,Some("v1")),
            e(3,"media",12,true,Some("v1")),
        ];
        let d = rank(&events, &[]);
        assert!(d.abstained);
    }

    #[test]
    fn version_regression_contrast_can_localize_service() {
        let mut old_ok=e(1,"orders",10,false,Some("4.7.2"));
        old_ok.instance=Some("old".into());
        let mut new_bad=e(2,"orders",20,true,Some("4.8.0"));
        new_bad.instance=Some("new".into());
        let d=rank(&[old_ok,new_bad],&[]);
        assert_eq!(d.likely_initiator.as_deref(),Some("orders"));
        assert_eq!(d.candidates[0].contrast_evidence,1);
    }

    #[test]
    fn failed_parent_after_child_does_not_create_upstream_causality() {
        let events=vec![e(1,"orders",30,true,Some("v1")),e(2,"payments",10,true,Some("v1"))];
        let d=rank(&events,&[EvidenceEdge::ParentChild{parent:1,child:2}]);
        assert!(d.abstained);
        assert_eq!(d.candidates.iter().find(|c|c.service=="orders").unwrap().upstream_failure_links,0);
    }

    #[test]
    fn same_trace_only_cannot_create_root_cause() {
        let events = vec![e(1,"tax",10,true,Some("v1")), e(2,"checkout",11,true,Some("v1"))];
        let d = rank(&events, &[EvidenceEdge::SameTrace { a:1, b:2 }]);
        assert!(d.abstained);
        assert_eq!(d.likely_initiator, None);
    }

    #[test]
    fn time_order_without_typed_edge_is_not_causal() {
        let events = vec![e(1,"tax",1,true,Some("v1")), e(2,"checkout",100,true,Some("v1"))];
        assert!(rank(&events, &[]).abstained);
    }

    #[test]
    fn healthy_controls_reduce_score_but_do_not_override_typed_evidence() {
        let events = vec![e(1,"tax",10,true,Some("v1")), e(2,"checkout",20,true,Some("v1")),
            e(3,"tax",30,false,Some("v1")), e(4,"tax",40,false,Some("v1"))];
        let d = rank(&events, &[EvidenceEdge::ParentChild { parent:1, child:2 }]);
        assert_eq!(d.likely_initiator.as_deref(), Some("tax"));
        assert_eq!(d.candidates[0].healthy_peer_events, 2);
    }

    #[test]
    fn unrelated_concurrent_failures_abstain() {
        let events = vec![e(1,"tax",10,true,Some("v1")), e(2,"billing",10,true,Some("v1"))];
        assert!(rank(&events, &[EvidenceEdge::SameRequest { a:1, b:2 }]).abstained);
    }

    #[test]
    fn unknown_or_missing_event_ids_are_ignored_in_edges() {
        let events = vec![e(1,"tax",10,true,Some("v1")), e(2,"checkout",20,true,Some("v1"))];
        let d = rank(&events, &[EvidenceEdge::ParentChild { parent:99, child:2 }]);
        assert!(d.abstained);
    }
}
