use serde_json::Value;

use super::model::CanonicalEvent;

#[derive(Debug, Clone, Default)]
pub struct SemanticAnalysis {
    pub inferred_failure: bool,
    pub inferred_retry: bool,
    pub category: Option<&'static str>,
    pub signature: Option<String>,
    pub innermost_clause: Option<String>,
    pub inferred_dependency: Option<String>,
    pub matched_evidence: Vec<String>,
    pub confidence: f64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProseCorrelationHints {
    pub trace_id: Option<String>,
    pub request_id: Option<String>,
    pub business_entity_id: Option<String>,
}

struct RuleSpec {
    pattern: &'static str,
    signature: &'static str,
    category: &'static str,
    confidence: f64,
}

const RULES: &[RuleSpec] = &[
    // Auth / Identity
    RuleSpec { pattern: "jwt", signature: "JWT_ERROR", category: "authentication_or_identity_configuration", confidence: 0.78 },
    RuleSpec { pattern: "oidc", signature: "OIDC_ERROR", category: "authentication_or_identity_configuration", confidence: 0.78 },
    RuleSpec { pattern: "invalid signature", signature: "INVALID_SIGNATURE", category: "authentication_or_identity_configuration", confidence: 0.78 },
    RuleSpec { pattern: "token expired", signature: "TOKEN_EXPIRED", category: "authentication_or_identity_configuration", confidence: 0.76 },
    RuleSpec { pattern: "unauthorized", signature: "UNAUTHORIZED", category: "authentication_or_identity_configuration", confidence: 0.74 },
    RuleSpec { pattern: "permission denied", signature: "PERMISSION_DENIED", category: "authentication_or_identity_configuration", confidence: 0.76 },
    // Config / TLS / Secrets
    RuleSpec { pattern: "x509", signature: "TLS_X509_ERROR", category: "configuration", confidence: 0.78 },
    RuleSpec { pattern: "certificate verify failed", signature: "TLS_CERT_FAILED", category: "configuration", confidence: 0.78 },
    RuleSpec { pattern: "certificate expired", signature: "TLS_CERT_EXPIRED", category: "configuration", confidence: 0.78 },
    RuleSpec { pattern: "missing env", signature: "MISSING_CONFIG", category: "configuration", confidence: 0.74 },
    RuleSpec { pattern: "invalid configuration", signature: "INVALID_CONFIG", category: "configuration", confidence: 0.74 },
    // Database / Concurrency
    RuleSpec { pattern: "40p01", signature: "SQLSTATE_40P01", category: "database_or_concurrency", confidence: 0.80 },
    RuleSpec { pattern: "deadlock", signature: "DB_DEADLOCK", category: "database_or_concurrency", confidence: 0.78 },
    RuleSpec { pattern: "lock wait timeout", signature: "LOCK_WAIT_TIMEOUT", category: "database_or_concurrency", confidence: 0.78 },
    RuleSpec { pattern: "too many clients", signature: "PG_TOO_MANY_CLIENTS", category: "database_or_concurrency", confidence: 0.78 },
    RuleSpec { pattern: "connection pool exhausted", signature: "POOL_EXHAUSTED", category: "database_or_concurrency", confidence: 0.78 },
    RuleSpec { pattern: "conn pool exhausted", signature: "POOL_EXHAUSTED", category: "database_or_concurrency", confidence: 0.78 },
    RuleSpec { pattern: "pool timeout", signature: "POOL_TIMEOUT", category: "database_or_concurrency", confidence: 0.76 },
    RuleSpec { pattern: "sqlstate", signature: "SQLSTATE_ERROR", category: "database_or_concurrency", confidence: 0.74 },
    // Resource exhaustion
    RuleSpec { pattern: "outofmemoryerror", signature: "JAVA_OOM", category: "resource_exhaustion", confidence: 0.80 },
    RuleSpec { pattern: "oomkilled", signature: "OOM_KILLED", category: "resource_exhaustion", confidence: 0.80 },
    RuleSpec { pattern: "cannot allocate memory", signature: "ENOMEM", category: "resource_exhaustion", confidence: 0.78 },
    RuleSpec { pattern: "no space left on device", signature: "DISK_FULL", category: "resource_exhaustion", confidence: 0.80 },
    RuleSpec { pattern: "too many open files", signature: "EMFILE", category: "resource_exhaustion", confidence: 0.78 },
    // External dependency / network
    RuleSpec { pattern: "sockettimeoutexception", signature: "SocketTimeoutException", category: "external_dependency_or_network", confidence: 0.78 },
    RuleSpec { pattern: "context deadline exceeded", signature: "CONTEXT_DEADLINE_EXCEEDED", category: "external_dependency_or_network", confidence: 0.76 },
    RuleSpec { pattern: "connection refused", signature: "ECONNREFUSED", category: "external_dependency_or_network", confidence: 0.78 },
    RuleSpec { pattern: "econnrefused", signature: "ECONNREFUSED", category: "external_dependency_or_network", confidence: 0.78 },
    RuleSpec { pattern: "connection reset by peer", signature: "ECONNRESET", category: "external_dependency_or_network", confidence: 0.76 },
    RuleSpec { pattern: "eai_again", signature: "DNS_EAI_AGAIN", category: "external_dependency_or_network", confidence: 0.76 },
    RuleSpec { pattern: "no such host", signature: "DNS_NXDOMAIN", category: "external_dependency_or_network", confidence: 0.76 },
    RuleSpec { pattern: "i/o timeout", signature: "IO_TIMEOUT", category: "external_dependency_or_network", confidence: 0.76 },
    RuleSpec { pattern: "timed out", signature: "TIMED_OUT", category: "external_dependency_or_network", confidence: 0.72 },
    RuleSpec { pattern: "timeout waiting", signature: "TIMEOUT_WAITING", category: "external_dependency_or_network", confidence: 0.74 },
    RuleSpec { pattern: "upstream closed", signature: "UPSTREAM_CLOSED", category: "external_dependency_or_network", confidence: 0.74 },
    RuleSpec { pattern: "502 bad gateway", signature: "HTTP_502", category: "external_dependency_or_network", confidence: 0.74 },
    RuleSpec { pattern: "504 gateway", signature: "HTTP_504", category: "external_dependency_or_network", confidence: 0.74 },
    RuleSpec { pattern: "rate limit", signature: "RATE_LIMIT", category: "external_dependency_or_network", confidence: 0.74 },
    // Schema / Contract
    RuleSpec { pattern: "nil pointer dereference", signature: "NIL_POINTER", category: "application_failure", confidence: 0.76 },
    RuleSpec { pattern: "nullpointerexception", signature: "NullPointerException", category: "application_failure", confidence: 0.76 },
    RuleSpec { pattern: "unhandledpromiserejection", signature: "UnhandledPromiseRejection", category: "application_failure", confidence: 0.74 },
    RuleSpec { pattern: "failed to deserialize", signature: "DESERIALIZE_ERROR", category: "data_or_schema_contract", confidence: 0.76 },
    RuleSpec { pattern: "jsonparseexception", signature: "JsonParseException", category: "data_or_schema_contract", confidence: 0.76 },
    RuleSpec { pattern: "schema mismatch", signature: "SCHEMA_MISMATCH", category: "data_or_schema_contract", confidence: 0.78 },
    // Async / Idempotency & Invariants
    RuleSpec { pattern: "idempotency conflict", signature: "IDEMPOTENCY_CONFLICT", category: "async_delivery_or_idempotency", confidence: 0.78 },
    RuleSpec { pattern: "duplicate delivery", signature: "DUPLICATE_DELIVERY", category: "async_delivery_or_idempotency", confidence: 0.76 },
    RuleSpec { pattern: "invariant", signature: "INVARIANT_VIOLATION", category: "business_logic_or_consistency", confidence: 0.76 },
];

const SILENT_FAIL_MARKERS: &[&str] = &[
    "failed to ",
    "panic:",
    "panicked at",
    "unhandled exception",
    "unhandled rejection",
    "traceback (most recent call last)",
    "fatal error",
    "aborted",
    "exception in thread",
];

const NEGATION_GUARDS: &[&str] = &[
    "no error",
    "0 error",
    "0 failed",
    "without error",
    "no timeout",
    "recovered",
    "succeeded after",
    "passed cleanly",
    "completed cleanly",
    "initialized",
    "configured timeout",
    "timeout=",
    "retry=0",
    "retry_count=0",
    "0 retries",
];

fn window_has_guard(lower: &str, match_start: usize, match_end: usize) -> bool {
    let mut left = match_start.saturating_sub(28);
    while left > 0 && !lower.is_char_boundary(left) {
        left -= 1;
    }
    let mut right = (match_end + 24).min(lower.len());
    while right < lower.len() && !lower.is_char_boundary(right) {
        right += 1;
    }
    let slice = &lower[left..right];
    NEGATION_GUARDS.iter().any(|guard| slice.contains(guard))
}

fn find_unguarded(lower: &str, pat: &str) -> bool {
    let mut offset = 0usize;
    while let Some(rel) = lower[offset..].find(pat) {
        let start = offset + rel;
        let end = start + pat.len();
        if !window_has_guard(lower, start, end) {
            return true;
        }
        offset = end;
    }
    false
}

/// Extracts the innermost cause line from Java `Caused by:`, Python chained
/// tracebacks, Rust panics, or Go wrapped `err1: err2: root` error chains.
pub fn extract_innermost_clause(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    for marker in [
        "caused by:",
        "direct cause of the following exception:",
        "panicked at",
        "wrapped error:",
    ] {
        if let Some(pos) = lower.rfind(marker) {
            let tail = text[pos + marker.len()..].trim();
            let first_line = tail.lines().next().unwrap_or(tail).trim();
            if !first_line.is_empty() {
                return Some(first_line.chars().take(240).collect());
            }
        }
    }

    // Go-style wrapped error chains like "checkout: payment client: dial tcp ...: connection refused"
    let first_line = text.lines().next().unwrap_or(text).trim();
    if first_line.matches(": ").count() >= 3 && first_line.len() <= 400 {
        if let Some((_, last_seg)) = first_line.rsplit_once(": ") {
            let cleaned = last_seg.trim();
            if cleaned.len() >= 6 {
                return Some(cleaned.chars().take(240).collect());
            }
        }
    }
    None
}

fn is_valid_host_token(tok: &str) -> bool {
    !tok.is_empty()
        && tok.len() <= 80
        && tok.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.')
        && tok.chars().any(|c| c.is_ascii_alphabetic())
        && !matches!(tok, "localhost" | "127.0.0.1")
}

/// Extracts downstream service / host mentions from URLs or `dial tcp host:port` prose.
pub fn infer_dependency_from_text(text: &str) -> Option<String> {
    let lower = text.to_ascii_lowercase();
    for scheme in ["https://", "http://"] {
        if let Some(idx) = lower.find(scheme) {
            let rest = &lower[idx + scheme.len()..];
            let host_port = rest.split(['/', '?', '#', ' ', '"', '\'', ')']).next().unwrap_or("");
            let host = host_port.split(':').next().unwrap_or("");
            if is_valid_host_token(host) {
                return Some(host.to_string());
            }
        }
    }
    if let Some(idx) = lower.find("dial tcp ") {
        let rest = &lower[idx + "dial tcp ".len()..];
        let host_port = rest.split([' ', '/', ')', '"']).next().unwrap_or("");
        let host = host_port.split(':').next().unwrap_or("");
        if is_valid_host_token(host) {
            return Some(host.to_string());
        }
    }
    for prep in ["waiting for ", "waiting on ", "calling upstream ", "calling service "] {
        if let Some(idx) = lower.find(prep) {
            let rest = &lower[idx + prep.len()..];
            let candidate = rest
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
                .next()
                .unwrap_or("");
            if candidate.len() >= 4 && (candidate.contains('-') || candidate.contains('_')) {
                return Some(candidate.to_string());
            }
        }
    }
    None
}

pub fn contains_genuine_retry(attrs: &Value, message: Option<&str>) -> bool {
    fn check_attr(val: &Value) -> bool {
        match val {
            Value::Object(map) => map.iter().any(|(k, v)| {
                let kl = k.to_ascii_lowercase();
                if kl.contains("retry") || kl == "attempt" || kl == "delivery_attempt" {
                    match v {
                        Value::Number(n) => return n.as_f64().is_some_and(|x| x > 0.0),
                        Value::String(s) => {
                            if let Ok(n) = s.trim().parse::<f64>() {
                                return n > 0.0;
                            }
                            return !s.eq_ignore_ascii_case("false") && !s.trim().is_empty();
                        }
                        Value::Bool(b) => return *b,
                        _ => {}
                    }
                }
                check_attr(v)
            }),
            Value::Array(items) => items.iter().any(check_attr),
            _ => false,
        }
    }
    if check_attr(attrs) {
        return true;
    }
    if let Some(msg) = message {
        let lower = msg.to_ascii_lowercase();
        for pat in ["retrying", "retry exhausted", "retries exhausted", "retry attempt"] {
            if find_unguarded(&lower, pat) {
                return true;
            }
        }
        if find_unguarded(&lower, "retry") && !lower.contains("retry policy") {
            return true;
        }
    }
    false
}

/// Analyzes unstructured log message/error context in pure Rust (~0.01ms/event).
pub fn analyze_text_fields(
    error_code: Option<&str>,
    error_kind: Option<&str>,
    error_message: Option<&str>,
    message: Option<&str>,
    dependency_name: Option<&str>,
    attributes: &Value,
) -> SemanticAnalysis {
    let mut out = SemanticAnalysis::default();
    let combined_raw = [error_code, error_kind, error_message, message]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" | ");
    if combined_raw.trim().is_empty() {
        return out;
    }

    out.innermost_clause = error_message
        .or(message)
        .and_then(extract_innermost_clause);
    out.inferred_dependency = dependency_name
        .map(str::to_string)
        .or_else(|| infer_dependency_from_text(&combined_raw));
    out.inferred_retry = contains_genuine_retry(attributes, message.or(error_message));

    // Scan innermost clause first so nested upstream causes outrank outer caller wrappers.
    let target_text = out.innermost_clause.as_deref().unwrap_or(&combined_raw);
    let lower_target = target_text.to_ascii_lowercase();
    let lower_full = combined_raw.to_ascii_lowercase();

    let mut best_conf = 0.0f64;
    for rule in RULES {
        let hit = find_unguarded(&lower_target, rule.pattern)
            || (out.innermost_clause.is_some() && find_unguarded(&lower_full, rule.pattern));
        if hit {
            out.inferred_failure = true;
            out.matched_evidence.push(rule.signature.to_string());
            if rule.confidence > best_conf {
                best_conf = rule.confidence;
                out.category = Some(rule.category);
                out.signature = Some(rule.signature.to_string());
            }
        }
    }

    if out.matched_evidence.is_empty() {
        for pat in SILENT_FAIL_MARKERS {
            if find_unguarded(&lower_full, pat) {
                out.inferred_failure = true;
                out.matched_evidence.push((*pat).trim().to_string());
                if out.category.is_none() {
                    out.category = Some("application_failure");
                    best_conf = 0.58;
                }
            }
        }
    }

    // If severity wasn't explicit, downgrade confidence slightly vs structured codes.
    out.confidence = if error_code.is_some() {
        best_conf.max(0.74)
    } else if best_conf > 0.0 {
        (best_conf - 0.04).max(0.54)
    } else {
        0.0
    };
    out
}

pub fn analyze_event(event: &CanonicalEvent) -> SemanticAnalysis {
    analyze_text_fields(
        event.error_code.as_deref(),
        event.error_kind.as_deref(),
        event.error_message.as_deref(),
        event.message.as_deref(),
        event.dependency_name.as_deref(),
        &event.attributes,
    )
}

fn clean_token(s: &str) -> String {
    s.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
        .to_string()
}

/// Extracts unambiguous embedded correlation tokens from messy prose logs ONLY as
/// secondary fallback when structured trace/request/entity fields are absent.
pub fn extract_correlation_hints(text: &str) -> ProseCorrelationHints {
    let mut hints = ProseCorrelationHints::default();
    let tokens: Vec<&str> = text.split_whitespace().collect();
    for (i, raw_tok) in tokens.iter().enumerate() {
        let tok = clean_token(raw_tok);
        let lower = tok.to_ascii_lowercase();
        if hints.trace_id.is_none()
            && !lower.starts_with("sys_")
            && ((tok.len() == 32 && tok.chars().all(|c| c.is_ascii_hexdigit()))
                || (lower.starts_with("tr-") && tok.len() >= 10)
                || (lower.starts_with("trace-") && tok.len() >= 10))
        {
            hints.trace_id = Some(tok.clone());
        }
        if hints.request_id.is_none()
            && ((lower.starts_with("req-") || lower.starts_with("req_")) && tok.len() >= 7)
        {
            hints.request_id = Some(tok.clone());
        }
        if hints.business_entity_id.is_none() {
            if (lower.starts_with("ord-") || lower.starts_with("ord_")) && tok.len() >= 7 {
                hints.business_entity_id = Some(tok.clone());
            } else if matches!(lower.as_str(), "order" | "payment" | "invoice") {
                if let Some(next_raw) = tokens.get(i + 1) {
                    let next_clean = next_raw.trim_start_matches('#');
                    let id_tok = clean_token(next_clean);
                    if id_tok.len() >= 4 && id_tok.chars().any(|c| c.is_ascii_digit()) {
                        hints.business_entity_id = Some(format!("{lower}-{id_tok}"));
                    }
                }
            }
        }
    }
    hints
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn java_caused_by_extracts_innermost_root_exception() {
        let trace = "com.acme.CheckoutException: order failed\n\tat Checkout.run(Checkout.java:42)\nCaused by: java.net.SocketTimeoutException: connect timed out\n\tat Net.dial(Net.java:19)";
        let res = analyze_text_fields(None, None, None, Some(trace), None, &json!({}));
        assert!(res.inferred_failure);
        assert_eq!(res.category, Some("external_dependency_or_network"));
        assert_eq!(res.signature.as_deref(), Some("SocketTimeoutException"));
        assert!(res.innermost_clause.as_deref().unwrap().contains("SocketTimeoutException"));
    }

    #[test]
    fn immature_go_println_extracts_dependency_order_and_failure() {
        let line = r#"Post "http://payment-adapter:8084/charge": dial tcp payment-adapter:8084: connect: connection refused for order #8821"#;
        let res = analyze_text_fields(None, None, None, Some(line), None, &json!({}));
        assert!(res.inferred_failure);
        assert_eq!(res.category, Some("external_dependency_or_network"));
        assert_eq!(res.signature.as_deref(), Some("ECONNREFUSED"));
        assert_eq!(res.inferred_dependency.as_deref(), Some("payment-adapter"));

        let hints = extract_correlation_hints(line);
        assert_eq!(hints.business_entity_id.as_deref(), Some("order-8821"));
    }

    #[test]
    fn negation_and_healthy_recovery_wording_do_not_trigger_false_positives() {
        for benign in [
            "0 failed checks, upstream healthy",
            "retry succeeded after transient blip",
            "retry=0 initialized client timeout=3000ms without error",
        ] {
            let res = analyze_text_fields(None, None, None, Some(benign), None, &json!({"retry_count": 0}));
            assert!(!res.inferred_failure, "false failure on benign line: {benign}");
            assert!(!res.inferred_retry, "false retry on benign line: {benign}");
        }
    }
}
