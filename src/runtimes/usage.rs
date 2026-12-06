//! Extract only reviewed outer protocol fields, never model text or tool output.
use super::cli::CliKind;
use crate::observations::{Basis, Cost, Kind, Measurement, Scope, Tokens, Usage, public_label};
use serde_json::{Value, value::RawValue};
use std::collections::HashMap;

// Keep the exact decimal lexeme without changing the shared JSON number visitor.
fn amount(bytes: &[u8], path: &[&str]) -> Option<Cost> {
    let mut raw = bytes;
    for key in path {
        let fields: HashMap<String, &RawValue> = serde_json::from_slice(raw).ok()?;
        raw = fields.get(*key)?.get().as_bytes();
    }
    let s = std::str::from_utf8(raw).ok()?;
    if s.len() > 64
        || !s.starts_with(|c: char| c.is_ascii_digit())
        || !s.parse::<f64>().ok()?.is_finite()
    {
        return None;
    }
    Some(Cost {
        amount: s.into(),
        currency: "USD".into(),
        basis: Basis::Unknown,
    })
}
fn item(source: &str, scope: Scope, kind: Kind, t: Tokens, cost: Option<Cost>) -> Measurement {
    let present = [
        t.input,
        t.output,
        t.cache_read,
        t.cache_write,
        t.reasoning,
        t.total,
    ]
    .iter()
    .any(Option::is_some);
    Measurement {
        source: source.into(),
        scope,
        kind,
        model: None,
        tokens: present.then_some(t),
        cost,
        credits: None,
        zero_origin: None,
    }
}
fn record(u: &mut Usage, m: Measurement) {
    if m.tokens.is_some() || m.cost.is_some() {
        u.record(m, false)
    } else {
        u.omit()
    }
}
fn tokens(v: &Value, fields: [&str; 5], u: &mut Usage) -> Tokens {
    let [input, output, cache_read, cache_write, reasoning] = fields.map(|key| {
        let value = v.pointer(key)?;
        let n = value.as_u64();
        if n.is_none() {
            u.omit();
        }
        n
    });
    Tokens {
        input,
        output,
        cache_read,
        cache_write,
        reasoning,
        ..Default::default()
    }
}
fn claude(bytes: &[u8], id: &str, u: &mut Usage) {
    let Ok(v) = crate::validation::parse_unique_json(bytes) else {
        return;
    };
    if v["type"] != "result" || v["session_id"] != id {
        return;
    }
    if v.get("usage").is_some() || v.get("total_cost_usd").is_some() {
        let t = tokens(
            &v["usage"],
            [
                "/input_tokens",
                "/output_tokens",
                "/cache_read_input_tokens",
                "/cache_creation_input_tokens",
                "/reasoning_tokens",
            ],
            u,
        );
        let cost = v
            .get("total_cost_usd")
            .and_then(|_| amount(bytes, &["total_cost_usd"]));
        if cost.is_none() && v.get("total_cost_usd").is_some() {
            u.omit();
        }
        record(
            u,
            item("claude.result", Scope::Unknown, Kind::Total, t, cost),
        );
    }
    if let Some(models) = v.get("modelUsage") {
        let Some(models) = models.as_object() else {
            u.omit();
            return;
        };
        for (name, model) in models.iter().take(16) {
            if public_label(name).is_none() {
                u.omit();
                continue;
            }
            let t = tokens(
                model,
                [
                    "/inputTokens",
                    "/outputTokens",
                    "/cacheReadInputTokens",
                    "/cacheCreationInputTokens",
                    "/reasoningTokens",
                ],
                u,
            );
            let cost = model
                .get("costUSD")
                .and_then(|_| amount(bytes, &["modelUsage", name, "costUSD"]));
            if cost.is_none() && model.get("costUSD").is_some() {
                u.omit();
            }
            let mut m = item(
                "claude.result.modelUsage",
                Scope::Unknown,
                Kind::Total,
                t,
                cost,
            );
            m.model = Some(name.clone());
            record(u, m);
        }
        if models.len() > 16 {
            u.omit();
        }
    }
}
fn codex(v: &Value, u: &mut Usage) {
    let Some(v) = v.get("usage") else { return };
    let mut t = tokens(
        v,
        [
            "/input_tokens",
            "/output_tokens",
            "/cached_input_tokens",
            "/cache_write_input_tokens",
            "/reasoning_output_tokens",
        ],
        u,
    );
    t.input_basis = Some("includes_cache_read".into());
    let zero = [t.input, t.output, t.cache_read, t.cache_write, t.reasoning]
        .into_iter()
        .flatten()
        .all(|n| n == 0);
    let mut m = item(
        "codex.turn.completed.usage",
        Scope::Session,
        Kind::Cumulative,
        t,
        None,
    );
    if zero {
        m.zero_origin = Some("unknown".into());
    }
    record(u, m);
}
fn step(v: &Value, line: &[u8], u: &mut Usage) -> Measurement {
    let mut t = tokens(
        &v["part"]["tokens"],
        [
            "/input",
            "/output",
            "/cache/read",
            "/cache/write",
            "/reasoning",
        ],
        u,
    );
    t.input_basis = Some("non_cached".into());
    t.output_basis = Some("visible".into());
    let zero = [t.input, t.output, t.cache_read, t.cache_write, t.reasoning].contains(&Some(0));
    let cost = v["part"]
        .get("cost")
        .and_then(|_| amount(line, &["part", "cost"]));
    if cost.is_none() && v["part"].get("cost").is_some() {
        u.omit();
    }
    let mut m = item(
        "opencode.step_finish.part",
        Scope::Step,
        Kind::Subtotal,
        t,
        cost,
    );
    if zero
        || m.cost
            .as_ref()
            .is_some_and(|c| c.amount.parse::<f64>() == Ok(0.0))
    {
        m.zero_origin = Some("unknown".into());
    }
    m
}

/// Recognize the output protocol, not a version label or a flag embedded in a prompt.
/// Unrecognized argument shapes remain executable but cannot establish usage semantics.
pub(super) fn reviewed_mode(
    kind: CliKind,
    args: &[std::ffi::OsString],
    resume: bool,
    native: bool,
) -> bool {
    let Some(args) = args.iter().map(|a| a.to_str()).collect::<Option<Vec<_>>>() else {
        return false;
    };
    let mut args = args.as_slice();
    if native {
        let [prefix @ .., "--json-schema", _] = args else {
            return false;
        };
        if kind != CliKind::Claude {
            return false;
        }
        args = prefix;
    }
    if let [prefix @ .., "--model", name] = args
        && !name.starts_with('-')
        && !name.is_empty()
    {
        args = prefix;
    }
    match kind {
        CliKind::Codex => {
            while let ["--no-daemon", tail @ ..]
            | [
                "--ask-for-approval" | "--sandbox" | "--disable",
                _,
                tail @ ..,
            ] = args
            {
                args = tail;
            }
            matches!(
                (resume, args),
                (
                    false,
                    [
                        "exec",
                        "--ignore-user-config",
                        "--skip-git-repo-check",
                        "--json",
                        "-"
                    ]
                ) | (
                    true,
                    [
                        "exec",
                        "resume",
                        "--ignore-user-config",
                        "--skip-git-repo-check",
                        "--json",
                        _,
                        "-"
                    ]
                )
            )
        }
        CliKind::Claude => {
            let ["-p" | "--print", "--output-format", "json", tail @ ..] = args else {
                return false;
            };
            args = tail;
            while let [
                "--safe-mode" | "--restricted" | "--strict-mcp-config",
                tail @ ..,
            ]
            | [
                "--tools" | "--permission-mode" | "--permission-prompts",
                _,
                tail @ ..,
            ] = args
            {
                args = tail;
            }
            matches!(
                (resume, args),
                (false, ["--session-id", _]) | (true, ["--resume", _])
            )
        }
        CliKind::OpenCode => matches!(
            args,
            ["run", "--format", "json", "--standalone", "--session", _]
        ),
    }
}

pub(super) fn collect(kind: CliKind, version: &str, bytes: &[u8], id: &str) -> Usage {
    let mut u = Usage::unavailable();
    match (kind, version) {
        (CliKind::Claude, "2.1.286 (Claude Code)" | "2.1.339 (Claude Code)") => {
            claude(bytes, id, &mut u);
            return u;
        }
        (CliKind::Codex, "codex-cli 0.159.3" | "codex-cli 0.177.3")
        | (CliKind::OpenCode, "opencode v2.2.0") => {}
        _ => return u,
    }
    let mut steps = std::collections::BTreeMap::<(String, String), Option<Measurement>>::new();
    let mut thread = false;
    let mut started = false;
    let mut completed = false;
    for line in bytes
        .split(|b| *b == b'\n')
        .filter(|l| !l.iter().all(u8::is_ascii_whitespace))
    {
        let Ok(v) = crate::validation::parse_unique_json(line) else {
            u.omit();
            break;
        };
        let ty = v["type"].as_str().unwrap_or_default();
        if kind == CliKind::Codex {
            match ty {
                "thread.started" if !thread && v["thread_id"] == id => thread = true,
                "turn.started" if thread && !started => started = true,
                "turn.completed" if started && !completed => {
                    codex(&v, &mut u);
                    completed = true;
                }
                "item.started" | "item.completed" | "item.updated" if started && !completed => {}
                _ => return Usage::unavailable(),
            }
            continue;
        }
        if ty == "error" {
            break;
        }
        if v["sessionID"] != id || v["part"]["sessionID"] != id {
            return Usage::unavailable();
        }
        match ty {
            "step_finish" => {}
            "text" | "step_start" | "reasoning" | "tool_use" => continue,
            _ => {
                u.omit();
                break;
            }
        }
        let Some(key) = v["part"]["messageID"]
            .as_str()
            .and_then(public_label)
            .zip(v["part"]["id"].as_str().and_then(public_label))
        else {
            u.omit();
            continue;
        };
        let key = (key.0.to_owned(), key.1.to_owned());
        let m = step(&v, line, &mut u);
        if let Some(old) = steps.get_mut(&key) {
            if old.as_ref() != Some(&m) {
                *old = None;
                u.omit();
            }
        } else if steps.len() < 1024 {
            steps.insert(key, Some(m));
        } else {
            u.omit();
            return u;
        }
    }
    // Aggregate only positive, non-overlapping step counters. Zero may be a CLI default.
    let mut sums = Tokens::default();
    let mut count = 0;
    for m in steps.into_values().flatten() {
        if let Some(t) = &m.tokens {
            count += 1;
            for (sum, n) in [
                (&mut sums.input, t.input),
                (&mut sums.output, t.output),
                (&mut sums.cache_read, t.cache_read),
                (&mut sums.cache_write, t.cache_write),
                (&mut sums.reasoning, t.reasoning),
            ] {
                if let Some(n) = n.filter(|v| *v != 0) {
                    let Some(next) = sum.unwrap_or(0).checked_add(n) else {
                        u.omit();
                        return u;
                    };
                    *sum = Some(next);
                }
            }
        }
        record(&mut u, m);
    }
    if count > 1 && !u.omitted && sums != Tokens::default() {
        sums.input_basis = Some("non_cached".into());
        sums.output_basis = Some("visible".into());
        record(
            &mut u,
            item(
                "opencode.observed_steps",
                Scope::Invocation,
                Kind::Subtotal,
                sums,
                None,
            ),
        );
    }
    u
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::observations::Status;
    use serde_json::json;
    #[test]
    fn snapshots_are_not_invocation_deltas() {
        for count in [100, 160, 0] {
            let data = format!(
                "{}\n{}\n{}",
                json!({"type":"thread.started","thread_id":"one"}),
                json!({"type":"turn.started"}),
                json!({"type":"turn.completed","usage":{"input_tokens":count,"output_tokens":0}})
            );
            let u = collect(CliKind::Codex, "codex-cli 0.159.3", data.as_bytes(), "one");
            assert_eq!(u.status, Status::Partial);
            assert!(u.invocation.is_none());
            assert_eq!(u.observations[0].zero_origin.is_some(), count == 0);
            assert_eq!(
                u.observations[0].tokens.as_ref().unwrap().input,
                Some(count)
            );
        }
    }
    #[test]
    fn codex_177_reports_the_last_thread_total_not_a_resume_delta() {
        let get = |id: &str, usage: Value| {
            let data = format!(
                "{}\n{}\n{}",
                json!({"type":"thread.started","thread_id":"one"}),
                json!({"type":"turn.started"}),
                json!({"type":"turn.completed","usage":usage})
            );
            collect(CliKind::Codex, "codex-cli 0.177.3", data.as_bytes(), id)
        };
        for input in [0, 100, 160] {
            let usage = json!({"input_tokens":input,"cached_input_tokens":input/2,"cache_write_input_tokens":input/10,"output_tokens":input/4,"reasoning_output_tokens":input/5});
            assert_eq!(get("other", usage.clone()).status, Status::Unavailable);
            let u = get("one", usage);
            assert_eq!(u.status, Status::Partial);
            assert!(u.invocation.is_none());
            let m = &u.observations[0];
            assert_eq!((m.scope, m.kind), (Scope::Session, Kind::Cumulative));
            assert_eq!(m.zero_origin.is_some(), input == 0);
            let t = m.tokens.as_ref().unwrap();
            assert_eq!(t.input_basis.as_deref(), Some("includes_cache_read"));
            assert_eq!(
                (t.input, t.output, t.total),
                (Some(input), Some(input / 4), None)
            );
            assert_eq!(
                (t.cache_read, t.cache_write, t.reasoning),
                (Some(input / 2), Some(input / 10), Some(input / 5))
            );
        }
    }

    #[test]
    fn claude_envelope_only() {
        let data=br#"{"type":"result","session_id":"one","structured_output":{"usage":{"input_tokens":100}},"total_cost_usd":0.0300000000000000000001,"modelUsage":{"m":{"costUSD":0.01},"n":{"costUSD":0.02}}}"#;
        let u = collect(CliKind::Claude, "2.1.339 (Claude Code)", data, "one");
        assert!(u.invocation.is_none());
        assert_eq!(u.observations.len(), 3);
        assert!(u.observations[0].tokens.is_none());
        assert_eq!(
            u.observations[0].cost.as_ref().unwrap().amount,
            "0.0300000000000000000001"
        );
        for (version, id) in [("new", "one"), ("2.1.286 (Claude Code)", "two")] {
            assert_eq!(
                collect(CliKind::Claude, version, data, id).status,
                Status::Unavailable
            );
        }
    }
    #[test]
    fn steps_deduplicate_and_reject_conflicts() {
        let step = |id: &str, n: u64| {
            json!({"type":"step_finish","sessionID":"one","part":{"sessionID":"one","id":id,"messageID":"msg","tokens":{"input":n}}}).to_string()
        };
        let get = |n| {
            collect(
                CliKind::OpenCode,
                "opencode v2.2.0",
                [step("a", 3), step("a", n), step("b", 4)]
                    .join("\n")
                    .as_bytes(),
                "one",
            )
        };
        let u = get(3);
        assert_eq!(u.observations.len(), 3);
        assert!(u.invocation.is_none());
        assert_eq!(u.observations[2].tokens.as_ref().unwrap().input, Some(7));
        let u = get(2);
        assert!(u.omitted);
        assert_eq!(u.observations.len(), 1);
        let u = collect(
            CliKind::OpenCode,
            "opencode v2.2.0",
            format!("{}\n{{", step("a", 2)).as_bytes(),
            "one",
        );
        assert!(u.omitted);
        assert_eq!(u.observations.len(), 1);
    }
    #[test]
    fn invalid_optional_metrics_are_omitted() {
        let data=br#"{"type":"result","session_id":"one","usage":{"input_tokens":-1,"output_tokens":2.5,"cache_read_input_tokens":18446744073709551616},"total_cost_usd":-1}"#;
        let u = collect(CliKind::Claude, "2.1.286 (Claude Code)", data, "one");
        assert!(u.omitted);
        assert!(u.observations.is_empty());
        let mut credits = item(
            "test.credits",
            Scope::Invocation,
            Kind::Total,
            Tokens::default(),
            None,
        );
        credits.credits = Some(0);
        let mut u = Usage::unavailable();
        u.record(credits, true);
        assert_eq!(u.status, Status::Complete);
        assert_eq!(u.invocation.unwrap().credits, Some(0));
    }
}

#[cfg(test)]
mod limits {
    use super::*;
    use crate::observations::Status;
    #[test]
    fn model_limit_and_mixed_currencies_never_create_a_total() {
        let mut usage = Usage::unavailable();
        for n in 0..17 {
            let mut m = item(
                "fixture",
                Scope::Invocation,
                Kind::Subtotal,
                Tokens::default(),
                Some(Cost {
                    amount: "0.01".into(),
                    currency: if n % 2 == 0 { "USD" } else { "EUR" }.into(),
                    basis: Basis::ProviderReported,
                }),
            );
            m.model = Some(format!("model-{n}"));
            usage.record(m, false);
        }
        assert!(usage.omitted);
        assert_eq!(usage.observations.len(), 16);
        assert!(usage.invocation.is_none());
        assert!(serde_json::to_vec(&usage).unwrap().len() <= 8192);
    }
    #[test]
    fn absent_steps_are_not_zero_and_foreign_steps_are_not_counted() {
        let get = |bytes: &[u8]| collect(CliKind::OpenCode, "opencode v2.2.0", bytes, "one");
        assert_eq!(
            get(br#"{"type":"text","sessionID":"one","part":{"sessionID":"one","text":"done"}}"#)
                .status,
            Status::Unavailable
        );
        assert!(get(br#"{"type":"step_finish","sessionID":"one","part":{"sessionID":"two","id":"a","messageID":"a","tokens":{"input":5}}}"#).observations.is_empty());
        let u=get(br#"{"type":"step_finish","sessionID":"one","part":{"sessionID":"one","tokens":{"input":5}}}"#);
        assert!(u.omitted && u.invocation.is_none());
    }
}
