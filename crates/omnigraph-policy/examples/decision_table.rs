//! Emit decisions from the public Cedar-backed loaders for comparison with Lean.
use std::fs;

use clap::ValueEnum;
use color_eyre::eyre::{Context, Result, ensure, eyre};
use omnigraph_policy::{
    EscalationScope, ForkChange, PermissionChange, PolicyAction, PolicyComparison, PolicyEngine,
    PolicyGrant, PolicyRequest, PolicyResourceKind,
};

type Loader = fn(&str) -> Result<PolicyEngine>;

const SCOPES: [&str; 4] = ["none", "any", "protected", "unprotected"];

fn condition(field: &str, scope: &str) -> String {
    if scope == "none" {
        String::new()
    } else {
        format!(", {field}: {scope}")
    }
}

const HEADER: &str = "version: 1
groups: {team: [member], others: [other]}
protected_branches: [main]
rules:
";

const LOADERS: [(&str, Loader); 3] = [
    ("graph", |yaml| {
        PolicyEngine::load_graph_from_source(yaml, "graph")
    }),
    ("server", PolicyEngine::load_server_from_source),
    ("cluster", PolicyEngine::load_cluster_from_source),
];

fn grants(entries: &[&PolicyGrant]) -> String {
    entries
        .iter()
        .map(|g| format!("{}/{}", g.rule, g.action))
        .collect::<Vec<_>>()
        .join(",")
}

fn report(entries: &[String]) -> String {
    if entries.is_empty() {
        "-".to_owned()
    } else {
        entries.join("|")
    }
}

fn decisions(engine: &PolicyEngine) -> Result<String> {
    let branches = [None, Some("main"), Some("scratch")];
    let mut bits = String::new();
    let mut ids = Vec::new();
    let mut push = |allowed| bits.push(if allowed { '1' } else { '0' });
    for actor in ["member", "other", "unknown"] {
        push(engine.may_act_on_graph(actor)?);
        for &action in PolicyAction::value_variants() {
            for source in branches {
                for target in branches {
                    let request = PolicyRequest {
                        action,
                        branch: source.map(str::to_owned),
                        target_branch: target.map(str::to_owned),
                    };
                    let decision = engine.authorize(actor, &request)?;
                    // Only permits are generated. Each allow has a reason and no deny does.
                    ensure!(
                        decision.allowed == decision.matched_rule_id.is_some(),
                        "inconsistent diagnostic for {actor} {request:?}: {decision:?}",
                    );
                    push(decision.allowed);
                    if let Some(id) = decision.matched_rule_id {
                        ids.push(id);
                    }
                }
            }
        }
    }
    let reasons = if ids.is_empty() {
        "-".to_string()
    } else {
        ids.join(",")
    };
    let findings = engine.indirect_reads()?;
    let class = |p| if p { "protected" } else { "unprotected" };
    let mut witnesses = Vec::new();
    for finding in findings {
        let w = finding.path;
        let reasons = grants(&finding.grants);
        witnesses.push(format!(
            "{},{},{},{},{reasons}",
            w.actor,
            w.action,
            class(w.source_protected),
            class(w.target_protected())
        ));
    }
    let mut escalations = Vec::new();
    for finding in engine.escalations()? {
        let scope = match finding.scope {
            EscalationScope::Cluster => "cluster",
            EscalationScope::Graph => "graph",
        };
        escalations.push(format!(
            "{},{scope},{}",
            finding.actor,
            grants(&finding.grants)
        ));
    }
    let infrastructure: Vec<_> = engine
        .infrastructure_trust()?
        .iter()
        .map(|finding| format!("{},{}", finding.actor, grants(&finding.grants)))
        .collect();
    Ok(format!(
        "{bits} {reasons} {} {} {}",
        report(&witnesses),
        report(&escalations),
        report(&infrastructure)
    ))
}

fn result(engine: Result<PolicyEngine>) -> Result<String> {
    match engine {
        Ok(engine) => decisions(&engine),
        Err(_) => Ok("rejected".to_owned()),
    }
}

// Lean emits JSON (valid YAML) and an expected row for each generated policy.
// A loader refusal is comparable. An evaluation error always fails the run.
fn compare_generated(path: &str) -> Result<()> {
    let input = fs::read_to_string(path)?;
    let mut rows = input.lines();
    let Some((seed, count)) = rows.next().and_then(|line| line.split_once(' ')) else {
        return Err(eyre!("missing seed and count in generated table"));
    };
    let count = count.parse::<usize>()?;
    let mut accepted = 0;
    let mut refused = 0;
    for (index, row) in rows.enumerate() {
        let case = index + 1;
        let mut fields = row.split('\t');
        let (Some(kind), Some(yaml), Some(expected), None) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            return Err(eyre!(
                "invalid generated row for seed {seed}, case {case}: {row}"
            ));
        };
        let context = || format!("seed {seed}, case {case}, loader {kind}\n{yaml}");
        let (_, load) = LOADERS
            .iter()
            .find(|(label, _)| *label == kind)
            .ok_or_else(|| eyre!("unknown loader for {}", context()))?;
        let engine = match load(yaml) {
            Ok(engine) => engine,
            Err(_) if expected == "rejected" => {
                refused += 1;
                continue;
            }
            Err(error) => return Err(error.wrap_err(context())),
        };
        let actual = decisions(&engine).wrap_err_with(context)?;
        ensure!(
            actual == expected,
            "{}\nLean: {expected}\nRust: {actual}",
            context()
        );
        accepted += 1;
    }
    ensure!(
        accepted == count && refused > 0,
        "seed {seed}: expected {count} accepted and some invalid inputs, got {accepted} and {refused}"
    );
    println!(
        "Generated policies (seed {seed}): {accepted} accepted, {refused} refused. Lean and Rust agree."
    );
    Ok(())
}

// Same actors, grants and protection changes as TransitionTable.lean.
fn transitions() -> Result<()> {
    let load = |names: &str, extra: &str| {
        PolicyEngine::load_graph_from_source(
            &format!(
                "version: 1
groups: {{readers: [member, viewer], team: [member], others: [other], ops: [operator]}}
protected_branches: [main, {names}]
rules:
  - id: read
    allow: {{actors: {{group: readers}}, actions: [read], branch_scope: unprotected}}
  - id: merge
    allow: {{actors: {{group: team}}, actions: [branch_merge], branch_scope: unprotected, target_branch_scope: unprotected}}
{extra}"
            ),
            "graph",
        )
    };
    let before = load(
        "old",
        "  - id: also
    allow: {actors: {group: team}, actions: [read], branch_scope: unprotected}
  - id: fork
    allow: {actors: {group: team}, actions: [branch_create], target_branch_scope: unprotected}
  - id: inspect
    allow: {actors: {group: ops}, actions: [read, export]}",
    )?;
    let after = load(
        "draft",
        "  - id: export
    allow: {actors: {group: others}, actions: [export], branch_scope: unprotected}
  - id: manage
    allow: {actors: {group: ops}, actions: [branch_create, branch_delete]}",
    )?;
    let diff = PolicyComparison::new(Some(&before), Some(&after));
    let pair = |slot| match slot {
        None => "-",
        Some((true, true)) => "pp",
        Some((true, false)) => "pu",
        Some((false, true)) => "up",
        Some((false, false)) => "uu",
    };
    let mut rows = Vec::new();
    for d in diff.graph_changes()? {
        let result = match d.change {
            PermissionChange::Gained => "gained",
            PermissionChange::Lost => "lost",
            PermissionChange::Retained => "retained",
        };
        rows.push(format!(
            "{} {} {} {} {result} review={}",
            d.actor,
            d.action,
            pair(d.branch),
            pair(d.target_branch),
            d.requires_fork_review(),
        ));
    }
    for (source, target) in [("main", "scratch"), ("main", "draft"), ("draft", "copy")] {
        for d in diff.fork_changes(source, target)? {
            let result = match d.change {
                ForkChange::Exposed => "exposed",
                ForkChange::Retained => "retained",
            };
            rows.push(format!("{} fork {source} {target} {result}", d.actor));
        }
    }
    rows.sort_unstable();
    for row in rows {
        println!("{row}");
    }
    Ok(())
}

// Mirrors InvariantTable.lean. Only the cluster policy declares constraints.
fn invariants() -> Result<()> {
    let graph = |names: &str, extra: &str| {
        PolicyEngine::load_graph_from_source(
            &format!(
                "version: 1
groups: {{readers: [alice], creators: [alice]}}
protected_branches: [{names}]
rules:
  - id: see
    allow: {{actors: {{group: readers}}, actions: [read], branch_scope: unprotected}}
{extra}"
            ),
            "graph",
        )
    };
    let read = graph("main", "")?;
    let split = graph(
        "main",
        "  - id: copy
    allow: {actors: {group: creators}, actions: [branch_create], target_branch_scope: unprotected}",
    )?;
    let wider = graph(
        "main",
        "  - id: also
    allow: {actors: {group: creators}, actions: [read], branch_scope: unprotected}
  - id: clean
    allow: {actors: {group: creators}, actions: [reclaim]}",
    )?;
    let reclassified = graph("", "")?;
    let cluster = |limits: &str, extra: &[&str]| {
        let mut yaml = format!(
            "version: 1
invariants: [{limits}]
groups: {{owners: [alice]}}
rules:
"
        );
        for action in ["config_manage"].iter().chain(extra) {
            yaml.push_str(&format!(
                "  - id: {action}\n    allow: {{actors: {{group: owners}}, actions: [{action}]}}\n"
            ));
        }
        PolicyEngine::load_cluster_from_source(&yaml)
    };
    let all = "no_indirect_reads, no_new_graph_permissions, no_new_cluster_permissions";
    let limited = cluster(all, &[])?;
    let unrestricted = cluster("", &[])?;
    let inventory = cluster(all, &["graph_list"])?;
    let open_inventory = cluster("", &["graph_list"])?;
    let deploy = cluster(all, &["deploy"])?;
    let hold_graph = cluster("no_new_graph_permissions", &[])?;
    let hold_cluster = cluster("no_new_cluster_permissions", &["graph_list"])?;
    let base = (Some(&read), &limited);
    let free = (Some(&read), &unrestricted);
    let both = (Some(&split), &inventory);
    let open_both = (Some(&split), &open_inventory);
    let more = (Some(&wider), &deploy);
    let empty = (None, &limited);
    for (name, before, after) in [
        ("bootstrap", None, both),
        ("off", Some(free), open_both),
        ("enable", Some(free), both),
        ("remove", Some(base), open_both),
        (
            "replace",
            Some((Some(&read), &hold_graph)),
            (Some(&split), &hold_cluster),
        ),
        ("existing", Some(open_both), both),
        ("same", Some(base), base),
        ("narrow", Some(more), base),
        ("widen", Some(base), more),
        ("reclassify", Some(base), (Some(&reclassified), &limited)),
        ("bind", Some(empty), base),
        ("unbind", Some(base), empty),
    ] {
        let applied = before.map(|(_, policy)| policy);
        let proposed = Some(after.1);
        for (kind, resource, old, new) in [
            (
                PolicyResourceKind::Graph,
                "graph",
                before.and_then(|(graph, _)| graph),
                after.0,
            ),
            (PolicyResourceKind::Cluster, "cluster", applied, proposed),
        ] {
            let violations = PolicyComparison::new(old, new).violations(
                applied,
                proposed,
                kind,
                before.is_none(),
            )?;
            let result = violations
                .iter()
                .map(|c| c.as_str())
                .collect::<Vec<_>>()
                .join(",");
            println!(
                "{name} {resource} {}",
                if result.is_empty() { "-" } else { &result }
            );
        }
    }
    let visible = graph(
        "main",
        "  - id: catalogue\n    allow: {actors: {group: readers}, actions: [read]}",
    )?;
    for (name, next) in [("scoped", &split), ("visible", &visible)] {
        let violations = PolicyComparison::catalogue(None, Some(next)).violations(
            Some(&limited),
            Some(&limited),
            PolicyResourceKind::Graph,
            false,
        )?;
        let result = violations
            .iter()
            .map(|c| c.as_str())
            .collect::<Vec<_>>()
            .join(",");
        println!(
            "{name} catalogue {}",
            if result.is_empty() { "-" } else { &result }
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    if let Some(path) = std::env::args().nth(1) {
        return match path.as_str() {
            "--transitions" => transitions(),
            "--invariants" => invariants(),
            _ => compare_generated(&path),
        };
    }
    for (name, load) in LOADERS {
        for action in PolicyAction::value_variants() {
            for source in SCOPES {
                for target in SCOPES {
                    let yaml = format!(
                        "{HEADER}  - id: grant\n    allow: {{actors: {{group: team}}, actions: [{action}]{}{}}}",
                        condition("branch_scope", source),
                        condition("target_branch_scope", target),
                    );
                    println!("{name} {action} {source}/{target} {}", result(load(&yaml))?);
                }
            }
        }
    }
    let graph = |yaml: &str| PolicyEngine::load_graph_from_source(yaml, "graph");
    let fork = graph(include_str!("fixtures/fork.yaml"))?;
    println!("graph fork witness {}", decisions(&fork)?);
    let shared = graph(include_str!("fixtures/overlapping.yaml"))?;
    println!("graph overlapping groups {}", decisions(&shared)?);

    let rule = |id: &str, actions: &str| {
        format!("  - id: {id}\n    allow: {{actors: {{group: team}}, actions: [{actions}]}}\n")
    };
    let duplicate = format!("{HEADER}{}", rule("duplicate", "read, read"));
    println!("graph duplicate actions {}", result(graph(&duplicate))?);
    let mixed = format!("{HEADER}{}", rule("mixed", "graph_list, config_manage"));
    println!(
        "cluster mixed actions {}",
        result(PolicyEngine::load_cluster_from_source(&mixed))?
    );
    let separate = format!(
        "{HEADER}{}{}",
        rule("list", "graph_list"),
        rule("manage", "config_manage")
    );
    println!(
        "cluster separate rules {}",
        decisions(&PolicyEngine::load_cluster_from_source(&separate)?)?
    );
    let controls = [
        "config_manage",
        "deploy",
        "policy_manage",
        "infrastructure_manage",
    ];
    for mask in 0..1 << controls.len() {
        let mut bundle = format!("{HEADER}{}", rule("list", "graph_list"));
        for (i, action) in controls.iter().enumerate() {
            if mask & (1 << i) != 0 {
                bundle.push_str(&rule(&format!("grant{i}"), action));
            }
        }
        println!(
            "cluster authority {mask} {}",
            decisions(&PolicyEngine::load_cluster_from_source(&bundle)?)?
        );
    }
    let restricted = |id: &str, action: &str| {
        format!(
            "  - id: {id}\n    allow: {{actors: {{group: team}}, actions: [{action}], branch_scope: protected}}\n"
        )
    };
    let empty = format!(
        "{}{}",
        HEADER.replace("[main]", "[]"),
        restricted("read", "read")
    );
    println!("graph protected empty {}", decisions(&graph(&empty)?)?);
    let reverse = format!("{HEADER}{}{}", restricted("z", "read"), rule("a", "read"));
    println!("graph reverse grants {}", decisions(&graph(&reverse)?)?);
    let publish = format!(
        "{HEADER}{}{}",
        restricted("export", "export"),
        rule("publish", "branch_create, branch_merge")
    );
    println!("graph export merge {}", decisions(&graph(&publish)?)?);
    let named = publish.replace("[main]", "[main, release]");
    println!("graph export create {}", decisions(&graph(&named)?)?);
    let mut diagonal =
        HEADER.replace("[main]", "[main, release]") + &restricted("export", "export");
    for (id, scope) in [("inside", "protected"), ("outside", "unprotected")] {
        diagonal.push_str(&format!(
            "  - id: {id}\n    allow: {{actors: {{group: team}}, actions: [branch_create, branch_merge], branch_scope: {scope}, target_branch_scope: {scope}}}\n"
        ));
    }
    println!("graph transfer diagonal {}", decisions(&graph(&diagonal)?)?);
    let grants = r#"version: 1
groups: {team: [member], others: [other], both: [other, member]}
protected_branches: [main, release]
rules:
  - id: z
    allow: {actors: {group: both}, actions: [branch_create, branch_merge]}
  - id: a
    allow: {actors: {group: team}, actions: [branch_create]}
  - id: seen
    allow: {actors: {group: team}, actions: [read, export], branch_scope: protected}
  - id: read
    allow: {actors: {group: team}, actions: [read], branch_scope: protected}
  - id: outside
    allow: {actors: {group: others}, actions: [export], branch_scope: unprotected}
"#;
    println!("graph transfer reasons {}", decisions(&graph(grants)?)?);
    Ok(())
}
