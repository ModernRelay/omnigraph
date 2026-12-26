//! What a route can do for a case, and what a case asks of its route.
//!
//! Every execution kind offers a fixed set of capabilities; every section,
//! header pin and runner flag needs one. Admission is the difference: the
//! needs a route does not offer are refused before any request, in one
//! message shape for every route, naming each need and what the route does
//! offer. The `--grammar` print carries both tables.

use crate::runner_config::{Environment, Execution};
use crate::{Case, ControlWrite, Item, Step};

/// One thing a route can do for a case.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Capability {
    /// Deterministic seeds with a replay pair.
    Seeds,
    /// The ledger of store requests (`--measure`, `--trace`, `--- expect requests`).
    RequestLedger,
    /// Reopening the engine in place (`--- restart`).
    Reopen,
    /// Seam directives on a step.
    Seams,
    /// A scripted concurrent block, its sessions ordered at the engine's gates.
    Gates,
    /// A free-running concurrent block.
    Blocks,
    /// Settings statements and the settings prefix of a control or show step.
    Settings,
    /// The executor's plan (`--- expect plan`).
    Plan,
    /// Applying a schema in place (`--- apply schema`).
    SchemaApply,
    /// Index preparation requested by a query, traversal header or expand pin.
    Indices,
    CsvFixtures,
    /// The engine knobs the header pins (`# traversal:`, `# csv_slice_bytes:`,
    /// `# overwrite_chunk_rows:`, `# writer:`) and the `--- pin` section set.
    EngineKnobs,
    /// Files on the runner's own disk: a `load csv` source without a URI.
    LocalFiles,
}

impl Capability {
    pub const ALL: [Capability; 13] = [
        Self::Seeds,
        Self::RequestLedger,
        Self::Reopen,
        Self::Seams,
        Self::Gates,
        Self::Blocks,
        Self::Settings,
        Self::Plan,
        Self::SchemaApply,
        Self::Indices,
        Self::CsvFixtures,
        Self::EngineKnobs,
        Self::LocalFiles,
    ];

    /// The capability as the refusal and the grammar print spell it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Seeds => "seeds",
            Self::RequestLedger => "request ledger",
            Self::Reopen => "reopen",
            Self::Seams => "seams",
            Self::Gates => "gates",
            Self::Blocks => "free-running blocks",
            Self::Settings => "settings",
            Self::Plan => "plan",
            Self::SchemaApply => "schema apply",
            Self::Indices => "indices",
            Self::CsvFixtures => "csv fixtures",
            Self::EngineKnobs => "engine knobs",
            Self::LocalFiles => "local files",
        }
    }
}

impl std::fmt::Display for Capability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// What `omnigraph-server` offers a case beyond the statements it serves:
/// nothing on this list. A served run judges rows, counts and errors from
/// the wire; everything else stays in-process.
pub const SERVER_OFFERS: &[Capability] = &[];

const ENGINE_OFFERS: &[Capability] = &[
    Capability::Reopen,
    Capability::Blocks,
    Capability::Settings,
    Capability::Plan,
    Capability::SchemaApply,
    Capability::Indices,
    Capability::CsvFixtures,
    Capability::EngineKnobs,
    Capability::LocalFiles,
];

const DST_OFFERS: &[Capability] = &[
    Capability::Seeds,
    Capability::RequestLedger,
    Capability::Reopen,
    Capability::Seams,
    Capability::Gates,
    Capability::Blocks,
    Capability::Settings,
    Capability::Plan,
    Capability::SchemaApply,
    Capability::Indices,
    Capability::CsvFixtures,
    Capability::EngineKnobs,
    Capability::LocalFiles,
];

impl Execution {
    /// The capabilities this kind of route offers, whatever its storage.
    pub fn offers(&self) -> &'static [Capability] {
        match self {
            Self::Engine { .. } => ENGINE_OFFERS,
            Self::Dst { .. } => DST_OFFERS,
            Self::Server { .. } | Self::ServerDst { .. } => SERVER_OFFERS,
        }
    }

    /// The kind's name as a case declares it, for the grammar print.
    pub fn target_name(&self) -> &'static str {
        match self {
            Self::Engine { .. } => "omnigraph-engine",
            Self::Dst { .. } => "omnigraph-engine-dst",
            Self::Server { .. } => "omnigraph-server",
            Self::ServerDst { .. } => "omnigraph-server-dst",
        }
    }
}

/// One thing a case asks of its route: the step that asks (none for a header
/// pin, a fixture or a flag), what asks in the author's words, and the
/// capability it takes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Need {
    pub step: Option<usize>,
    pub what: String,
    pub capability: Capability,
}

impl Need {
    fn case(what: &str, capability: Capability) -> Self {
        Self {
            step: None,
            what: what.to_string(),
            capability,
        }
    }

    fn step(ordinal: usize, what: &str, capability: Capability) -> Self {
        Self {
            step: Some(ordinal),
            what: what.to_string(),
            capability,
        }
    }

    /// A runner flag's need, `--measure` and `--trace`: met when any selected
    /// environment offers it, where a section's need must be offered by every
    /// selected environment (a mixed case runs the flag where it can).
    pub fn flag(flag: &str, capability: Capability) -> Self {
        Self::case(flag, capability)
    }
}

impl std::fmt::Display for Need {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.step {
            Some(ordinal) => write!(f, "step {ordinal} ({}: {})", self.what, self.capability),
            None => write!(f, "{} ({})", self.what, self.capability),
        }
    }
}

/// What the grammar print says each section, pin and flag needs; the
/// `what` texts of [`Case::needs`] are the author's words for the same rows.
pub const NEED_TABLE: &[(&str, Capability)] = &[
    ("--- restart", Capability::Reopen),
    ("--- seam", Capability::Seams),
    ("--- concurrent (scripted)", Capability::Gates),
    ("--- concurrent (free-running)", Capability::Blocks),
    ("settings statements and prefixes", Capability::Settings),
    ("--- expect plan", Capability::Plan),
    ("--- apply schema", Capability::SchemaApply),
    ("--- expect requests", Capability::RequestLedger),
    ("index preparation", Capability::Indices),
    ("--- csv", Capability::CsvFixtures),
    ("--- pin", Capability::EngineKnobs),
    (
        "the # traversal:, # csv_slice_bytes:, # overwrite_chunk_rows: and # writer: pins",
        Capability::EngineKnobs,
    ),
    ("load csv from a path without a URI", Capability::LocalFiles),
    ("--measure, --trace", Capability::RequestLedger),
];

impl Case {
    /// What this case asks of its route: the header pins, the `--- csv`
    /// sections, the seams and every step's own needs, in file order.
    pub fn needs(&self) -> Vec<Need> {
        let mut needs = self.case_needs();
        for step in self.steps_in_order() {
            needs.extend(self.step_needs(step));
        }
        needs
    }

    fn steps_in_order(&self) -> impl Iterator<Item = &Step> {
        self.items.iter().flat_map(|item| match item {
            Item::Step(step) => std::slice::from_ref(step),
            Item::Loop { steps, .. } => steps.as_slice(),
        })
    }

    fn case_needs(&self) -> Vec<Need> {
        let mut needs = Vec::new();
        if !self.csv_sections.is_empty() {
            needs.push(Need::case("`--- csv` fixtures", Capability::CsvFixtures));
        }
        if self.traversal.is_some() {
            needs.push(Need::case(
                "the `# traversal:` pin",
                Capability::EngineKnobs,
            ));
        }
        if self.csv_slice_bytes.is_some() {
            needs.push(Need::case(
                "the `# csv_slice_bytes:` pin",
                Capability::EngineKnobs,
            ));
        }
        if self.overwrite_chunk_rows.is_some() {
            needs.push(Need::case(
                "the `# overwrite_chunk_rows:` pin",
                Capability::EngineKnobs,
            ));
        }
        if self.writer_held {
            needs.push(Need::case("the `# writer:` pin", Capability::EngineKnobs));
        }
        if self.needs_indices {
            needs.push(Need::case("index preparation", Capability::Indices));
        }
        needs
    }

    /// The needs of one step: its seams, its kind, its expectations.
    pub(crate) fn step_needs(&self, step: &Step) -> Vec<Need> {
        let ordinal = step.ordinal();
        let mut needs = Vec::new();
        if self.seams.contains_key(&ordinal) {
            needs.push(Need::step(ordinal, "seam directives", Capability::Seams));
        }
        if self.pins.contains_key(&ordinal) {
            needs.push(Need::step(ordinal, "pin", Capability::EngineKnobs));
        }
        match step {
            Step::Restart { .. } => needs.push(Need::step(ordinal, "restart", Capability::Reopen)),
            Step::Settings(_) => needs.push(Need::step(ordinal, "settings", Capability::Settings)),
            Step::Concurrent(block) if block.is_free_running() => {
                needs.push(Need::step(ordinal, "concurrent", Capability::Blocks))
            }
            Step::Concurrent(_) => needs.push(Need::step(ordinal, "concurrent", Capability::Gates)),
            Step::Query(query) => {
                if query.plan.is_some() {
                    needs.push(Need::step(ordinal, "expect plan", Capability::Plan));
                }
            }
            Step::Control(control) => {
                if !control.prefix.is_empty() {
                    needs.push(Need::step(
                        ordinal,
                        &format!("{} with a settings prefix", control.name),
                        Capability::Settings,
                    ));
                }
                if let ControlWrite::Load { stmt, .. } = &control.write
                    && !stmt.source.contains("://")
                {
                    needs.push(Need::step(
                        ordinal,
                        "load csv source without an absolute URI",
                        Capability::LocalFiles,
                    ));
                }
                if let ControlWrite::Load { plan: Some(_), .. } = &control.write {
                    needs.push(Need::step(
                        ordinal,
                        "expect plan on a load",
                        Capability::Plan,
                    ));
                }
                if let ControlWrite::Merge { plan: Some(_), .. } = &control.write {
                    needs.push(Need::step(
                        ordinal,
                        "expect plan on a branch merge",
                        Capability::Plan,
                    ));
                }
            }
            Step::ApplySchema(_) => {
                needs.push(Need::step(ordinal, "apply schema", Capability::SchemaApply))
            }
            Step::Mutate(mutate) if mutate.plan.is_some() => needs.push(Need::step(
                ordinal,
                "expect plan on a mutation",
                Capability::Plan,
            )),
            Step::Show(show) if !show.prefix.is_empty() => needs.push(Need::step(
                ordinal,
                "show with a settings prefix",
                Capability::Settings,
            )),
            Step::Mutate(_)
            | Step::Load(_)
            | Step::List(_)
            | Step::Show(_)
            | Step::BranchRead(_)
            | Step::Optimize { .. } => {}
        }
        if self.requests.contains_key(&ordinal) {
            needs.push(Need::step(
                ordinal,
                "expect requests",
                Capability::RequestLedger,
            ));
        }
        needs
    }
}

/// The one refusal: every need `offers` does not hold, named with its step,
/// then what the route does offer.
pub fn admit_capabilities(
    route: &str,
    offers: &[Capability],
    needs: &[Need],
) -> Result<(), String> {
    let missing: Vec<String> = needs
        .iter()
        .filter(|need| !offers.contains(&need.capability))
        .map(ToString::to_string)
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let offered = match offers {
        [] => "nothing beyond the statements it serves".to_string(),
        offers => offers
            .iter()
            .map(|c| c.name())
            .collect::<Vec<_>>()
            .join(", "),
    };
    Err(format!(
        "unsupported_environment: {route} has no door for {}; it offers {offered}",
        missing.join(", ")
    ))
}

impl Environment {
    /// Refuse every need this environment's route does not offer.
    pub fn admit_needs(&self, needs: &[Need]) -> Result<(), String> {
        admit_capabilities(&self.to_string(), self.execution.offers(), needs)
    }
}

/// The two tables of the grammar print: what each route offers, what each
/// section, pin and flag needs.
pub fn grammar_lines() -> String {
    let mut out = String::from("capabilities:\n");
    let kinds = [
        Execution::Engine {
            storage: crate::runner_config::Storage::LocalFilesystem,
        },
        Execution::Dst {
            storage: crate::runner_config::Storage::InMemoryObjectStore,
            seeds: Vec::new(),
        },
        Execution::Server {
            storage: crate::runner_config::Storage::LocalFilesystem,
        },
        Execution::ServerDst {
            storage: crate::runner_config::Storage::InMemoryObjectStore,
            seeds: Vec::new(),
        },
    ];
    for kind in &kinds {
        let offers = match kind.offers() {
            [] => "nothing beyond the statements it serves".to_string(),
            offers => offers
                .iter()
                .map(|c| c.name())
                .collect::<Vec<_>>()
                .join(", "),
        };
        out.push_str(&format!("  {}: {offers}\n", kind.target_name()));
    }
    out.push_str("needs:\n");
    for (what, capability) in NEED_TABLE {
        out.push_str(&format!("  {what}: {capability}\n"));
    }
    out
}
