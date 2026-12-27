//! The fixture store: `--store` on a case that declares its schema and seed.
//!
//! The declared graph is built once, as a frozen base of the benchmark store
//! ([`omnigraph_bench::store`]: its layout, key, lease and manifest), and a run
//! opens a clone over it instead of seeding. A worker of its own acquires the
//! base ([`acquire`]), since the catalog a graph is born on is a setting of the
//! whole process; the supervisor holds the [`FixtureBase`] and its clones.
use std::path::Path;
use std::time::{Duration, Instant};

use omnigraph_bench::RunnerError;
use omnigraph_bench::case::{Backend, LocalFilesystem, LocalStorageClass, ResetMode};
use omnigraph_bench::gqt_case::{DatasetBuildPlan, dataset_file};
use omnigraph_bench::store::{
    BASE_LEASE, BaseManifestV1, CloneRoot, ContentVerified, FrozenBase, RunStores, StorageFormatV1,
    StoreLocation, base_key,
};
use omnigraph_compiler::catalog::build_catalog;
use omnigraph_compiler::schema::parser::parse_schema;
use omnigraph_gqt_core::{Case, CatalogRequirement};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::dst_runner::LOG_ENTRIES;
use crate::runner_config::{Environment, Execution, Storage};

/// What an acquisition may take: the largest deadline of a benchmark case.
pub(crate) const ACQUIRE_BUDGET: Duration = Duration::from_secs(3600);
/// Between two looks at a base another run is building.
const RETRY: Duration = Duration::from_millis(100);
/// How the store reports a file that went between its listing and its read.
const VANISHED: &str = "(os error 2)";
/// The kind of the evidence row an acquisition leaves.
const EVIDENCE: &str = "fixture_base";

/// The base a worker acquires: where it is looked up and built, and the build
/// plan its key is made from.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AcquireBase {
    pub(crate) store: String,
    bases: Vec<String>,
    no_build: bool,
    /// How long to wait for another run that builds this base.
    wait_ms: u64,
    plan: DatasetBuildPlan,
}

/// The [`FrozenBase`] of an acquisition's evidence row.
#[derive(Deserialize)]
struct AcquiredBase {
    key: String,
    root_uri: String,
    manifest: BaseManifestV1,
    cache_hit: bool,
}

/// Refuse the options of a fixture store on a run that has none.
pub(crate) fn admit_options(
    case: &Case,
    store: Option<&str>,
    base: Option<&str>,
    bases: &[String],
    no_build: bool,
) -> Result<(), String> {
    let declared = case.fixture.is_some();
    if declared && store.is_some() && base.is_some() {
        return Err("invalid_case: --base names the graph a case without schema and seed clones; a case with them builds its base in the fixture store, or takes --bases, the locations to find it in".into());
    }
    for (given, option) in [(!bases.is_empty(), "--bases"), (no_build, "--no-build")] {
        if given && store.is_none() {
            return Err(format!(
                "invalid_case: {option} needs --store <dir | s3://bucket/prefix>, the fixture store"
            ));
        }
        if given && !declared {
            return Err(format!(
                "invalid_case: {option} is for a case with schema and seed; without them --store names the graph itself"
            ));
        }
    }
    Ok(())
}

/// Refuse everything a base of `case` cannot serve before a location is
/// opened, and plan its build.
pub(crate) fn admit(
    case: &Case,
    environments: &[&Environment],
    catalog: CatalogRequirement,
    store: &str,
    bases: &[String],
    no_build: bool,
) -> Result<AcquireBase, String> {
    case.admit_lasting_store()?;
    let locations = bases.iter().map(|bases| ("--bases", bases.as_str()));
    for (option, text) in std::iter::once(("--store", store)).chain(locations) {
        if text.contains("://") {
            StoreLocation::parse(text).map_err(|e| format!("invalid_case: {option}: {e}"))?;
        }
    }
    for environment in environments {
        admit_environment(environment, case.needs_dst(), store)?;
    }
    if catalog == CatalogRequirement::Log && in_bucket(store) {
        return Err(format!(
            "invalid_case: {} takes a local fixture store: no graph born on the log is run in a bucket",
            crate::SECOND_PUBLISHER_ENV
        ));
    }
    let (Some(fixture), Some(recipe)) = (&case.fixture, case.fixture_recipe(catalog)) else {
        return Err("invalid_case: a fixture store needs a case with schema and seed".into());
    };
    admit_schema(&fixture.schema)?;
    Ok(AcquireBase {
        store: store.into(),
        bases: bases.to_vec(),
        no_build,
        wait_ms: case.runner.timeout_ms,
        plan: build_plan(&recipe)?,
    })
}

fn in_bucket(location: &str) -> bool {
    location.starts_with("s3://")
}

fn admit_environment(
    environment: &Environment,
    needs_dst: bool,
    store: &str,
) -> Result<(), String> {
    if let Execution::Dst {
        storage: Storage::InMemoryObjectStore,
        ..
    } = environment.execution
    {
        if in_bucket(store) {
            return Err(format!(
                "unsupported_environment: a DST environment reads a base from a local directory, and {store} is a bucket; pass --store <dir>"
            ));
        }
        return environment.admit(needs_dst);
    }
    let root = if in_bucket(store) {
        store
    } else {
        "file:///store"
    };
    environment.admit_store(needs_dst, Some(root))
}

/// The content digest of a base names a node by its key and an index by its
/// one column; it would refuse any other schema with the lease taken.
fn admit_schema(source: &str) -> Result<(), String> {
    let catalog = parse_schema(source)
        .and_then(|schema| build_catalog(&schema))
        .map_err(|e| format!("invalid_case: schema: {e}"))?;
    let mut nodes: Vec<_> = catalog.node_types.values().collect();
    nodes.sort_by(|a, b| a.name.cmp(&b.name));
    for node in nodes {
        let refused = if node.key.as_ref().is_none_or(Vec::is_empty) {
            "has no @key"
        } else if node.indices.iter().any(|columns| columns.len() != 1) {
            "declares a composite index"
        } else {
            continue;
        };
        return Err(format!(
            "invalid_case: node {} {refused}, and --store keeps the graphs whose content it can digest",
            node.name
        ));
    }
    Ok(())
}

/// The build plan of the dataset `recipe` spells. Its backend labels a
/// benchmark run and enters neither a base's key nor its manifest, so one
/// value stands for every store.
fn build_plan(recipe: &str) -> Result<DatasetBuildPlan, String> {
    let written = tempfile::tempdir().and_then(|dir| {
        let path = dir.path().join("fixture.gqt");
        std::fs::write(&path, recipe).map(|()| (dir, path))
    });
    let (_dir, path) = written.map_err(|e| format!("worker_failed: write the recipe: {e}"))?;
    let backend = Backend::LocalFs {
        filesystem: LocalFilesystem::Apfs,
        storage_class: LocalStorageClass::NvmeSsd,
    };
    dataset_file(&path, None, backend, ResetMode::Clone)
        .map_err(|e| format!("invalid_case: the fixture as a dataset: {e}"))
}

/// A refusal of the store under the runner's codes, its own code in the text.
fn coded(error: RunnerError) -> String {
    let code = match error.code.as_str() {
        "invalid_store" | "invalid_case" | "dataset_store_miss" => "invalid_case",
        _ => "environment_changed",
    };
    format!("{code}: {error}")
}

/// The worker's part: find the base or build it, on the catalog the process is
/// configured for, and record it. A run that finds the base being built waits
/// for it; one that listed the entry while another took or left it looks again.
pub(crate) async fn acquire(request: &AcquireBase) -> Result<(), String> {
    let scratch = tempfile::tempdir().map_err(|e| format!("worker_failed: tempdir: {e}"))?;
    let stores = open_stores(request)?;
    let deadline = Instant::now() + Duration::from_millis(request.wait_ms);
    let mut looked_again = false;
    let base = loop {
        let acquired = stores
            .acquire_base(&request.plan, scratch.path(), None, request.no_build)
            .await;
        let error = match acquired {
            Ok(base) => break base,
            Err(error) => error,
        };
        let again = match error.code.as_str() {
            "dataset_store_busy" => Instant::now() < deadline,
            "dataset_store_unpublished" => !std::mem::replace(&mut looked_again, true),
            "dataset_store_io" if error.message.contains(VANISHED) => {
                !std::mem::replace(&mut looked_again, true)
            }
            _ => false,
        };
        if !again {
            return Err(refused_build(&stores, request, error).await);
        }
        tokio::time::sleep(RETRY).await;
    };
    let row = serde_json::to_value(&base).map_err(|e| format!("report_failed: base: {e}"))?;
    crate::dst_runner::record(EVIDENCE, row);
    Ok(())
}

/// A base too large to publish is this worker's own and no run can publish it,
/// so its entry goes, the lease last; every other refusal stands as it is.
async fn refused_build(stores: &RunStores, request: &AcquireBase, error: RunnerError) -> String {
    if !error.message.starts_with("the base manifest is ") {
        return coded(error);
    }
    let advice = "a manifest lists every object and branch of its graph, so declare fewer commits or branches";
    let homes = stores.homes();
    let built_in = homes.last().expect("a run has a location to build in");
    let format = StorageFormatV1::current();
    let key = match base_key(&request.plan, built_in.location(), &format, None) {
        Ok(key) => key,
        Err(e) => return format!("invalid_case: {error}: {advice}; {e}"),
    };
    let under = if request.bases.is_empty() {
        "bases/"
    } else {
        ""
    };
    let version = format.internal_schema_version;
    let entry = format!("{}/{under}format-{version}/{key}", built_in.uri());
    let lease = format!("{entry}/{BASE_LEASE}");
    let storage = built_in.storage();
    let deleted = match storage.delete_prefix(&format!("{entry}/root")).await {
        Ok(()) => storage.delete(&lease).await,
        Err(e) => Err(e),
    };
    match deleted {
        Ok(()) => {
            format!("invalid_case: {error}: {advice}; the unpublished base {entry} is deleted")
        }
        Err(e) => format!(
            "invalid_case: {error}: {advice}; {entry} was not deleted ({e}): delete it, its lease {lease} included, before another build"
        ),
    }
}

fn open_stores(request: &AcquireBase) -> Result<RunStores, String> {
    RunStores::open(&request.store, &request.bases, ContentVerified::default()).map_err(coded)
}

/// The fixture store as the supervisor holds it before the base is known.
pub(crate) struct OpenStore {
    runtime: tokio::runtime::Runtime,
    stores: RunStores,
}

impl OpenStore {
    /// Refuses a location that is itself a graph: `--store` names one for a
    /// case without a fixture, and a bucket spells both alike.
    pub(crate) fn open(request: &AcquireBase) -> Result<Self, String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| format!("worker_failed: runtime: {e}"))?;
        let stores = open_stores(request)?;
        let uri = stores.store().uri();
        let manifest = format!("{uri}/__manifest");
        if runtime
            .block_on(stores.store().storage().exists(&manifest))
            .map_err(|e| format!("environment_changed: {uri}: {e}"))?
        {
            return Err(format!(
                "invalid_case: --store {uri} is the root of a graph; a case with schema and seed takes a fixture store"
            ));
        }
        Ok(Self { runtime, stores })
    }

    /// The base an acquisition's evidence holds, born on `catalog`.
    pub(crate) fn hold(
        self,
        evidence: &[Value],
        catalog: CatalogRequirement,
    ) -> Result<FixtureBase, String> {
        let row = evidence
            .iter()
            .find(|row| row["kind"] == EVIDENCE)
            .ok_or("report_failed: the acquisition recorded no base")?;
        let acquired = AcquiredBase::deserialize(&row["value"])
            .map_err(|e| format!("report_failed: decode the base: {e}"))?;
        let base = FrozenBase {
            key: acquired.key,
            root_uri: acquired.root_uri,
            manifest: acquired.manifest,
            cache_hit: acquired.cache_hit,
        };
        let entries = format!("{LOG_ENTRIES}/");
        let on_log = (base.manifest.objects.iter()).any(|object| object.path.starts_with(&entries));
        if on_log != (catalog == CatalogRequirement::Log) {
            return Err(format!(
                "environment_changed: the base {} was not born on the {}",
                base.root_uri,
                catalog.spelling()
            ));
        }
        Ok(FixtureBase {
            store: self,
            base,
            clones: Vec::new(),
        })
    }
}

/// The acquired base of one run and the clone roots its workers write.
pub(crate) struct FixtureBase {
    store: OpenStore,
    base: FrozenBase,
    clones: Vec<CloneRoot>,
}

impl FixtureBase {
    pub(crate) fn key(&self) -> &str {
        &self.base.key
    }

    /// Whether this run built the base rather than found it.
    pub(crate) fn built(&self) -> bool {
        !self.base.cache_hit
    }

    /// The base's root, spelled as `--store` takes a graph.
    pub(crate) fn root(&self) -> String {
        graph_uri(&self.base.root_uri)
    }

    /// What the run's report keeps of the base.
    pub(crate) fn summary(&self) -> Value {
        let manifest = &self.base.manifest;
        serde_json::json!({
            "key": self.base.key,
            "root": self.root(),
            "built": self.built(),
            "objects": manifest.objects.len(),
            "bytes": manifest.objects.iter().map(|object| object.bytes).sum::<u64>(),
            "logical_content_sha256": manifest.summary.logical_content_sha256,
        })
    }

    /// `count` empty clone roots of the run `run`, deleted by [`Self::finish`].
    pub(crate) fn clone_roots(&mut self, run: &str, count: usize) -> Result<Vec<String>, String> {
        let OpenStore { runtime, stores } = &self.store;
        (0..count)
            .map(|_| {
                let ordinal = u32::try_from(self.clones.len())
                    .map_err(|_| "worker_failed: clone roots exhausted".to_string())?;
                let clone = runtime
                    .block_on(stores.store().empty_clone(run, ordinal))
                    .map_err(coded)?;
                let uri = graph_uri(&clone.uri);
                self.clones.push(clone);
                Ok(uri)
            })
            .collect()
    }

    /// Delete the run's clone roots, unless a worker that is not `contained`
    /// may still write one, and check that none of them wrote to the base. A
    /// run without clones read it through a mount that has no write path.
    pub(crate) fn finish(self, contained: bool) -> Result<(), String> {
        if self.clones.is_empty() {
            return Ok(());
        }
        let OpenStore { runtime, stores } = &self.store;
        runtime.block_on(async {
            if contained {
                for clone in &self.clones {
                    stores.store().delete_clone(clone).await.map_err(coded)?;
                }
            }
            let home = stores.home_of(&self.base).map_err(coded)?;
            home.verify_base_listing(&self.base).await.map_err(coded)
        })
    }
}

fn graph_uri(root: &str) -> String {
    if Path::new(root).is_absolute() {
        format!("file://{root}")
    } else {
        root.into()
    }
}
