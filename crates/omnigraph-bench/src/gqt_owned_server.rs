//! The run loop of a server point under `reset: clone`, the parent's side of
//! a server the bench starts per repetition: the point's base acquired for its
//! identity and row counts, the frozen cluster root acquired or built once (a
//! cluster applied by the product, the server started over it, the fixture
//! loaded through the server, the server stopped), then per repetition the
//! server started on an empty clone root over that frozen root, a worker
//! driving it, and the server stopped for its peak memory.
//! `gqt_server_process` holds the server's process, and the worker's side is
//! `execute_owned_server_rep_signaled` in `gqt_runner`.

use crate::executable::Executable;
use crate::gqt_case::PlannedGqt;
use crate::gqt_evidence::{OwnedServerInput, RepetitionInputV2};
use crate::gqt_runner::{
    RunExecution, RunOptions, binding, block_on_own_thread, child_environment, failure,
    resolve_product, store_evidence, summarize_wall_clock, validate_sample,
};
use crate::runner::{RunnerError, RunnerResult};
use crate::store::{ClusterBuilt, RunStores, ServerRoot};
use omnigraph_gqt_core::ServerTarget;
use std::path::Path;
use std::time::{Duration, Instant};

/// The actor that applies the cluster, loads the frozen cluster root and runs
/// the workload's own steps against a server the run starts.
const OWNED_SERVER_STEPS_ACTOR: &str = "act-bench-steps";

/// A `--store --server` run: the point's base acquired for its identity and
/// row counts, the frozen cluster root acquired or built once, then per
/// repetition the server started on an empty clone root over it, a worker
/// driving it, and the server stopped for its peak memory.
pub(crate) fn execute_owned_server(
    run: crate::suite::ResolvedRun,
    plan: PlannedGqt,
    options: &RunOptions,
    store_text: &str,
) -> RunnerResult<RunExecution> {
    use crate::gqt_evidence::OWNED_SERVER_GRAPH;
    use crate::gqt_server_process::{
        ServerDeadlines, ServerProcess, apply_cluster, require_released, write_cluster_config,
    };

    if plan.definition.protocol.reset != crate::case::ResetMode::Clone {
        return Err(failure(
            "--store runs a server point at the clone reset level only",
        ));
    }
    let scratch = options
        .scratch_root
        .as_ref()
        .or(options.dataset_cache.as_ref())
        .ok_or_else(|| failure("a run that starts its server requires a scratch directory"))?;
    std::fs::create_dir_all(scratch).map_err(failure)?;
    let scratch = scratch.canonicalize().map_err(failure)?;
    let workspace = tempfile::Builder::new()
        .prefix("gqt-server-")
        .tempdir_in(scratch)
        .map_err(failure)?;
    let worker = crate::runner::stage_bound_worker(
        crate::runner::resolve_bound_worker(
            options
                .worker_executable
                .as_deref()
                .ok_or_else(|| failure("worker executable required"))?,
        )?,
        workspace.path(),
    )?;
    let stores = RunStores::open(store_text, &options.bases, options.content_verified.clone())?;
    let store = stores.store();
    let (environment, observed_backend) =
        store_evidence(&plan.definition.environment.backend, store.location())?;
    let inherited = child_environment();
    let with_home = |home: &Path| -> RunnerResult<Vec<(String, String)>> {
        std::fs::create_dir_all(home).map_err(failure)?;
        let home = home
            .to_str()
            .ok_or_else(|| failure("non-UTF8 scratch path"))?;
        let mut environment = inherited.clone();
        environment.push(("OMNIGRAPH_HOME".to_string(), home.to_string()));
        Ok(environment)
    };
    let product = resolve_product(
        options,
        &with_home(&workspace.path().join("operator-home"))?,
    )?;
    let server = product.server.clone().ok_or_else(|| {
        failure("a server the run starts requires --server without a URL or --server=<path>")
    })?;
    let binding = binding(&plan.dataset, &options.fixture_bindings)?;
    let base = block_on_own_thread(stores.acquire_base(
        &plan.base_build_plan().map_err(failure)?,
        workspace.path(),
        binding,
        options.no_build,
    ))??;
    let bound = plan
        .bind(
            &base.manifest.summary.logical_content_sha256,
            &base.manifest.summary.algorithm,
        )
        .map_err(failure)?;
    let crate::gqt_case::DatasetRecipe::Gqt { source } = &plan.dataset else {
        return Err(failure(
            "a frozen cluster root is loaded from an authored dataset",
        ));
    };
    let dataset = source.parse().map_err(failure)?;
    let fixture = dataset
        .fixture
        .as_ref()
        .ok_or_else(|| failure("dataset requires schema and seed"))?;
    let sessions = plan
        .queries
        .parse()
        .map_err(failure)?
        .measured_block()
        .map_or(0, |block| block.sessions.len());
    let actors: Vec<String> = std::iter::once(OWNED_SERVER_STEPS_ACTOR.to_string())
        .chain((0..sessions).map(|session| format!("act-bench-s{session:02}")))
        .collect();
    let config = workspace.path().join("cluster-config");
    std::fs::create_dir(&config).map_err(failure)?;
    let declaration = write_cluster_config(&config, OWNED_SERVER_GRAPH, &fixture.schema, &actors)?;
    let declaration_sha256 = crate::store::cluster_declaration_sha256(
        &declaration
            .iter()
            .map(|(name, text)| (*name, text.as_str()))
            .collect::<Vec<_>>(),
    )?;
    let delete = |root: &ServerRoot| {
        block_on_own_thread(store.delete_server_root(root)).and_then(|deleted| deleted)
    };
    type Counts = Vec<crate::fixture_reference::GraphTableCountV1>;
    let seeded = |of: fn(&crate::dataset_identity::BranchLogicalV1) -> &Counts| {
        let branches = base.manifest.summary.branches.iter();
        branches
            .flat_map(|branch| {
                of(branch)
                    .iter()
                    .map(|table| omnigraph_gqt_core::SeededTable {
                        branch: branch.name.clone(),
                        table: table.name.clone(),
                        rows: table.rows,
                    })
            })
            .collect::<Vec<_>>()
    };
    let tables = seeded(|branch| &branch.node_tables);
    let edge_tables = seeded(|branch| &branch.edge_tables);
    let fresh_token = || format!("{}{}", ulid::Ulid::new(), ulid::Ulid::new());
    let deadlines = ServerDeadlines::default();
    let redacted = |mut error: RunnerError, tokens: &[(String, String)]| {
        for (_, token) in tokens {
            error.message = crate::gqt_served::redact_error(error.message, Some(token));
        }
        error
    };
    let endpoint = |process: &ServerProcess, tokens: &[(String, String)]| {
        crate::gqt_served::canonical_endpoint(process.url())
            .map(|url| ServerTarget {
                url,
                graph: OWNED_SERVER_GRAPH.to_string(),
                token: Some(tokens[0].1.clone()),
            })
            .map_err(failure)
    };
    let build_cluster_root = |root: &ServerRoot| -> RunnerResult<ClusterBuilt> {
        let logs = workspace.path().join("cluster-build");
        let environment = with_home(&logs.join("home"))?;
        let tokens = vec![(OWNED_SERVER_STEPS_ACTOR.to_string(), fresh_token())];
        let failed = |error: RunnerError| redacted(error, &tokens);
        apply_cluster(
            &Executable::at(&product.path),
            &config,
            root,
            OWNED_SERVER_STEPS_ACTOR,
            &environment,
            deadlines.apply,
        )?;
        let process = ServerProcess::start(
            &Executable::at(&server.path),
            product.measured_commit(),
            root,
            None,
            &tokens,
            &environment,
            &logs,
            deadlines.start,
        )
        .map_err(failed)?;
        let server_logs = process.logs().clone();
        let loaded = endpoint(&process, &tokens).and_then(|target| {
            block_on_own_thread(omnigraph_gqt_core::provision_served(
                &target,
                &dataset,
                &tables,
                &edge_tables,
            ))?
            .map_err(|message| RunnerError::new("fixture_build_failed", message))
        });
        let stopped = process.stop(deadlines.stop);
        match (loaded, stopped) {
            (Ok(()), Ok(_)) => {}
            (Ok(()), Err(mut stop)) => {
                stop.message
                    .push_str(&format!("; server {}", server_logs.tails()));
                return Err(failed(stop));
            }
            (Err(mut error), stopped) => {
                if let Err(stop) = stopped {
                    error.message.push_str(&format!("; {}", stop.message));
                }
                error
                    .message
                    .push_str(&format!("; server {}", server_logs.tails()));
                return Err(failed(error));
            }
        }
        require_released(
            &Executable::at(&product.path),
            root,
            &environment,
            deadlines.apply,
            "the server that loaded the frozen cluster root",
        )?;
        Ok(ClusterBuilt {
            builder_commit: product.measured_commit().map(str::to_owned),
            builder_product_sha256: product.executable_sha256.clone(),
            builder_server_sha256: server.executable_sha256.clone(),
        })
    };
    let cluster = block_on_own_thread(stores.acquire_cluster(
        &base,
        &declaration_sha256,
        options.no_build,
        build_cluster_root,
    ))??;
    let cluster_root = store.server_root(&cluster.root_uri);
    let run_id = ulid::Ulid::new().to_string();
    let mut samples = Vec::new();
    let mut machine = None;
    let mut build = None;
    let mut left = None;
    let acquisition = (|| -> RunnerResult<()> {
        for repetition in 1..=run.repetitions {
            let tokens: Vec<(String, String)> = actors
                .iter()
                .map(|actor| (actor.clone(), fresh_token()))
                .collect();
            let failed = |error: RunnerError| redacted(error, &tokens).with_repetition(repetition);
            let unwritable = |error: std::io::Error| failed(failure(error));
            let root = block_on_own_thread(store.empty_server_root(&run_id, repetition))
                .and_then(|root| root)
                .map_err(failed)?;
            left = Some(root.clone());
            let logs = workspace.path().join(format!("server-{repetition:08}"));
            let environment = with_home(&logs.join("home")).map_err(failed)?;
            let process = ServerProcess::start(
                &Executable::at(&server.path),
                product.measured_commit(),
                &root,
                Some(&cluster_root),
                &tokens,
                &environment,
                &logs,
                deadlines.start,
            )
            .map_err(failed)?;
            let server_logs = process.logs().clone();
            let worker_scratch_root = workspace
                .path()
                .join(format!("worker-scratch-{repetition:08}"));
            std::fs::create_dir(&worker_scratch_root).map_err(unwritable)?;
            let execution = RepetitionInputV2::OwnedServer {
                input: Box::new(OwnedServerInput {
                    target: endpoint(&process, &tokens).map_err(failed)?,
                    session_tokens: tokens[1..].iter().map(|(_, token)| token.clone()).collect(),
                    server_sha256: server.executable_sha256.clone(),
                }),
            };
            let proof = execution
                .proof()
                .map_err(|message| failed(failure(message)))?;
            let observed = crate::gqt_supervisor::supervise_repetition(
                crate::gqt_supervisor::SupervisionInput {
                    worker_executable: Executable::at(&worker.executable),
                    expected_worker_executable_sha256: worker.executable_sha256.clone(),
                    expected_machine: machine.clone(),
                    repetition,
                    repetition_started: Instant::now(),
                    case: bound.clone(),
                    execution,
                    worker_scratch_root: worker_scratch_root.clone(),
                    deadline: plan
                        .definition
                        .protocol
                        .deadline_seconds
                        .map(Duration::from_secs),
                    #[cfg(test)]
                    auxiliary_deadline_override: None,
                },
            );
            let stopped = process.stop(deadlines.stop);
            let (observed, stopped) = match (observed, stopped) {
                (Ok(observed), Ok(stopped)) => (observed, stopped),
                (Ok(_), Err(stop)) => return Err(failed(stop)),
                (Err(mut error), stopped) => {
                    if let Err(stop) = stopped {
                        error.message.push_str(&format!("; {}", stop.message));
                    }
                    error
                        .message
                        .push_str(&format!("; server {}", server_logs.tails()));
                    if crate::dataset_cache::contained(&error) && delete(&root).is_ok() {
                        left = None;
                    }
                    return Err(failed(error));
                }
            };
            let mut sample = observed.sample;
            sample.peak_rss_bytes = Some(stopped.peak_rss_bytes);
            validate_sample(&sample, &bound, repetition, &proof, sample.elapsed_us, true)
                .map_err(failed)?;
            machine = Some(observed.machine);
            build = Some(observed.worker_build);
            samples.push(sample);
            std::fs::remove_dir_all(&worker_scratch_root).map_err(unwritable)?;
            std::fs::remove_dir_all(&logs).map_err(unwritable)?;
            delete(&root).map_err(failed)?;
            left = None;
        }
        block_on_own_thread(stores.verify_cluster_listing(&cluster))??;
        block_on_own_thread(stores.verify_base_once(&base))??;
        Ok(())
    })();
    let acquisition = acquisition.map_err(|mut error| {
        if let Some(root) = &left {
            if let Err(marker) =
                crate::dataset_cache::quarantine_directory(workspace.path(), &error.message)
            {
                error
                    .message
                    .push_str(&format!("; quarantine marker failed: {}", marker.message));
            }
            error.message.push_str(&format!(
                "; clone root {root} and {} are left for inspection",
                workspace.path().display()
            ));
        }
        error
    });
    if left.is_some() {
        let _ = workspace.keep();
    }
    if samples.is_empty() {
        return Err(acquisition
            .err()
            .unwrap_or_else(|| failure("empty acquisition")));
    }
    let wall_clock = summarize_wall_clock(&samples);
    let execution = RunExecution {
        runner_output_version: 1,
        case_id: plan.definition.id.clone(),
        case_path: run.case_path,
        point_id: bound.point_id.clone(),
        point_name: bound.point_name.clone(),
        requested_repetitions: run.repetitions,
        bound,
        build: crate::runner::build_evidence(build.as_ref())?,
        machine: machine.ok_or_else(|| failure("no worker identity"))?,
        environment,
        fixture: None,
        dataset_cache_hit: Some(base.cache_hit && cluster.cache_hit),
        server_receipt: None,
        base: Some(base.manifest),
        cluster: Some(cluster.manifest),
        product: Some(product),
        observed_backend,
        samples,
        wall_clock,
        durable_record: false,
    };
    match acquisition {
        Ok(()) => Ok(execution),
        Err(mut error) => {
            error.context.gqt_partial_run = Some(Box::new(execution));
            Err(error)
        }
    }
}
