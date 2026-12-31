use std::cell::Cell;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    Setup,
    Scenario,
    Teardown,
    ResourceDropped,
    TaskDropped,
}

#[derive(Debug)]
struct DropProbe {
    events: Arc<Mutex<Vec<Event>>>,
    event: Event,
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.events.lock().unwrap().push(self.event);
    }
}

#[derive(Debug)]
struct Resources {
    value: Rc<Cell<u64>>,
    started: tokio::time::Instant,
    lifetime: DropProbe,
}

#[derive(Debug, Default)]
struct Environment {
    events: Arc<Mutex<Vec<Event>>>,
    setup_error: bool,
    teardown_error: bool,
    /// `UniverseProcess::Isolated`: the universe holds Lance's CPU pool as
    /// the GQT runner's worker does.
    isolated: bool,
}

impl Environment {
    fn isolated() -> Self {
        Self {
            isolated: true,
            ..Self::default()
        }
    }
}

impl UniverseEnvironment for Environment {
    type Resources = Resources;

    fn seed(&self) -> u64 {
        42
    }

    fn process(&self) -> UniverseProcess {
        if self.isolated {
            UniverseProcess::Isolated
        } else {
            UniverseProcess::Shared
        }
    }

    async fn setup(&self) -> Result<Resources, String> {
        self.events.lock().unwrap().push(Event::Setup);
        let resources = Resources {
            value: Rc::new(Cell::new(0)),
            started: tokio::time::Instant::now(),
            lifetime: DropProbe {
                events: self.events.clone(),
                event: Event::ResourceDropped,
            },
        };
        tokio::time::sleep(Duration::from_millis(7)).await;
        if self.setup_error {
            return Err("setup failed".into());
        }
        Ok(resources)
    }

    async fn teardown(&self, resources: &mut Resources) -> Result<(), String> {
        self.events.lock().unwrap().push(Event::Teardown);
        assert_eq!(resources.value.get(), 1);
        tokio::time::sleep(Duration::from_millis(5)).await;
        if self.teardown_error {
            Err("teardown failed".into())
        } else {
            Ok(())
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Outcome {
    Pass,
    Error,
    Panic,
    SpawnLocal,
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
    workload_seed: u64,
    setup_elapsed: Duration,
    scenario_elapsed: Duration,
}

#[derive(Debug, PartialEq, Eq)]
struct ScenarioPanic(u64);

impl UniverseScenario<Resources> for Outcome {
    type Output = Result<Observation, String>;

    async fn run(&self, resources: &mut Resources, workload_seed: u64) -> Self::Output {
        resources
            .lifetime
            .events
            .lock()
            .unwrap()
            .push(Event::Scenario);
        resources.value.set(resources.value.get() + 1);
        let setup_elapsed = resources.started.elapsed();
        tokio::time::sleep(Duration::from_millis(11)).await;
        match self {
            Self::Pass => {}
            Self::Error => return Err("scenario failed".into()),
            Self::Panic => std::panic::panic_any(ScenarioPanic(71)),
            Self::SpawnLocal => {
                let probe = DropProbe {
                    events: resources.lifetime.events.clone(),
                    event: Event::TaskDropped,
                };
                let value = resources.value.clone();
                let (started, ready) = tokio::sync::oneshot::channel();
                tokio::task::spawn_local(async move {
                    let _probe = probe;
                    let _value = value;
                    started.send(()).unwrap();
                    std::future::pending::<()>().await;
                });
                ready.await.unwrap();
            }
        }
        Ok(Observation {
            workload_seed,
            setup_elapsed,
            scenario_elapsed: resources.started.elapsed() - setup_elapsed,
        })
    }
}

#[test]
#[serial_test::serial]
fn partial_setup_failure_drops_resources_without_running_scenario() {
    let environment = Environment {
        setup_error: true,
        ..Default::default()
    };
    let run = run_universe(&environment, &Outcome::Pass);
    assert_eq!(run.phase, UniversePhase::Setup);
    assert_eq!(run.result.unwrap().unwrap_err(), "setup failed");
    run.cleanup.unwrap().unwrap();
    assert_eq!(
        *environment.events.lock().unwrap(),
        [Event::Setup, Event::ResourceDropped]
    );
}

#[test]
#[serial_test::serial]
fn non_send_resources_survive_until_async_teardown() {
    let environment = Environment::default();
    let run = run_universe(&environment, &Outcome::Pass);
    assert_eq!(run.phase, UniversePhase::Scenario);
    run.result.unwrap().unwrap().unwrap();
    run.cleanup.unwrap().unwrap();
    assert_eq!(
        *environment.events.lock().unwrap(),
        [
            Event::Setup,
            Event::Scenario,
            Event::Teardown,
            Event::ResourceDropped,
        ]
    );
}

#[test]
#[serial_test::serial]
fn setup_and_scenario_share_virtual_time_and_preserve_seed_derivation() {
    let environment = Environment::default();
    let first = run_universe(&environment, &Outcome::Pass);
    first.cleanup.unwrap().unwrap();
    let first = first.result.unwrap().unwrap().unwrap();
    let second = run_universe(&environment, &Outcome::Pass);
    second.cleanup.unwrap().unwrap();
    assert_eq!(first, second.result.unwrap().unwrap().unwrap());
    assert_eq!(
        first,
        Observation {
            workload_seed: 5_139_283_748_462_763_858,
            setup_elapsed: Duration::from_millis(7),
            scenario_elapsed: Duration::from_millis(11),
        }
    );
}

#[test]
#[serial_test::serial]
fn scenario_panic_preserves_payload_and_still_tears_down() {
    let environment = Environment::default();
    let run = run_universe(&environment, &Outcome::Panic);
    assert_eq!(run.phase, UniversePhase::Scenario);
    let panic = run.result.unwrap_err();
    assert_eq!(
        panic.downcast_ref::<ScenarioPanic>(),
        Some(&ScenarioPanic(71))
    );
    run.cleanup.unwrap().unwrap();
    assert_eq!(
        *environment.events.lock().unwrap(),
        [
            Event::Setup,
            Event::Scenario,
            Event::Teardown,
            Event::ResourceDropped,
        ]
    );
}

#[test]
#[serial_test::serial]
fn scenario_and_teardown_failures_are_both_retained() {
    let environment = Environment {
        teardown_error: true,
        ..Default::default()
    };
    let run = run_universe(&environment, &Outcome::Error);
    assert_eq!(run.phase, UniversePhase::Scenario);
    assert_eq!(run.result.unwrap().unwrap().unwrap_err(), "scenario failed");
    assert_eq!(run.cleanup.unwrap().unwrap_err(), "teardown failed");
    assert_eq!(
        environment.events.lock().unwrap().last(),
        Some(&Event::ResourceDropped)
    );
}

#[test]
#[serial_test::serial]
fn pending_local_tasks_drop_before_universe_returns() {
    let environment = Environment::default();
    let run = run_universe(&environment, &Outcome::SpawnLocal);
    run.result.unwrap().unwrap().unwrap();
    run.cleanup.unwrap().unwrap();
    assert_eq!(
        *environment.events.lock().unwrap(),
        [
            Event::Setup,
            Event::Scenario,
            Event::Teardown,
            Event::TaskDropped,
            Event::ResourceDropped,
        ]
    );
}

/// One job on Lance's CPU pool that takes 20 ms of wall time, beside a future
/// with 50 one-millisecond sleeps pending on the paused clock.
#[derive(Clone, Copy, Debug)]
enum LanceCpuJob {
    /// The job awaited the way the engine awaits one.
    Awaited,
    /// The job's caller under `atomic_lance_cpu`, beside a future that acts on
    /// its first poll.
    Atomic,
}

#[derive(Debug, PartialEq, Eq)]
struct JobSeen {
    took: Duration,
    order: Vec<&'static str>,
}

impl UniverseScenario<Resources> for LanceCpuJob {
    type Output = JobSeen;

    async fn run(&self, resources: &mut Resources, _workload_seed: u64) -> JobSeen {
        resources.value.set(resources.value.get() + 1);
        let order = std::cell::RefCell::new(Vec::new());
        let started = tokio::time::Instant::now();
        let job = async {
            lance_core::utils::tokio::spawn_cpu(|| {
                std::thread::sleep(Duration::from_millis(20));
                Ok::<_, std::convert::Infallible>(())
            })
            .await
            .unwrap_or_else(|never| match never {});
            order.borrow_mut().push("job");
            started.elapsed()
        };
        let other = async {
            order.borrow_mut().push("other");
            for _ in 0..50 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let (took, ()) = match self {
            Self::Awaited => futures::join!(job, other),
            Self::Atomic => futures::join!(atomic_lance_cpu(job), other),
        };
        JobSeen {
            took,
            order: order.into_inner(),
        }
    }
}

fn takes_no_virtual_time(environment: &Environment) {
    let run = run_universe(environment, &LanceCpuJob::Awaited);
    run.cleanup.unwrap().unwrap();
    assert_eq!(run.result.unwrap().unwrap().took, Duration::ZERO);
}

fn caller_goes_on_first(environment: &Environment) {
    let run = run_universe(environment, &LanceCpuJob::Atomic);
    run.cleanup.unwrap().unwrap();
    assert_eq!(
        run.result.unwrap().unwrap(),
        JobSeen {
            took: Duration::ZERO,
            order: vec!["job", "other"],
        }
    );
}

/// The clock is the model's alone: a job on Lance's CPU pool takes no virtual
/// time, however many sleeps end while it runs.
#[test]
#[serial_test::serial]
fn lance_cpu_job_takes_no_virtual_time() {
    takes_no_virtual_time(&Environment::default());
}

/// The same with the pool held, as the GQT runner's worker holds it.
#[test]
#[serial_test::serial]
fn lance_cpu_job_takes_no_virtual_time_in_an_isolated_process() {
    takes_no_virtual_time(&Environment::isolated());
}

/// A call onto Lance's CPU pool is atomic under the paused clock: its caller
/// goes on before the next future is polled, whenever the job ends.
#[test]
#[serial_test::serial]
fn lance_cpu_caller_goes_on_before_the_next_future_is_polled() {
    caller_goes_on_first(&Environment::default());
}

/// The same with the pool held.
#[test]
#[serial_test::serial]
fn lance_cpu_caller_goes_on_first_in_an_isolated_process() {
    caller_goes_on_first(&Environment::isolated());
}

/// A job queued while the universe's thread works for 20 ms of wall time,
/// which reports whether that work was still going on when it ran.
#[derive(Clone, Copy, Debug)]
struct JobWhileBusy;

impl UniverseScenario<Resources> for JobWhileBusy {
    type Output = bool;

    async fn run(&self, resources: &mut Resources, _workload_seed: u64) -> bool {
        resources.value.set(resources.value.get() + 1);
        let busy = Arc::new(AtomicBool::new(true));
        let seen = Arc::clone(&busy);
        let job = lance_core::utils::tokio::spawn_cpu(move || {
            Ok::<_, std::convert::Infallible>(seen.load(Ordering::SeqCst))
        });
        let until = std::time::Instant::now() + Duration::from_millis(20);
        while std::time::Instant::now() < until {
            std::hint::spin_loop();
        }
        busy.store(false, Ordering::SeqCst);
        job.await.unwrap_or_else(|never| match never {})
    }
}

/// Twenty 2 ms Lance jobs, each from a task of the universe's own blocking pool
/// as an operator's body submits one. A task waits for its handle's first poll.
/// Counts the jobs ended at the next poll: a job no hook waited for still runs.
#[derive(Clone, Copy, Debug)]
struct JobsFromBlockingPool;

impl UniverseScenario<Resources> for JobsFromBlockingPool {
    type Output = usize;

    async fn run(&self, resources: &mut Resources, _workload_seed: u64) -> usize {
        resources.value.set(resources.value.get() + 1);
        let mut ended = 0;
        for _ in 0..20 {
            let (release, gate) = std::sync::mpsc::channel::<()>();
            let mut blocking = tokio::task::spawn_blocking(move || {
                let _ = gate.recv();
                lance_core::utils::tokio::spawn_cpu(|| {
                    std::thread::sleep(Duration::from_millis(2));
                    Ok::<(), std::convert::Infallible>(())
                })
            });
            let mut release = Some(release);
            let job = std::future::poll_fn(|cx| {
                let polled = std::pin::Pin::new(&mut blocking).poll(cx);
                drop(release.take());
                polled
            })
            .await
            .expect("the blocking task ran");
            let mut job = Box::pin(job);
            if futures::poll!(job.as_mut()).is_ready() {
                ended += 1;
            } else {
                job.await.unwrap_or_else(|never| match never {});
            }
        }
        ended
    }
}

fn jobs_from_the_blocking_pool_have_ended(environment: &Environment) {
    let run = run_universe(environment, &JobsFromBlockingPool);
    run.cleanup.unwrap().unwrap();
    assert_eq!(run.result.unwrap().unwrap(), 20);
}

/// A job a blocking task of the universe's own runtime submitted has ended by
/// the time the universe polls again: the hooks wait for that pool first.
#[test]
#[serial_test::serial]
fn lance_cpu_job_from_the_blocking_pool_has_ended_at_the_next_poll() {
    jobs_from_the_blocking_pool_have_ended(&Environment::default());
}

/// The same with the pool held.
#[test]
#[serial_test::serial]
fn lance_cpu_job_from_the_blocking_pool_has_ended_in_an_isolated_process() {
    jobs_from_the_blocking_pool_have_ended(&Environment::isolated());
}

/// In an isolated process the pool is held, so a job runs only while the
/// universe's thread is stopped: queued during a poll, it sees that poll over.
#[test]
#[serial_test::serial]
fn lance_cpu_job_runs_only_while_an_isolated_universe_waits() {
    let run = run_universe(&Environment::isolated(), &JobWhileBusy);
    run.cleanup.unwrap().unwrap();
    assert!(
        !run.result.unwrap().unwrap(),
        "the job ran beside the universe's thread"
    );
}
