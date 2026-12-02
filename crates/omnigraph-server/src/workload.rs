//! Immediate admission for bounded server-owned operations and request bodies.
//!
//! One mutex checks and changes aggregate and per-actor counters together.
//! Guards move with operation ownership; disconnect cannot recycle their count
//! or retained-input allowance. Read and write input have independent capacity.
//! Ingress leases are shared by collection and the operation that receives its
//! bytes, and release only with their last owner.
//! These counters bound named server resources, not engine memory or native I/O.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

pub const DEFAULT_PER_ACTOR_INFLIGHT_MAX: u32 = 16;
pub const DEFAULT_PER_ACTOR_BYTES_MAX: u64 = 4 * 1024 * 1024 * 1024;
pub const DEFAULT_GLOBAL_INFLIGHT_MAX: u32 = 64;
pub const DEFAULT_GLOBAL_BYTES_MAX: u64 = 256 * 1024 * 1024;
pub const DEFAULT_ACTIVE_ACTORS_MAX: usize = 1024;
pub const DEFAULT_INGRESS_INFLIGHT_MAX: u32 = 64;
pub const DEFAULT_INGRESS_BYTES_MAX: u64 = 256 * 1024 * 1024;
pub const DEFAULT_READ_INGRESS_INFLIGHT_MAX: u32 = 64;
pub const DEFAULT_READ_INGRESS_BYTES_MAX: u64 = 64 * 1024 * 1024;
pub const DEFAULT_BODY_TIMEOUT_SECONDS: u64 = 30;
/// What kind of work holds compute weight. A class is what the work is, not
/// who asked: *interactive* work is an operation a caller waits on (a read query,
/// a mutation, a load, a merge); *batch* work is long, large and not waited on
/// at the speed of an agent step (`optimize` and the index builds it runs,
/// `export`, a change baseline).
///
/// The classes differ in rows of one table and in nothing else:
/// [`ComputeClass::admission_wait`] (interactive is refused at once, batch waits a
/// bounded time), [`ComputeClass::reserves_while_queued`] (a class that waits
/// holds back, against the classes that do not, what its first waiter needs, so
/// a waiter cannot be starved by a stream of arrivals that never leave a gap)
/// and the capacity each takes from the settings
/// ([`WorkloadLimits::class_cap`]). A unit is one core claimed: a interactive
/// operation claims one, a batch operation the cores it may occupy; the weight is
/// a claim and never a measurement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ComputeClass {
    Interactive,
    Batch,
}

/// How long a batch operation waits for weight before it is refused. Bounded
/// because an unbounded wait cannot be told from a hang (the research in
/// `docs/dev/` names tower's `ConcurrencyLimit` as that failure); short
/// because the waiter is a request whose caller holds a connection.
pub const BATCH_ADMISSION_WAIT: Duration = Duration::from_secs(10);

impl ComputeClass {
    /// The longest an operation of this class waits for compute weight:
    /// interactive is refused at once (E5: a server over its load refuses and says
    /// when to try again), batch waits its turn for the given bound.
    pub const fn admission_wait(self, batch_wait: Duration) -> Duration {
        match self {
            Self::Interactive => Duration::ZERO,
            Self::Batch => batch_wait,
        }
    }

    /// Whether the first waiter of this class holds back what it needs from the
    /// classes that do not wait. The one rule that gives a waiting class a floor
    /// under sustained load of the others: as running work finishes, its units
    /// are kept for the waiter and not taken by the next arrival.
    pub const fn reserves_while_queued(self) -> bool {
        matches!(self, Self::Batch)
    }

    const fn index(self) -> usize {
        match self {
            Self::Interactive => 0,
            Self::Batch => 1,
        }
    }

    /// The setting that governs this class's capacity: `cpu_claim_cores` for
    /// the class bounded by the total alone, `batch_cpu_claim_cores` for the
    /// class with its own share.
    pub const fn setting(self) -> &'static str {
        match self {
            Self::Interactive => "cpu_claim_cores",
            Self::Batch => "batch_cpu_claim_cores",
        }
    }

    /// The wire name of the class in a typed refusal.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Batch => "batch",
        }
    }
}

/// The typed facts of a compute refusal: which class refused, the capacity it
/// holds, how long the operation waited, and when to come back, estimated from
/// the recent time operations of that class held their weight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ComputeRefusal {
    pub class: ComputeClass,
    /// The class capacity; `0` is a class that admits nothing.
    pub cap: u32,
    /// What the refusing class held when it refused, in cores claimed.
    pub held: u64,
    /// What the operation asked for, in cores claimed.
    pub requested: u32,
    pub waited: Duration,
    /// When to come back; `None` when no retry can succeed until the operator
    /// changes the configuration (a batch class of capacity `0`), so a client
    /// that follows it is never sent in a loop.
    pub retry_after: Option<Duration>,
    /// The total was not full: the units that were free are held for a waiting
    /// batch operation.
    pub held_back: bool,
}

impl std::fmt::Display for ComputeRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.held_back {
            return write!(
                f,
                "compute operations in flight are at the limit of {} or held for a waiting batch operation; the operation did not start",
                self.cap
            );
        }
        match (self.class, self.cap) {
            (ComputeClass::Interactive, cap) => write!(
                f,
                "compute operations in flight are at the limit of {cap}; the operation did not start"
            ),
            (ComputeClass::Batch, 0) => write!(
                f,
                "batch compute operations are not admitted: the batch limit is 0 (set `batch_cpu_claim_cores`); the operation did not start"
            ),
            (ComputeClass::Batch, cap) => write!(
                f,
                "batch compute operations in flight are at the limit of {cap}; the operation did not start"
            ),
        }
    }
}

/// The prefix of a refused recorded run's reason, stable like the other
/// bracketed codes of the operation record.
pub const BATCH_CPU_UNAVAILABLE: &str = "[batch_cpu_unavailable]";

/// The prefix of a run refused because the batch class admits nothing (a budget
/// of one, `batch_cpu_claim_cores` unset): no retry succeeds until the operator
/// sets the limit, so it is a different code from a refusal worth retrying.
pub const BATCH_CPU_DISABLED: &str = "[batch_cpu_disabled]";

/// The compute weight of one operation: its class and its units. A unit is one
/// core of the process budget, so a weight is a claim on cores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ComputeWeight {
    pub class: ComputeClass,
    pub units: u32,
}

impl ComputeWeight {
    /// Cheap work (a branch list, a health check, a blob read): never counted.
    pub const NONE: Self = Self {
        class: ComputeClass::Interactive,
        units: 0,
    };
    /// An operation that runs a scan, a decode or a publication: a read query,
    /// a mutation, a load or a merge.
    pub const OPERATION: Self = Self {
        class: ComputeClass::Interactive,
        units: 1,
    };
    /// An export or a change baseline: one sequential scan and serialization,
    /// held for as long as the caller reads the stream.
    pub const EXPORT: Self = Self {
        class: ComputeClass::Batch,
        units: 1,
    };

    /// Batch work that can occupy `cores` cores: at least one. A request above
    /// the class capacity is granted the capacity and runs alone (the oversize
    /// rule of Lance's partition budget and of designs that run with fewer workers),
    /// never refused for ever.
    pub const fn batch(cores: u32) -> Self {
        Self {
            class: ComputeClass::Batch,
            units: if cores == 0 { 1 } else { cores },
        }
    }
}

/// The weight of one operation in the units of [`ComputeWeight`], kept for the
/// call sites that admit a plain operation.
pub const COMPUTE_WEIGHT_OPERATION: ComputeWeight = ComputeWeight::OPERATION;
pub const MAX_BODY_TIMEOUT_SECONDS: u64 = 24 * 60 * 60;

/// Immutable process-wide limits. Zero capacity deliberately refuses that lane.
#[derive(Clone, Debug)]
pub struct WorkloadLimits {
    pub per_actor_inflight_max: u32,
    pub per_actor_bytes_max: u64,
    pub global_inflight_max: u32,
    pub global_bytes_max: u64,
    pub active_actor_max: usize,
    /// Write request input, retained through the last operation/response owner.
    pub ingress_inflight_max: u32,
    pub ingress_bytes_max: u64,
    /// Body-bearing read input; bodyless reads use only the response observer.
    pub read_ingress_inflight_max: u32,
    pub read_ingress_bytes_max: u64,
    pub body_timeout: Duration,
    /// The `cpu_claim_cores` setting: the compute weight in flight at
    /// once, in cores claimed, `None` for unlimited. Each read query, mutation,
    /// load and merge claims [`COMPUTE_WEIGHT_OPERATION`] (one core); batch work
    /// claims the cores it may occupy; cheap work claims 0 and is never refused
    /// by this row. A claim, not a measurement, and not per actor: one actor can
    /// hold every unit, and a write holds its unit from admission, through the
    /// wait for its branch's turn, to completion.
    pub cpu_claim_cores: Option<u32>,
    /// The `batch_cpu_claim_cores` setting: the most weight batch operations hold at
    /// once, `None` for the derived share ([`WorkloadLimits::batch_cap`]).
    pub batch_cpu_claim_cores: Option<u32>,
    /// How long a batch operation waits for compute weight before it is refused
    /// ([`BATCH_ADMISSION_WAIT`]); not a setting, so a test can shorten it.
    pub batch_admission_wait: Duration,
}

impl WorkloadLimits {
    /// The most compute weight one class holds at once, `None` for no limit.
    /// Interactive is bounded by the total alone, so it keeps `total - batch` units
    /// whatever batch does and may borrow what batch leaves idle. Batch takes the
    /// explicit setting, else half the total rounded down, and never more than
    /// the total. A total of one therefore derives a batch capacity of `0`: batch
    /// is not admitted and no `optimize` can leave every read refused; an
    /// operator who wants one to run sets `batch_cpu_claim_cores`, and that run then
    /// takes the whole budget.
    pub fn class_cap(&self, class: ComputeClass) -> Option<u32> {
        match class {
            ComputeClass::Interactive => self.cpu_claim_cores,
            ComputeClass::Batch => match (self.batch_cpu_claim_cores, self.cpu_claim_cores) {
                (Some(batch), Some(total)) => Some(batch.min(total)),
                (Some(batch), None) => Some(batch),
                (None, Some(total)) => Some(total / 2),
                (None, None) => None,
            },
        }
    }
}

impl Default for WorkloadLimits {
    fn default() -> Self {
        Self {
            per_actor_inflight_max: DEFAULT_PER_ACTOR_INFLIGHT_MAX,
            per_actor_bytes_max: DEFAULT_PER_ACTOR_BYTES_MAX,
            global_inflight_max: DEFAULT_GLOBAL_INFLIGHT_MAX,
            global_bytes_max: DEFAULT_GLOBAL_BYTES_MAX,
            active_actor_max: DEFAULT_ACTIVE_ACTORS_MAX,
            ingress_inflight_max: DEFAULT_INGRESS_INFLIGHT_MAX,
            ingress_bytes_max: DEFAULT_INGRESS_BYTES_MAX,
            read_ingress_inflight_max: DEFAULT_READ_INGRESS_INFLIGHT_MAX,
            read_ingress_bytes_max: DEFAULT_READ_INGRESS_BYTES_MAX,
            body_timeout: Duration::from_secs(DEFAULT_BODY_TIMEOUT_SECONDS),
            cpu_claim_cores: None,
            batch_cpu_claim_cores: None,
            batch_admission_wait: BATCH_ADMISSION_WAIT,
        }
    }
}

/// A refusal occurs before acquiring any operation or ingress capacity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RejectReason {
    InFlightCountExceeded {
        cap: u32,
    },
    ByteBudgetExceeded {
        cap: u64,
        attempted: u64,
    },
    GlobalInFlightCountExceeded {
        cap: u32,
    },
    GlobalByteBudgetExceeded {
        cap: u64,
        attempted: u64,
    },
    ActiveActorLimitExceeded {
        cap: usize,
    },
    IngressInFlightCountExceeded {
        cap: u32,
    },
    IngressByteBudgetExceeded {
        cap: u64,
        attempted: u64,
    },
    ReadIngressInFlightCountExceeded {
        cap: u32,
    },
    ReadIngressByteBudgetExceeded {
        cap: u64,
        attempted: u64,
    },
    /// The compute weight in flight is at a class capacity, after the bounded
    /// wait the class allows (none for interactive).
    ComputeExceeded(ComputeRefusal),
    /// A caller attempted to grow a precollection lease using `shrink`.
    IngressReservationExceeded {
        reserved: u64,
        attempted: u64,
    },
}

impl std::fmt::Display for RejectReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InFlightCountExceeded { cap } => {
                write!(f, "actor in-flight count cap {cap} exceeded")
            }
            Self::ByteBudgetExceeded { cap, attempted } => write!(
                f,
                "actor byte budget exceeded: would use {attempted} bytes against cap {cap}"
            ),
            Self::GlobalInFlightCountExceeded { cap } => {
                write!(f, "global operation count cap {cap} exceeded")
            }
            Self::GlobalByteBudgetExceeded { cap, attempted } => write!(
                f,
                "global operation input budget exceeded: would use {attempted} bytes against cap {cap}"
            ),
            Self::ActiveActorLimitExceeded { cap } => {
                write!(f, "active actor count cap {cap} exceeded")
            }
            Self::IngressInFlightCountExceeded { cap } => {
                write!(f, "write ingress count cap {cap} exceeded")
            }
            Self::IngressByteBudgetExceeded { cap, attempted } => write!(
                f,
                "write ingress byte budget exceeded: would reserve {attempted} bytes against cap {cap}"
            ),
            Self::ReadIngressInFlightCountExceeded { cap } => {
                write!(f, "read ingress count cap {cap} exceeded")
            }
            Self::ReadIngressByteBudgetExceeded { cap, attempted } => write!(
                f,
                "read ingress byte budget exceeded: would reserve {attempted} bytes against cap {cap}"
            ),
            Self::ComputeExceeded(refusal) => write!(f, "{refusal}"),
            Self::IngressReservationExceeded {
                reserved,
                attempted,
            } => write!(
                f,
                "ingress lease cannot grow from {reserved} to {attempted} bytes"
            ),
        }
    }
}

#[derive(Debug, Default)]
struct ActorState {
    count: u64,
    bytes: u64,
}

#[derive(Debug, Default)]
struct State {
    actors: HashMap<Arc<str>, ActorState>,
    operation_count: u64,
    operation_bytes: u64,
    compute_count: u64,
    /// The part of `compute_count` held by batch work.
    batch_compute_count: u64,
    /// Batch operations waiting for weight, oldest first: only the head may
    /// take it, so a heavy waiter is not passed by light ones.
    batch_queue: std::collections::VecDeque<(u64, u32)>,
    /// How long guards of each class held their weight, for a refusal's retry
    /// estimate.
    holds: [HoldTimes; 2],
    next_ticket: u64,
    write_ingress: IngressState,
    read_ingress: IngressState,
}

/// An exponentially weighted mean of hold times, in seconds.
#[derive(Debug, Default, Clone, Copy)]
struct HoldTimes {
    samples: u64,
    mean_seconds: f64,
}

impl HoldTimes {
    fn record(&mut self, held: Duration) {
        let sample = held.as_secs_f64();
        self.mean_seconds = if self.samples == 0 {
            sample
        } else {
            0.7 * self.mean_seconds + 0.3 * sample
        };
        self.samples += 1;
    }
}

#[derive(Debug, Default)]
struct IngressState {
    count: u64,
    bytes: u64,
}

#[derive(Debug, Clone, Copy)]
enum IngressLane {
    Read,
    Write,
}

impl State {
    fn ingress_mut(&mut self, lane: IngressLane) -> &mut IngressState {
        match lane {
            IngressLane::Read => &mut self.read_ingress,
            IngressLane::Write => &mut self.write_ingress,
        }
    }
}

#[derive(Debug)]
struct Inner {
    limits: WorkloadLimits,
    state: Mutex<State>,
    /// Woken when compute weight is released or the head of the batch queue
    /// changes.
    released: tokio::sync::Notify,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WorkloadSnapshot {
    pub operation_count: u64,
    pub operation_bytes: u64,
    /// Compute weight held.
    pub compute_count: u64,
    /// The part of `compute_count` held by batch work.
    pub batch_compute_count: u64,
    /// Batch operations waiting for weight.
    pub batch_waiting: usize,
    pub active_actors: usize,
    /// Retained write inputs.
    pub ingress_count: u64,
    pub ingress_bytes: u64,
    /// Retained read inputs; excludes bodyless reads.
    pub read_ingress_count: u64,
    pub read_ingress_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct WorkloadController {
    inner: Arc<Inner>,
}

impl WorkloadController {
    /// Preserve the focused per-actor constructor; aggregate limits use defaults.
    pub fn new(inflight_cap: u32, byte_cap: u64) -> Self {
        Self::with_limits(WorkloadLimits {
            per_actor_inflight_max: inflight_cap,
            per_actor_bytes_max: byte_cap,
            ..WorkloadLimits::default()
        })
    }

    pub fn with_limits(mut limits: WorkloadLimits) -> Self {
        if limits.body_timeout > Duration::from_secs(MAX_BODY_TIMEOUT_SECONDS) {
            tracing::warn!(
                env = "OMNIGRAPH_BODY_TIMEOUT_SECONDS",
                value = ?limits.body_timeout,
                maximum = MAX_BODY_TIMEOUT_SECONDS,
                default = DEFAULT_BODY_TIMEOUT_SECONDS,
                "body timeout exceeds the supported maximum, using default"
            );
            limits.body_timeout = Duration::from_secs(DEFAULT_BODY_TIMEOUT_SECONDS);
        }
        if let Some(total) = limits.cpu_claim_cores {
            match limits.class_cap(ComputeClass::Batch) {
                Some(0) => tracing::warn!(
                    cpu_claim_cores = total,
                    "batch compute operations (optimize, export, changes baseline) are not admitted: the derived batch limit is 0; set OMNIGRAPH_BATCH_CPU_CLAIM_CORES to admit them"
                ),
                Some(batch) if batch >= total => tracing::warn!(
                    cpu_claim_cores = total,
                    batch_cpu_claim_cores = batch,
                    "batch compute operations may take the whole compute budget: reads, mutations, loads and merges keep no reserve"
                ),
                _ => {}
            }
        }
        Self {
            inner: Arc::new(Inner {
                limits,
                state: Mutex::new(State::default()),
                released: tokio::sync::Notify::new(),
            }),
        }
    }

    /// Invalid environment values retain the existing warn-and-default behavior.
    pub fn from_env() -> Self {
        Self::with_limits(WorkloadLimits {
            per_actor_inflight_max: parse_env_u32(
                "OMNIGRAPH_PER_ACTOR_INFLIGHT_MAX",
                DEFAULT_PER_ACTOR_INFLIGHT_MAX,
            ),
            per_actor_bytes_max: parse_env_u64(
                "OMNIGRAPH_PER_ACTOR_BYTES_MAX",
                DEFAULT_PER_ACTOR_BYTES_MAX,
            ),
            global_inflight_max: parse_env_u32(
                "OMNIGRAPH_GLOBAL_INFLIGHT_MAX",
                DEFAULT_GLOBAL_INFLIGHT_MAX,
            ),
            global_bytes_max: parse_env_u64("OMNIGRAPH_GLOBAL_BYTES_MAX", DEFAULT_GLOBAL_BYTES_MAX),
            active_actor_max: parse_env_u32(
                "OMNIGRAPH_ACTIVE_ACTORS_MAX",
                DEFAULT_ACTIVE_ACTORS_MAX as u32,
            ) as usize,
            ingress_inflight_max: parse_env_u32(
                "OMNIGRAPH_INGRESS_INFLIGHT_MAX",
                DEFAULT_INGRESS_INFLIGHT_MAX,
            ),
            ingress_bytes_max: parse_env_u64(
                "OMNIGRAPH_INGRESS_BYTES_MAX",
                DEFAULT_INGRESS_BYTES_MAX,
            ),
            read_ingress_inflight_max: parse_env_u32(
                "OMNIGRAPH_READ_INGRESS_INFLIGHT_MAX",
                DEFAULT_READ_INGRESS_INFLIGHT_MAX,
            ),
            read_ingress_bytes_max: parse_env_u64(
                "OMNIGRAPH_READ_INGRESS_BYTES_MAX",
                DEFAULT_READ_INGRESS_BYTES_MAX,
            ),
            body_timeout: Duration::from_secs(parse_env_u64(
                "OMNIGRAPH_BODY_TIMEOUT_SECONDS",
                DEFAULT_BODY_TIMEOUT_SECONDS,
            )),
            // An invalid value refuses startup through `ProcessDefaults`; the
            // limit here is the same row, or none.
            cpu_claim_cores: omnigraph::settings::from_env()
                .ok()
                .and_then(|(settings, _)| settings.cpu_claim_cores())
                .map(std::num::NonZeroU32::get),
            batch_cpu_claim_cores: omnigraph::settings::from_env()
                .ok()
                .and_then(|(settings, _)| settings.batch_cpu_claim_cores())
                .map(std::num::NonZeroU32::get),
            batch_admission_wait: BATCH_ADMISSION_WAIT,
        })
    }

    pub fn with_defaults() -> Self {
        Self::with_limits(WorkloadLimits::default())
    }

    pub fn limits(&self) -> &WorkloadLimits {
        &self.inner.limits
    }

    pub fn snapshot(&self) -> WorkloadSnapshot {
        let state = locked(&self.inner.state);
        WorkloadSnapshot {
            operation_count: state.operation_count,
            operation_bytes: state.operation_bytes,
            compute_count: state.compute_count,
            batch_compute_count: state.batch_compute_count,
            batch_waiting: state.batch_queue.len(),
            active_actors: state.actors.len(),
            ingress_count: state.write_ingress.count,
            ingress_bytes: state.write_ingress.bytes,
            read_ingress_count: state.read_ingress.count,
            read_ingress_bytes: state.read_ingress.bytes,
        }
    }

    /// Reserve counts and input bytes atomically, without queuing or partial charge.
    pub fn try_admit(
        &self,
        actor_id: &Arc<str>,
        est_bytes: u64,
    ) -> Result<AdmissionGuard, RejectReason> {
        self.try_admit_with(actor_id, est_bytes, ComputeWeight::NONE)
    }

    /// [`try_admit`](Self::try_admit) with a compute weight, taken in the same
    /// step as the count and byte reservations, so no operation is half
    /// admitted. A weight of 0 is `try_admit`. It never waits: a write that
    /// holds a branch for its turn is interactive work, refused at once.
    pub fn try_admit_weighted(
        &self,
        actor_id: &Arc<str>,
        est_bytes: u64,
        compute: ComputeWeight,
    ) -> Result<AdmissionGuard, RejectReason> {
        self.try_admit_with(actor_id, est_bytes, compute)
    }

    /// Compute weight alone, for a read, which has no other admission, and
    /// without waiting, whatever the class. The weight is released when the
    /// guard drops, with the work it covers.
    pub fn try_compute(&self, weight: ComputeWeight) -> Result<AdmissionGuard, RejectReason> {
        let mut state = locked(&self.inner.state);
        let granted = self.take_compute(&mut state, weight, false)?;
        Ok(self.guard(None, granted))
    }

    fn guard(&self, charge: Option<ActorCharge>, compute: ComputeWeight) -> AdmissionGuard {
        AdmissionGuard {
            inner: Arc::clone(&self.inner),
            charge,
            compute,
            granted_at: std::time::Instant::now(),
        }
    }

    /// Compute weight under the class's admission policy
    /// ([`ComputeClass::admission_wait`]): interactive is refused at once; batch
    /// joins a first-in first-out queue and waits at most that long for its
    /// turn and its weight, then is refused. Dropping the future leaves the
    /// queue. With no limit on the class this is [`try_compute`](Self::try_compute)
    /// and touches no queue.
    pub async fn compute(&self, weight: ComputeWeight) -> Result<AdmissionGuard, RejectReason> {
        self.compute_within(
            weight,
            weight
                .class
                .admission_wait(self.limits().batch_admission_wait),
        )
        .await
    }

    /// [`compute`](Self::compute) with the wait given: the one place the policy
    /// is applied, so a test can shorten it.
    async fn compute_within(
        &self,
        weight: ComputeWeight,
        wait: Duration,
    ) -> Result<AdmissionGuard, RejectReason> {
        let cap = self.limits().class_cap(weight.class);
        if weight.units == 0 || cap.is_none() || wait.is_zero() {
            return self.try_compute(weight);
        }
        if cap == Some(0) {
            // A class that admits nothing refuses at once: no wait can help.
            let state = locked(&self.inner.state);
            return Err(self.refusal(&state, weight.class, 0, weight.units, Duration::ZERO));
        }
        let units = weight.units.min(cap.unwrap_or(u32::MAX));
        let deadline = tokio::time::Instant::now() + wait;
        let started = tokio::time::Instant::now();
        let mut ticket = {
            let mut state = locked(&self.inner.state);
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            state.batch_queue.push_back((ticket, units));
            QueueTicket {
                inner: Arc::clone(&self.inner),
                ticket,
                queued: true,
            }
        };
        loop {
            let notified = self.inner.released.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let refusal = {
                let mut state = locked(&self.inner.state);
                let is_head =
                    state.batch_queue.front().map(|(queued, _)| *queued) == Some(ticket.ticket);
                if is_head {
                    match self.take_compute(&mut state, weight, true) {
                        Ok(granted) => {
                            state.batch_queue.pop_front();
                            drop(state);
                            // The next waiter is now the head.
                            self.inner.released.notify_waiters();
                            ticket.queued = false;
                            return Ok(self.guard(None, granted));
                        }
                        Err(refusal) => refusal,
                    }
                } else {
                    let cap = cap.unwrap_or(u32::MAX);
                    self.refusal(&state, weight.class, cap, weight.units, Duration::ZERO)
                }
            };
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                let state = locked(&self.inner.state);
                return Err(match refusal {
                    RejectReason::ComputeExceeded(mut refusal) => {
                        refusal.waited = started.elapsed();
                        refusal.retry_after = Some(self.retry_after(&state, weight.class));
                        RejectReason::ComputeExceeded(refusal)
                    }
                    other => other,
                });
            }
        }
    }

    /// The refusal of `class` at capacity `cap`, with a retry estimate from the
    /// recent time operations of that class held their weight.
    fn refusal(
        &self,
        state: &State,
        class: ComputeClass,
        cap: u32,
        requested: u32,
        waited: Duration,
    ) -> RejectReason {
        RejectReason::ComputeExceeded(ComputeRefusal {
            class,
            cap,
            held: match class {
                ComputeClass::Interactive => state.compute_count,
                ComputeClass::Batch => state.batch_compute_count,
            },
            requested,
            waited,
            retry_after: (!(class == ComputeClass::Batch && cap == 0))
                .then(|| self.retry_after(state, class)),
            held_back: false,
        })
    }

    /// When to come back: the recent typical hold time of the class (an
    /// exponentially weighted mean of how long each guard held its weight),
    /// within one second and ten minutes. Before the class has run anything,
    /// interactive answers one second and batch answers its own wait.
    fn retry_after(&self, state: &State, class: ComputeClass) -> Duration {
        let held = &state.holds[class.index()];
        let estimate = if held.samples == 0 {
            match class {
                ComputeClass::Interactive => Duration::from_secs(1),
                ComputeClass::Batch => self.limits().batch_admission_wait,
            }
        } else {
            Duration::from_secs_f64(held.mean_seconds)
        };
        estimate.clamp(Duration::from_secs(1), Duration::from_secs(600))
    }

    /// What the first batch waiter holds back from the classes that do not
    /// wait: its units, while the total is what blocks it (when its own class
    /// capacity does, interactive arrivals do not delay it and nothing is held back).
    fn reserved_for_queue(&self, state: &State) -> u64 {
        let Some(&(_, units)) = state.batch_queue.front() else {
            return 0;
        };
        if !ComputeClass::Batch.reserves_while_queued() {
            return 0;
        }
        match self.limits().class_cap(ComputeClass::Batch) {
            Some(cap) if state.batch_compute_count + u64::from(units) > u64::from(cap) => 0,
            _ => u64::from(units),
        }
    }

    /// Take `weight` if it fits and return what was granted. A batch weight
    /// above its class capacity is granted the capacity (it runs alone);
    /// interactive weight is never reduced. A weight of 0 takes nothing. Whoever is
    /// not the first batch waiter (`as_head`) leaves what that waiter needs.
    fn take_compute(
        &self,
        state: &mut State,
        weight: ComputeWeight,
        as_head: bool,
    ) -> Result<ComputeWeight, RejectReason> {
        if weight.units == 0 {
            return Ok(weight);
        }
        let limits = self.limits();
        let mut units = weight.units;
        let class_cap = limits.class_cap(weight.class);
        if weight.class == ComputeClass::Batch {
            if let Some(cap) = class_cap {
                units = units.min(cap);
                if cap == 0 || state.batch_compute_count + u64::from(units) > u64::from(cap) {
                    return Err(self.refusal(
                        state,
                        ComputeClass::Batch,
                        cap,
                        weight.units,
                        Duration::ZERO,
                    ));
                }
            }
        }
        if let Some(total) = limits.cpu_claim_cores {
            let reserved = if as_head {
                0
            } else {
                self.reserved_for_queue(state)
            };
            if state.compute_count + u64::from(units) + reserved > u64::from(total) {
                let cap = class_cap.unwrap_or(total);
                let mut refusal =
                    self.refusal(state, weight.class, cap, weight.units, Duration::ZERO);
                if let RejectReason::ComputeExceeded(detail) = &mut refusal {
                    detail.held_back = state.compute_count + u64::from(units) <= u64::from(total);
                }
                return Err(refusal);
            }
        }
        state.compute_count += u64::from(units);
        if weight.class == ComputeClass::Batch {
            state.batch_compute_count += u64::from(units);
        }
        Ok(ComputeWeight { units, ..weight })
    }

    fn try_admit_with(
        &self,
        actor_id: &Arc<str>,
        est_bytes: u64,
        compute: ComputeWeight,
    ) -> Result<AdmissionGuard, RejectReason> {
        let limits = self.limits();
        let mut state = locked(&self.inner.state);
        let actor = state.actors.get(actor_id);
        let actor_count = actor.map_or(0, |actor| actor.count);
        let actor_bytes = actor.map_or(0, |actor| actor.bytes);
        if actor_count >= u64::from(limits.per_actor_inflight_max) {
            return Err(RejectReason::InFlightCountExceeded {
                cap: limits.per_actor_inflight_max,
            });
        }
        let next_actor_bytes = actor_bytes.checked_add(est_bytes);
        if next_actor_bytes.is_none_or(|bytes| bytes > limits.per_actor_bytes_max) {
            return Err(RejectReason::ByteBudgetExceeded {
                cap: limits.per_actor_bytes_max,
                attempted: next_actor_bytes.unwrap_or(u64::MAX),
            });
        }
        if state.operation_count >= u64::from(limits.global_inflight_max) {
            return Err(RejectReason::GlobalInFlightCountExceeded {
                cap: limits.global_inflight_max,
            });
        }
        let next_global_bytes = state.operation_bytes.checked_add(est_bytes);
        if next_global_bytes.is_none_or(|bytes| bytes > limits.global_bytes_max) {
            return Err(RejectReason::GlobalByteBudgetExceeded {
                cap: limits.global_bytes_max,
                attempted: next_global_bytes.unwrap_or(u64::MAX),
            });
        }
        if actor.is_none() && state.actors.len() >= limits.active_actor_max {
            return Err(RejectReason::ActiveActorLimitExceeded {
                cap: limits.active_actor_max,
            });
        }
        let compute = self.take_compute(&mut state, compute, false)?;
        state.operation_count += 1;
        state.operation_bytes = next_global_bytes.expect("checked operation bytes");
        let actor = state.actors.entry(Arc::clone(actor_id)).or_default();
        actor.count += 1;
        actor.bytes = next_actor_bytes.expect("checked actor bytes");
        Ok(self.guard(
            Some(ActorCharge {
                actor_id: Arc::clone(actor_id),
                est_bytes,
            }),
            compute,
        ))
    }

    /// Reserve write input independently of reads before collecting any bytes.
    /// The successful collector shrinks it to actual retained wire bytes.
    pub fn try_ingress(&self, reserved_bytes: u64) -> Result<IngressLease, RejectReason> {
        self.try_ingress_in_lane(IngressLane::Write, reserved_bytes)
    }

    /// Read input has separate capacity, so stalled reads cannot consume a
    /// writer's input allowance. Bodyless reads need only a response observer.
    pub fn try_read_ingress(&self, reserved_bytes: u64) -> Result<IngressLease, RejectReason> {
        self.try_ingress_in_lane(IngressLane::Read, reserved_bytes)
    }

    fn try_ingress_in_lane(
        &self,
        lane: IngressLane,
        reserved_bytes: u64,
    ) -> Result<IngressLease, RejectReason> {
        let limits = self.limits();
        let (count_cap, byte_cap) = match lane {
            IngressLane::Read => (
                limits.read_ingress_inflight_max,
                limits.read_ingress_bytes_max,
            ),
            IngressLane::Write => (limits.ingress_inflight_max, limits.ingress_bytes_max),
        };
        let mut state = locked(&self.inner.state);
        let ingress = state.ingress_mut(lane);
        if ingress.count >= u64::from(count_cap) {
            return Err(match lane {
                IngressLane::Read => {
                    RejectReason::ReadIngressInFlightCountExceeded { cap: count_cap }
                }
                IngressLane::Write => RejectReason::IngressInFlightCountExceeded { cap: count_cap },
            });
        }
        let next_bytes = ingress.bytes.checked_add(reserved_bytes);
        if next_bytes.is_none_or(|bytes| bytes > byte_cap) {
            let attempted = next_bytes.unwrap_or(u64::MAX);
            return Err(match lane {
                IngressLane::Read => RejectReason::ReadIngressByteBudgetExceeded {
                    cap: byte_cap,
                    attempted,
                },
                IngressLane::Write => RejectReason::IngressByteBudgetExceeded {
                    cap: byte_cap,
                    attempted,
                },
            });
        }
        ingress.count += 1;
        ingress.bytes = next_bytes.expect("checked ingress bytes");
        Ok(IngressLease(Some(Arc::new(IngressReservation {
            inner: Arc::clone(&self.inner),
            lane,
            bytes: AtomicU64::new(reserved_bytes),
        }))))
    }
}

/// What one admitted operation holds: its actor's count and bytes, when it
/// has them, and its compute weight. One type for every operation, so a new
/// weight or a new resource is a field, not a new guard.
#[derive(Debug)]
pub struct AdmissionGuard {
    inner: Arc<Inner>,
    /// The per-actor and global count and byte reservations; a read holds none.
    charge: Option<ActorCharge>,
    /// What was granted, which for batch work can be less than was asked.
    compute: ComputeWeight,
    /// When the weight was granted, for the class's hold-time estimate.
    granted_at: std::time::Instant,
}

/// A batch operation's place in the queue, removed with it however the wait ends.
struct QueueTicket {
    inner: Arc<Inner>,
    ticket: u64,
    /// Cleared once the ticket left the queue by being served.
    queued: bool,
}

impl Drop for QueueTicket {
    fn drop(&mut self) {
        if !self.queued {
            return;
        }
        locked(&self.inner.state)
            .batch_queue
            .retain(|(queued, _)| *queued != self.ticket);
        self.inner.released.notify_waiters();
    }
}

#[derive(Debug)]
struct ActorCharge {
    actor_id: Arc<str>,
    est_bytes: u64,
}

impl Drop for AdmissionGuard {
    fn drop(&mut self) {
        let mut state = locked(&self.inner.state);
        state.compute_count -= u64::from(self.compute.units);
        if self.compute.class == ComputeClass::Batch {
            state.batch_compute_count -= u64::from(self.compute.units);
        }
        if self.compute.units > 0 {
            state.holds[self.compute.class.index()].record(self.granted_at.elapsed());
        }
        let Some(charge) = &self.charge else {
            self.inner.released.notify_waiters();
            return;
        };
        let actor = state
            .actors
            .get_mut(&charge.actor_id)
            .expect("admitted actor remains registered");
        actor.count -= 1;
        actor.bytes -= charge.est_bytes;
        let idle = actor.count == 0;
        if idle {
            state.actors.remove(&charge.actor_id);
        }
        state.operation_count -= 1;
        state.operation_bytes -= charge.est_bytes;
        self.inner.released.notify_waiters();
    }
}

/// Shared wire-input reservation; clones transfer ownership without extra charge.
#[derive(Debug, Clone)]
pub struct IngressLease(Option<Arc<IngressReservation>>);

#[derive(Debug)]
struct IngressReservation {
    inner: Arc<Inner>,
    lane: IngressLane,
    // Changes only under inner.state. Atomic permits shared lease access without
    // a second lock or retaining a separate per-lease map in the controller.
    bytes: AtomicU64,
}

impl IngressLease {
    /// A bodyless read holds only its bounded response observation.
    pub(crate) fn empty() -> Self {
        Self(None)
    }

    pub fn shrink(&self, actual_bytes: u64) -> Result<(), RejectReason> {
        let Some(reservation) = &self.0 else {
            return if actual_bytes == 0 {
                Ok(())
            } else {
                Err(RejectReason::IngressReservationExceeded {
                    reserved: 0,
                    attempted: actual_bytes,
                })
            };
        };
        let mut state = locked(&reservation.inner.state);
        let reserved = reservation.bytes.load(Ordering::Relaxed);
        if actual_bytes > reserved {
            return Err(RejectReason::IngressReservationExceeded {
                reserved,
                attempted: actual_bytes,
            });
        }
        state.ingress_mut(reservation.lane).bytes -= reserved - actual_bytes;
        reservation.bytes.store(actual_bytes, Ordering::Relaxed);
        Ok(())
    }
}

impl Drop for IngressReservation {
    fn drop(&mut self) {
        let mut state = locked(&self.inner.state);
        let ingress = state.ingress_mut(self.lane);
        ingress.count -= 1;
        ingress.bytes -= self.bytes.load(Ordering::Relaxed);
    }
}

fn parse_env_u32(name: &str, default: u32) -> u32 {
    parse_env(name, default)
}

fn parse_env_u64(name: &str, default: u64) -> u64 {
    parse_env(name, default)
}

fn parse_env<T>(name: &str, default: T) -> T
where
    T: std::str::FromStr + Copy + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    match std::env::var(name) {
        Ok(value) => value.parse().unwrap_or_else(|error| {
            tracing::warn!(env = name, value = %value, error = %error, default = %default, "invalid env value, using default");
            default
        }),
        Err(_) => default,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn body_deadline_is_finite_and_oversized_configuration_uses_default() {
        for (configured, expected) in [
            (Duration::ZERO, Duration::ZERO),
            (Duration::from_secs(1), Duration::from_secs(1)),
            (
                Duration::from_secs(MAX_BODY_TIMEOUT_SECONDS),
                Duration::from_secs(MAX_BODY_TIMEOUT_SECONDS),
            ),
            (
                Duration::from_secs(MAX_BODY_TIMEOUT_SECONDS + 1),
                Duration::from_secs(DEFAULT_BODY_TIMEOUT_SECONDS),
            ),
            (
                Duration::MAX,
                Duration::from_secs(DEFAULT_BODY_TIMEOUT_SECONDS),
            ),
        ] {
            let controller = WorkloadController::with_limits(WorkloadLimits {
                body_timeout: configured,
                ..WorkloadLimits::default()
            });
            assert_eq!(controller.limits().body_timeout, expected);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn try_admit_admits_under_cap() {
        let controller = WorkloadController::new(2, 1024);
        let actor: Arc<str> = "alice".into();
        let g1 = controller.try_admit(&actor, 100).expect("first admit");
        let _g2 = controller.try_admit(&actor, 100).expect("second admit");
        let err = controller
            .try_admit(&actor, 100)
            .expect_err("third should reject on count");
        assert!(matches!(
            err,
            RejectReason::InFlightCountExceeded { cap: 2 }
        ));
        drop(g1);
        // After drop, a new admit succeeds again.
        let _g3 = controller.try_admit(&actor, 100).expect("admit after drop");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn byte_budget_caps_admission() {
        let controller = WorkloadController::new(16, 1000);
        let actor: Arc<str> = "alice".into();
        let _g1 = controller.try_admit(&actor, 600).expect("first admit");
        let err = controller
            .try_admit(&actor, 600)
            .expect_err("second should reject on bytes");
        match err {
            RejectReason::ByteBudgetExceeded { cap, attempted } => {
                assert_eq!(cap, 1000);
                assert_eq!(attempted, 1200);
            }
            other => panic!("expected ByteBudgetExceeded, got {:?}", other),
        }
        // Verify the byte counter was rolled back: a smaller request fits.
        let _g2 = controller.try_admit(&actor, 300).expect("smaller admit");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn actor_admission_race_does_not_exceed_cap() {
        let controller = Arc::new(WorkloadController::new(16, u64::MAX / 4));
        let actor: Arc<str> = "racer".into();

        let all_attempted = Arc::new(tokio::sync::Barrier::new(33));

        let mut handles = Vec::with_capacity(32);
        for _ in 0..32 {
            let controller = Arc::clone(&controller);
            let actor = actor.clone();
            let all_attempted = Arc::clone(&all_attempted);
            handles.push(tokio::spawn(async move {
                let result = controller.try_admit(&actor, 1);
                let success = result.is_ok();
                let _guard = result.ok();
                all_attempted.wait().await;
                success
            }));
        }

        all_attempted.wait().await;

        let mut accepted = 0u32;
        let mut rejected = 0u32;
        for h in handles {
            if h.await.unwrap() {
                accepted += 1;
            } else {
                rejected += 1;
            }
        }
        assert_eq!(accepted, 16, "expected exactly 16 successful admits");
        assert_eq!(rejected, 16, "expected exactly 16 rejections");
        assert_eq!(controller.snapshot(), WorkloadSnapshot::default());
    }

    fn compute_limited(permits: Option<u32>) -> WorkloadController {
        WorkloadController::with_limits(WorkloadLimits {
            cpu_claim_cores: permits,
            ..WorkloadLimits::default()
        })
    }

    const ONE: ComputeWeight = COMPUTE_WEIGHT_OPERATION;

    const fn interactive(units: u32) -> ComputeWeight {
        ComputeWeight {
            class: ComputeClass::Interactive,
            units,
        }
    }

    /// The class and capacity of a compute refusal.
    fn shape(error: RejectReason) -> (ComputeClass, u32) {
        match error {
            RejectReason::ComputeExceeded(refusal) => (refusal.class, refusal.cap),
            other => panic!("expected a compute refusal, got {other:?}"),
        }
    }

    fn classed(total: Option<u32>, batch: Option<u32>) -> WorkloadController {
        WorkloadController::with_limits(WorkloadLimits {
            cpu_claim_cores: total,
            batch_cpu_claim_cores: batch,
            ..WorkloadLimits::default()
        })
    }

    /// A read holds one unit of compute weight while it runs; the unit after
    /// the last is refused at once, with no queue, and a dropped guard frees it.
    #[test]
    fn reads_take_compute_weight_up_to_the_limit_and_release_it() {
        let controller = compute_limited(Some(2));
        let first = controller.try_compute(ONE).unwrap();
        let _second = controller.try_compute(ONE).unwrap();
        assert_eq!(controller.snapshot().compute_count, 2);
        assert_eq!(
            shape(controller.try_compute(ONE).unwrap_err()),
            (ComputeClass::Interactive, 2)
        );
        drop(first);
        assert_eq!(controller.snapshot().compute_count, 1);
        controller.try_compute(ONE).unwrap();
    }

    /// Weight is the general form: a heavier operation takes several units or
    /// is refused whole, and weight 0 is cheap work no limit refuses.
    #[test]
    fn weight_counts_units_and_zero_is_never_refused() {
        let controller = compute_limited(Some(3));
        let heavy = controller.try_compute(interactive(2)).unwrap();
        assert_eq!(
            shape(controller.try_compute(interactive(2)).unwrap_err()),
            (ComputeClass::Interactive, 3),
            "two more units do not fit beside two"
        );
        let light = controller.try_compute(interactive(1)).unwrap();
        let cheap: Vec<_> = (0..100)
            .map(|_| controller.try_compute(ComputeWeight::NONE).unwrap())
            .collect();
        assert_eq!(controller.snapshot().compute_count, 3);
        drop((heavy, light, cheap));
        assert_eq!(controller.snapshot().compute_count, 0);
        // A weight above the limit can never run.
        assert!(controller.try_compute(interactive(4)).is_err());
    }

    /// With no limit there is no CPU admission: the behaviour of a host that
    /// set none.
    #[test]
    fn no_limit_admits_every_compute_operation() {
        let controller = compute_limited(None);
        let guards: Vec<_> = (0..1000)
            .map(|_| controller.try_compute(ONE).unwrap())
            .collect();
        assert_eq!(controller.snapshot().compute_count, 1000);
        drop(guards);
        assert_eq!(controller.snapshot().compute_count, 0);
    }

    /// A write takes its compute weight in the same step as its count and byte
    /// reservations: a refusal charges nothing, and the one guard returns all of
    /// it. Weight 0 is the plain `try_admit`.
    #[test]
    fn a_weighted_write_takes_its_weight_with_its_other_reservations() {
        let controller = compute_limited(Some(1));
        let actor: Arc<str> = Arc::from("act-a");
        let held = controller.try_compute(ONE).unwrap();
        let refused = controller.try_admit_weighted(&actor, 10, ONE).unwrap_err();
        assert_eq!(shape(refused), (ComputeClass::Interactive, 1));
        let snapshot = controller.snapshot();
        assert_eq!(
            (
                snapshot.operation_count,
                snapshot.operation_bytes,
                snapshot.active_actors
            ),
            (0, 0, 0),
            "a refused operation charged nothing"
        );
        // Cheap work needs no compute weight and is still admitted.
        let cheap = controller.try_admit(&actor, 10).unwrap();
        assert_eq!(controller.snapshot().compute_count, 1);
        drop(cheap);
        drop(held);
        let write = controller.try_admit_weighted(&actor, 10, ONE).unwrap();
        assert_eq!(controller.snapshot().compute_count, 1);
        assert_eq!(controller.snapshot().operation_count, 1);
        drop(write);
        let after = controller.snapshot();
        assert_eq!(
            (
                after.compute_count,
                after.operation_count,
                after.operation_bytes
            ),
            (0, 0, 0)
        );
    }

    /// The batch class is capped below the total, so interactive keeps the rest and
    /// can borrow what batch leaves idle; the cap is the setting, else half.
    #[test]
    fn batch_weight_is_capped_and_interactive_keeps_the_remainder() {
        for (total, batch, cap) in [
            (Some(8), None, Some(4)),
            (Some(5), None, Some(2)),
            (Some(2), None, Some(1)),
            (Some(1), None, Some(0)),
            (Some(8), Some(2), Some(2)),
            (Some(4), Some(9), Some(4)),
            (None, Some(3), Some(3)),
            (None, None, None),
        ] {
            let limits = WorkloadLimits {
                cpu_claim_cores: total,
                batch_cpu_claim_cores: batch,
                ..WorkloadLimits::default()
            };
            assert_eq!(
                limits.class_cap(ComputeClass::Batch),
                cap,
                "{total:?} {batch:?}"
            );
            assert_eq!(limits.class_cap(ComputeClass::Interactive), total);
        }
        let controller = classed(Some(4), Some(2));
        let batch = controller.try_compute(ComputeWeight::batch(2)).unwrap();
        assert_eq!(
            shape(controller.try_compute(ComputeWeight::EXPORT).unwrap_err()),
            (ComputeClass::Batch, 2),
            "batch is at its capacity"
        );
        let _reads = (0..2)
            .map(|_| controller.try_compute(ONE).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            shape(controller.try_compute(ONE).unwrap_err()),
            (ComputeClass::Interactive, 4)
        );
        drop(batch);
        // Interactive borrows what batch left.
        let _borrowed = (0..2)
            .map(|_| controller.try_compute(ONE).unwrap())
            .collect::<Vec<_>>();
        let snapshot = controller.snapshot();
        assert_eq!(
            (snapshot.compute_count, snapshot.batch_compute_count),
            (4, 0)
        );
    }

    /// A batch request above its capacity is granted the capacity and runs
    /// alone, never refused for ever; interactive weight is never reduced.
    #[test]
    fn an_oversized_batch_weight_is_granted_the_class_capacity() {
        let controller = classed(Some(4), Some(2));
        let guard = controller.try_compute(ComputeWeight::batch(32)).unwrap();
        assert_eq!(controller.snapshot().batch_compute_count, 2);
        drop(guard);
        let snapshot = controller.snapshot();
        assert_eq!(
            (snapshot.compute_count, snapshot.batch_compute_count),
            (0, 0)
        );
        assert!(controller.try_compute(interactive(32)).is_err());
    }

    /// Interactive is refused at once; batch waits in order for a bounded time and
    /// gets the weight when it is released, and leaves the queue when it gives
    /// up or is dropped.
    #[tokio::test]
    async fn batch_waits_its_turn_in_order_and_is_refused_after_the_bound() {
        const WAIT: Duration = Duration::from_millis(400);
        let controller = classed(Some(2), Some(1));
        let held = controller.try_compute(ComputeWeight::EXPORT).unwrap();
        // Interactive does not wait.
        let started = tokio::time::Instant::now();
        let _read = controller.compute(ONE).await.unwrap();
        assert!(started.elapsed() < Duration::from_millis(100));

        // Two batch waiters: the first is served first when `held` drops.
        let first = tokio::spawn({
            let controller = controller.clone();
            async move {
                controller
                    .compute_within(ComputeWeight::EXPORT, WAIT)
                    .await
                    .map(|guard| (guard, 1))
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        let second = tokio::spawn({
            let controller = controller.clone();
            async move {
                controller
                    .compute_within(ComputeWeight::EXPORT, WAIT)
                    .await
                    .map(|guard| (guard, 2))
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(controller.snapshot().batch_waiting, 2);
        drop(held);
        let (granted, which) = first.await.unwrap().unwrap();
        assert_eq!(which, 1);
        // The second waits out the bound while the first holds the capacity.
        let refused = second.await.unwrap().unwrap_err();
        assert_eq!(shape(refused), (ComputeClass::Batch, 1));
        assert!(started.elapsed() >= WAIT);
        let snapshot = controller.snapshot();
        assert_eq!(
            (snapshot.batch_waiting, snapshot.batch_compute_count),
            (0, 1)
        );
        drop(granted);
        assert_eq!(controller.snapshot().batch_compute_count, 0);
        assert_eq!(
            WAIT,
            ComputeClass::Batch.admission_wait(WAIT),
            "batch waits the bound"
        );
        assert_eq!(
            Duration::ZERO,
            ComputeClass::Interactive.admission_wait(WAIT)
        );
    }

    /// A batch waiter whose future is dropped leaves the queue, so the next
    /// waiter is not stuck behind it.
    #[tokio::test]
    async fn a_dropped_batch_waiter_leaves_the_queue() {
        let controller = classed(Some(2), Some(1));
        let held = controller.try_compute(ComputeWeight::EXPORT).unwrap();
        let abandoned = tokio::spawn({
            let controller = controller.clone();
            async move {
                controller
                    .compute_within(ComputeWeight::EXPORT, Duration::from_secs(5))
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        let next = tokio::spawn({
            let controller = controller.clone();
            async move {
                controller
                    .compute_within(ComputeWeight::EXPORT, Duration::from_secs(5))
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        abandoned.abort();
        let _ = abandoned.await;
        drop(held);
        let _granted = next.await.unwrap().unwrap();
        assert_eq!(controller.snapshot().batch_waiting, 0);
    }

    /// A heavy first waiter is not passed by a light one that would fit: only
    /// the head of the batch queue may take weight, so heavy work is not starved
    /// by a stream of light work.
    #[tokio::test]
    async fn a_light_batch_waiter_does_not_pass_a_heavy_head() {
        const WAIT: Duration = Duration::from_secs(5);
        let controller = classed(Some(4), Some(4));
        let holder = controller.try_compute(ComputeWeight::EXPORT).unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let heavy = tokio::spawn({
            let (controller, order) = (controller.clone(), Arc::clone(&order));
            async move {
                let guard = controller
                    .compute_within(ComputeWeight::batch(4), WAIT)
                    .await
                    .unwrap();
                order.lock().unwrap().push("heavy");
                guard
            }
        });
        tokio::time::sleep(Duration::from_millis(40)).await;
        let light = tokio::spawn({
            let (controller, order) = (controller.clone(), Arc::clone(&order));
            async move {
                let guard = controller
                    .compute_within(ComputeWeight::EXPORT, WAIT)
                    .await
                    .unwrap();
                order.lock().unwrap().push("light");
                guard
            }
        });
        tokio::time::sleep(Duration::from_millis(120)).await;
        let snapshot = controller.snapshot();
        assert_eq!(
            (snapshot.batch_compute_count, snapshot.batch_waiting),
            (1, 2),
            "three units are free and the light waiter fits, yet it waits behind the head"
        );
        assert!(order.lock().unwrap().is_empty());
        drop(holder);
        let heavy = heavy.await.unwrap();
        assert_eq!(controller.snapshot().batch_compute_count, 4);
        drop(heavy);
        let _light = light.await.unwrap();
        assert_eq!(*order.lock().unwrap(), ["heavy", "light"]);
    }

    /// Sustained interactive load cannot starve a queued batch operation: while the
    /// first batch waiter needs units, the units interactive work frees are held back
    /// for it and not taken by the next arrival, so it is admitted as soon as
    /// the work in flight ends, however steady the arrivals.
    #[tokio::test]
    async fn sustained_interactive_load_cannot_starve_the_batch_queue() {
        let controller = classed(Some(4), Some(2));
        let mut reads: Vec<_> = (0..4)
            .map(|_| controller.try_compute(ONE).unwrap())
            .collect();
        let waiting = tokio::spawn({
            let controller = controller.clone();
            async move {
                controller
                    .compute_within(ComputeWeight::batch(2), Duration::from_secs(5))
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(controller.snapshot().batch_waiting, 1);
        // A read ends and another arrives at once, the steady load of a
        // saturated server: the arrival is refused while the waiter needs the
        // unit, and nothing is lost for the work already running.
        reads.pop();
        let arrival = controller.try_compute(ONE);
        let arrival = arrival.unwrap_err();
        assert!(
            arrival
                .to_string()
                .contains("held for a waiting batch operation"),
            "{arrival}"
        );
        assert_eq!(
            shape(arrival),
            (ComputeClass::Interactive, 4),
            "the freed unit is held for the batch waiter"
        );
        reads.pop();
        let granted = tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("the batch waiter is admitted once the work in flight ends")
            .unwrap()
            .unwrap();
        assert_eq!(controller.snapshot().batch_compute_count, 2);
        // Two reads and two units of batch fill the budget; the queue is empty
        // again, so nothing is held back and a freed unit is free.
        assert_eq!(controller.snapshot().batch_waiting, 0);
        assert!(controller.try_compute(ONE).is_err());
        reads.pop();
        controller.try_compute(ONE).unwrap();
        drop(granted);
    }

    /// The hold-back is only for a waiter the total blocks: while the batch class
    /// is at its own capacity, interactive is not delayed for a waiter that
    /// interactive cannot help.
    #[tokio::test]
    async fn interactive_is_not_held_back_for_a_waiter_its_own_class_blocks() {
        let controller = classed(Some(4), Some(1));
        let _batch = controller.try_compute(ComputeWeight::EXPORT).unwrap();
        let waiting = tokio::spawn({
            let controller = controller.clone();
            async move {
                controller
                    .compute_within(ComputeWeight::EXPORT, Duration::from_millis(200))
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(controller.snapshot().batch_waiting, 1);
        let _reads: Vec<_> = (0..3)
            .map(|_| controller.try_compute(ONE).unwrap())
            .collect();
        assert!(waiting.await.unwrap().is_err());
    }

    /// With no limit set nothing is queued, held back or refused, and batch work
    /// takes no new code path: the behaviour of a host that set none.
    #[tokio::test]
    async fn with_no_limits_batch_work_is_admitted_at_once_through_no_queue() {
        let controller = classed(None, None);
        let _export = controller.compute(ComputeWeight::EXPORT).await.unwrap();
        let _optimize = controller.compute(ComputeWeight::batch(64)).await.unwrap();
        let _reads: Vec<_> = (0..100)
            .map(|_| controller.try_compute(ONE).unwrap())
            .collect();
        let state = locked(&controller.inner.state);
        assert_eq!(state.next_ticket, 0, "no ticket was ever issued");
        assert!(state.batch_queue.is_empty());
        drop(state);
        assert_eq!(controller.snapshot().batch_waiting, 0);
    }

    /// A budget of one derives a batch capacity of zero: batch is refused at once,
    /// with no wait, rather than taking the whole budget and refusing every
    /// read; the operator who wants one to run sets `batch_cpu_claim_cores`.
    #[tokio::test]
    async fn a_budget_of_one_admits_no_batch_work_unless_it_is_set() {
        let controller = classed(Some(1), None);
        let started = std::time::Instant::now();
        let refused = controller
            .compute_within(ComputeWeight::batch(8), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "no wait can help"
        );
        assert_eq!(shape(refused.clone()), (ComputeClass::Batch, 0));
        let RejectReason::ComputeExceeded(detail) = &refused else {
            panic!("a compute refusal")
        };
        assert_eq!(
            detail.retry_after, None,
            "no retry succeeds until the operator sets the limit"
        );
        assert!(
            refused.to_string().contains("`batch_cpu_claim_cores`"),
            "{refused}"
        );
        // Reads keep the whole budget.
        controller.try_compute(ONE).unwrap();
        // The explicit setting is the operator's choice, and takes it all.
        let explicit = classed(Some(1), Some(1));
        let guard = explicit.try_compute(ComputeWeight::batch(8)).unwrap();
        assert_eq!(explicit.snapshot().compute_count, 1);
        assert!(explicit.try_compute(ONE).is_err());
        drop(guard);
    }

    /// A refusal says which class refused and when to come back, from that
    /// class's own history, and the retry estimate stays within bounds.
    #[tokio::test]
    async fn a_refusal_names_its_class_and_estimates_when_to_retry() {
        let controller = WorkloadController::with_limits(WorkloadLimits {
            cpu_claim_cores: Some(2),
            batch_cpu_claim_cores: Some(1),
            batch_admission_wait: Duration::from_millis(60),
            ..WorkloadLimits::default()
        });
        let _held = controller.try_compute(ComputeWeight::EXPORT).unwrap();
        let _read = controller.try_compute(ONE).unwrap();
        let RejectReason::ComputeExceeded(interactive) = controller.try_compute(ONE).unwrap_err()
        else {
            panic!("a compute refusal")
        };
        assert_eq!(
            (interactive.class, interactive.cap),
            (ComputeClass::Interactive, 2)
        );
        assert_eq!(interactive.waited, Duration::ZERO);
        assert_eq!(
            interactive.retry_after,
            Some(Duration::from_secs(1)),
            "no history: one second"
        );
        let RejectReason::ComputeExceeded(batch) =
            controller.compute(ComputeWeight::EXPORT).await.unwrap_err()
        else {
            panic!("a compute refusal")
        };
        assert_eq!((batch.class, batch.cap), (ComputeClass::Batch, 1));
        assert!(batch.waited >= Duration::from_millis(60));
        assert_eq!(
            batch.retry_after,
            Some(Duration::from_secs(1)),
            "no history: the batch wait, within the one-second floor"
        );
        // The mean follows recent holds and is clamped.
        let mut held = HoldTimes::default();
        held.record(Duration::from_secs(100));
        held.record(Duration::from_secs(10));
        assert!((held.mean_seconds - (0.7 * 100.0 + 0.3 * 10.0)).abs() < 1e-9);
        let state = State {
            holds: [HoldTimes::default(), held],
            ..State::default()
        };
        assert_eq!(
            controller.retry_after(&state, ComputeClass::Batch),
            Duration::from_secs_f64(73.0)
        );
        let huge = State {
            holds: [
                HoldTimes::default(),
                HoldTimes {
                    samples: 1,
                    mean_seconds: 1e6,
                },
            ],
            ..State::default()
        };
        assert_eq!(
            controller.retry_after(&huge, ComputeClass::Batch),
            Duration::from_secs(600)
        );
    }

    /// The limit is the `cpu_claim_cores` setting, read from the
    /// environment like the rest, and unlimited when it is `0` or unset.
    #[test]
    fn the_environment_constructor_reads_the_setting() {
        let expected = omnigraph::settings::from_env()
            .unwrap()
            .0
            .cpu_claim_cores()
            .map(std::num::NonZeroU32::get);
        assert_eq!(
            WorkloadController::from_env().limits().cpu_claim_cores,
            expected
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn per_actor_caps_independent() {
        let controller = WorkloadController::new(1, 1024);
        let alice: Arc<str> = "alice".into();
        let bob: Arc<str> = "bob".into();
        let _ga = controller.try_admit(&alice, 100).expect("alice ok");
        // Alice over count cap, Bob unaffected.
        let err = controller
            .try_admit(&alice, 100)
            .expect_err("alice rejected");
        assert!(matches!(err, RejectReason::InFlightCountExceeded { .. }));
        let _gb = controller.try_admit(&bob, 100).expect("bob ok");
    }

    #[test]
    fn input_byte_overflow_refuses_without_changing_live_accounting() {
        let controller = WorkloadController::with_limits(WorkloadLimits {
            per_actor_bytes_max: u64::MAX,
            global_bytes_max: u64::MAX,
            ..WorkloadLimits::default()
        });
        let alice: Arc<str> = "alice".into();
        let bob: Arc<str> = "bob".into();
        let guard = controller.try_admit(&alice, u64::MAX).unwrap();
        let full = controller.snapshot();
        assert!(matches!(
            controller.try_admit(&alice, 1),
            Err(RejectReason::ByteBudgetExceeded { .. })
        ));
        assert!(matches!(
            controller.try_admit(&bob, 1),
            Err(RejectReason::GlobalByteBudgetExceeded { .. })
        ));
        assert_eq!(controller.snapshot(), full);
        drop(guard);
        assert_eq!(controller.snapshot(), WorkloadSnapshot::default());
        assert!(controller.try_admit(&bob, 1).is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn many_actor_admission_respects_each_aggregate_bound() {
        for (case, global_count, global_bytes, actors) in [
            ("count", 4, 1024, 32),
            ("bytes", 32, 40, 32),
            ("actors", 32, 1024, 4),
        ] {
            let controller = Arc::new(WorkloadController::with_limits(WorkloadLimits {
                global_inflight_max: global_count,
                global_bytes_max: global_bytes,
                active_actor_max: actors,
                ..WorkloadLimits::default()
            }));
            let admitted = Arc::new(tokio::sync::Barrier::new(33));
            let release = Arc::new(tokio::sync::Barrier::new(33));
            let mut tasks = Vec::new();
            for index in 0..32 {
                let controller = Arc::clone(&controller);
                let admitted = Arc::clone(&admitted);
                let release = Arc::clone(&release);
                tasks.push(tokio::spawn(async move {
                    let actor: Arc<str> = format!("actor-{index}").into();
                    let result = controller.try_admit(&actor, 10);
                    admitted.wait().await;
                    release.wait().await;
                    result.map(drop)
                }));
            }
            admitted.wait().await;
            assert_eq!(controller.snapshot().operation_count, 4, "{case}");
            assert_eq!(controller.snapshot().operation_bytes, 40, "{case}");
            assert_eq!(controller.snapshot().active_actors, 4, "{case}");
            release.wait().await;
            let mut refused = 0;
            for task in tasks {
                if let Err(error) = task.await.unwrap() {
                    refused += 1;
                    assert!(
                        matches!(
                            (case, error),
                            ("count", RejectReason::GlobalInFlightCountExceeded { .. })
                                | ("bytes", RejectReason::GlobalByteBudgetExceeded { .. })
                                | ("actors", RejectReason::ActiveActorLimitExceeded { .. })
                        ),
                        "refusal must identify the saturated resource"
                    );
                }
            }
            assert_eq!(refused, 28, "{case}");
            assert_eq!(controller.snapshot(), WorkloadSnapshot::default());
        }
    }

    #[test]
    fn actor_record_lasts_through_all_guards_and_idle_actors_do_not_accumulate() {
        let controller = WorkloadController::with_limits(WorkloadLimits {
            active_actor_max: 1,
            ..WorkloadLimits::default()
        });
        let alice: Arc<str> = "alice".into();
        let first = controller.try_admit(&alice, 10).unwrap();
        let second = controller.try_admit(&alice, 20).unwrap();
        drop(first);
        assert_eq!(controller.snapshot().operation_bytes, 20);
        assert!(matches!(
            controller.try_admit(&Arc::from("bob"), 1),
            Err(RejectReason::ActiveActorLimitExceeded { cap: 1 })
        ));
        drop(second);
        for index in 0..1000 {
            let actor: Arc<str> = format!("new-actor-{index}").into();
            let guard = controller.try_admit(&actor, 1).unwrap();
            assert_eq!(controller.snapshot().active_actors, 1);
            drop(guard);
            assert_eq!(controller.snapshot(), WorkloadSnapshot::default());
        }
    }

    #[test]
    fn ingress_shrink_and_last_owner_drop_preserve_the_shared_charge() {
        let controller = WorkloadController::with_limits(WorkloadLimits {
            ingress_inflight_max: 2,
            ingress_bytes_max: 100,
            ..WorkloadLimits::default()
        });
        let collecting = controller.try_ingress(80).unwrap();
        assert!(matches!(
            controller.try_ingress(30),
            Err(RejectReason::IngressByteBudgetExceeded {
                cap: 100,
                attempted: 110
            })
        ));
        let operation = collecting.clone();
        collecting.shrink(20).unwrap();
        drop(collecting);
        assert_eq!(controller.snapshot().ingress_count, 1);
        assert_eq!(controller.snapshot().ingress_bytes, 20);
        let peer = controller.try_ingress(80).unwrap();
        assert!(matches!(
            controller.try_ingress(0),
            Err(RejectReason::IngressInFlightCountExceeded { cap: 2 })
        ));
        assert!(matches!(
            operation.shrink(21),
            Err(RejectReason::IngressReservationExceeded {
                reserved: 20,
                attempted: 21
            })
        ));
        assert_eq!(controller.snapshot().ingress_bytes, 100);
        drop(operation);
        assert_eq!(controller.snapshot().ingress_count, 1);
        assert_eq!(controller.snapshot().ingress_bytes, 80);
        drop(peer);
        assert_eq!(controller.snapshot(), WorkloadSnapshot::default());
    }

    #[test]
    fn ingress_overflow_never_admits_or_wraps_live_bytes() {
        let controller = WorkloadController::with_limits(WorkloadLimits {
            ingress_bytes_max: u64::MAX,
            read_ingress_bytes_max: u64::MAX,
            ..WorkloadLimits::default()
        });
        let lease = controller.try_ingress(u64::MAX).unwrap();
        assert!(matches!(
            controller.try_ingress(1),
            Err(RejectReason::IngressByteBudgetExceeded { .. })
        ));
        assert_eq!(controller.snapshot().ingress_count, 1);
        assert_eq!(controller.snapshot().ingress_bytes, u64::MAX);
        lease.shrink(1).unwrap();
        assert_eq!(controller.snapshot().ingress_bytes, 1);
        drop(lease);
        assert_eq!(controller.snapshot(), WorkloadSnapshot::default());

        let lease = controller.try_read_ingress(u64::MAX).unwrap();
        assert!(matches!(
            controller.try_read_ingress(1),
            Err(RejectReason::ReadIngressByteBudgetExceeded { .. })
        ));
        assert_eq!(controller.snapshot().read_ingress_count, 1);
        assert_eq!(controller.snapshot().read_ingress_bytes, u64::MAX);
        assert_eq!(controller.snapshot().ingress_bytes, 0);
        lease.shrink(1).unwrap();
        assert_eq!(controller.snapshot().read_ingress_bytes, 1);
        drop(lease);
        assert_eq!(controller.snapshot(), WorkloadSnapshot::default());
    }

    #[test]
    fn saturated_read_input_preserves_write_capacity_and_last_owner_charge() {
        let controller = WorkloadController::with_limits(WorkloadLimits {
            ingress_inflight_max: 1,
            ingress_bytes_max: 8,
            read_ingress_inflight_max: 2,
            read_ingress_bytes_max: 8,
            ..WorkloadLimits::default()
        });
        let read = controller.try_read_ingress(8).unwrap();
        assert!(matches!(
            controller.try_read_ingress(1),
            Err(RejectReason::ReadIngressByteBudgetExceeded {
                cap: 8,
                attempted: 9
            })
        ));
        let empty_read = controller.try_read_ingress(0).unwrap();
        assert!(matches!(
            controller.try_read_ingress(0),
            Err(RejectReason::ReadIngressInFlightCountExceeded { cap: 2 })
        ));
        let write = controller.try_ingress(8).unwrap();
        assert_eq!(controller.snapshot().read_ingress_bytes, 8);
        assert_eq!(controller.snapshot().ingress_bytes, 8);
        let producer = read.clone();
        read.shrink(3).unwrap();
        drop(read);
        drop(empty_read);
        assert_eq!(controller.snapshot().read_ingress_count, 1);
        assert_eq!(controller.snapshot().read_ingress_bytes, 3);
        assert_eq!(controller.snapshot().ingress_bytes, 8);
        assert!(matches!(
            producer.shrink(4),
            Err(RejectReason::IngressReservationExceeded {
                reserved: 3,
                attempted: 4
            })
        ));
        drop(write);
        assert_eq!(controller.snapshot().ingress_count, 0);
        assert_eq!(controller.snapshot().read_ingress_count, 1);
        drop(producer);
        assert_eq!(controller.snapshot(), WorkloadSnapshot::default());
        let empty = IngressLease::empty();
        assert!(empty.shrink(0).is_ok());
        assert!(empty.shrink(1).is_err());
        assert_eq!(controller.snapshot(), WorkloadSnapshot::default());
    }
}
