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
/// who asked: *serving* work is an operation a caller waits on (a read query,
/// a mutation, a load, a merge); *bulk* work is long, large and not waited on
/// at the speed of an agent step (`optimize` and the index builds it runs,
/// `export`, a change baseline). The classes differ in two rows of one table,
/// [`ComputeClass::admission_wait`] and the capacity cap each takes from the
/// settings, and in nothing else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ComputeClass {
    Serving,
    Bulk,
}

/// How long a bulk operation waits for weight before it is refused. Bounded
/// because an unbounded wait cannot be told from a hang (the research in
/// `docs/dev/` names tower's `ConcurrencyLimit` as that failure); short
/// because the waiter is a request whose caller holds a connection.
pub const BULK_ADMISSION_WAIT: Duration = Duration::from_secs(10);

impl ComputeClass {
    /// The longest an operation of this class waits for compute weight:
    /// serving is refused at once (E5: a server over its load refuses and says
    /// when to try again), bulk waits its turn for the given bound.
    pub const fn admission_wait(self, bulk_wait: Duration) -> Duration {
        match self {
            Self::Serving => Duration::ZERO,
            Self::Bulk => bulk_wait,
        }
    }
}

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
        class: ComputeClass::Serving,
        units: 0,
    };
    /// An operation that runs a scan, a decode or a publication: a read query,
    /// a mutation, a load or a merge.
    pub const OPERATION: Self = Self {
        class: ComputeClass::Serving,
        units: 1,
    };
    /// An export or a change baseline: one sequential scan and serialization,
    /// held for as long as the caller reads the stream.
    pub const EXPORT: Self = Self {
        class: ComputeClass::Bulk,
        units: 1,
    };

    /// Bulk work that can occupy `cores` cores: at least one. A request above
    /// the class capacity is granted the capacity and runs alone (the oversize
    /// rule of Lance's partition budget and of Postgres' parallel workers),
    /// never refused for ever.
    pub const fn bulk(cores: u32) -> Self {
        Self {
            class: ComputeClass::Bulk,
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
    /// The `compute_inflight_max` setting: the compute weight in flight at
    /// once, `None` for unlimited. Each read query, mutation, load and merge
    /// weighs [`COMPUTE_WEIGHT_OPERATION`]; cheap work weighs 0 and is never
    /// refused by this row. It counts operations, not cores and not actors: one
    /// actor can hold every unit, and a write holds its unit from admission,
    /// through the wait for its branch's turn, to completion.
    pub compute_inflight_max: Option<u32>,
    /// The `bulk_compute_max` setting: the most weight bulk operations hold at
    /// once, `None` for the derived share ([`WorkloadLimits::bulk_cap`]).
    pub bulk_compute_max: Option<u32>,
    /// How long a bulk operation waits for compute weight before it is refused
    /// ([`BULK_ADMISSION_WAIT`]); not a setting, so a test can shorten it.
    pub bulk_admission_wait: Duration,
}

impl WorkloadLimits {
    /// The most compute weight one class holds at once, `None` for no limit.
    /// Serving is bounded by the total alone, so it keeps `total - bulk` units
    /// whatever bulk does and may borrow what bulk leaves idle. Bulk takes the
    /// explicit setting, else half the total (rounded up, at least one), and
    /// never more than the total.
    pub fn class_cap(&self, class: ComputeClass) -> Option<u32> {
        match class {
            ComputeClass::Serving => self.compute_inflight_max,
            ComputeClass::Bulk => match (self.bulk_compute_max, self.compute_inflight_max) {
                (Some(bulk), Some(total)) => Some(bulk.min(total)),
                (Some(bulk), None) => Some(bulk),
                (None, Some(total)) => Some(total.div_ceil(2).max(1)),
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
            compute_inflight_max: None,
            bulk_compute_max: None,
            bulk_admission_wait: BULK_ADMISSION_WAIT,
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
    /// The compute weight in flight is at the `compute_inflight_max` setting.
    ComputeInFlightExceeded {
        cap: u32,
    },
    /// The bulk compute weight in flight is at its class capacity, after the
    /// bounded wait a bulk operation is allowed.
    BulkComputeExceeded {
        cap: u32,
    },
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
            Self::ComputeInFlightExceeded { cap } => write!(
                f,
                "compute operations in flight are at the limit of {cap}; the operation did not start"
            ),
            Self::BulkComputeExceeded { cap } => write!(
                f,
                "bulk compute operations in flight are at the limit of {cap}; the operation did not start"
            ),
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
    /// The part of `compute_count` held by bulk work.
    bulk_compute_count: u64,
    /// Bulk operations waiting for weight, oldest first: only the head may
    /// take it, so a heavy waiter is not passed by light ones.
    bulk_queue: std::collections::VecDeque<u64>,
    next_ticket: u64,
    write_ingress: IngressState,
    read_ingress: IngressState,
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
    /// Woken when compute weight is released or the head of the bulk queue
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
    /// The part of `compute_count` held by bulk work.
    pub bulk_compute_count: u64,
    /// Bulk operations waiting for weight.
    pub bulk_waiting: usize,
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
            compute_inflight_max: omnigraph::settings::from_env()
                .ok()
                .and_then(|(settings, _)| settings.compute_inflight_max())
                .map(std::num::NonZeroU32::get),
            bulk_compute_max: omnigraph::settings::from_env()
                .ok()
                .and_then(|(settings, _)| settings.bulk_compute_max())
                .map(std::num::NonZeroU32::get),
            bulk_admission_wait: BULK_ADMISSION_WAIT,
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
            bulk_compute_count: state.bulk_compute_count,
            bulk_waiting: state.bulk_queue.len(),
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
    /// holds a branch for its turn is serving work, refused at once.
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
        let granted = self.take_compute(&mut state, weight)?;
        Ok(AdmissionGuard {
            inner: Arc::clone(&self.inner),
            charge: None,
            compute: granted,
        })
    }

    /// Compute weight under the class's admission policy
    /// ([`ComputeClass::admission_wait`]): serving is refused at once; bulk
    /// joins a first-in first-out queue and waits at most that long for its
    /// turn and its weight, then is refused. Dropping the future leaves the
    /// queue. The refusal is the one the capacity that blocked it gives.
    pub async fn compute(&self, weight: ComputeWeight) -> Result<AdmissionGuard, RejectReason> {
        self.compute_within(
            weight,
            weight
                .class
                .admission_wait(self.limits().bulk_admission_wait),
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
        if wait.is_zero() {
            return self.try_compute(weight);
        }
        let deadline = tokio::time::Instant::now() + wait;
        let mut ticket = {
            let mut state = locked(&self.inner.state);
            let ticket = state.next_ticket;
            state.next_ticket += 1;
            state.bulk_queue.push_back(ticket);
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
                if state.bulk_queue.front() == Some(&ticket.ticket) {
                    match self.take_compute(&mut state, weight) {
                        Ok(granted) => {
                            state.bulk_queue.pop_front();
                            drop(state);
                            // The next waiter is now the head.
                            self.inner.released.notify_waiters();
                            ticket.queued = false;
                            return Ok(AdmissionGuard {
                                inner: Arc::clone(&self.inner),
                                charge: None,
                                compute: granted,
                            });
                        }
                        Err(refusal) => refusal,
                    }
                } else {
                    self.refusal_for(weight)
                }
            };
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return Err(refusal);
            }
        }
    }

    /// The refusal a weight that does not fit gives, for the queue's head
    /// being another operation: the one its own class capacity would give.
    fn refusal_for(&self, weight: ComputeWeight) -> RejectReason {
        let cap = self.limits().class_cap(weight.class).unwrap_or(u32::MAX);
        match weight.class {
            ComputeClass::Serving => RejectReason::ComputeInFlightExceeded { cap },
            ComputeClass::Bulk => RejectReason::BulkComputeExceeded { cap },
        }
    }

    /// Take `weight` if it fits and return what was granted. A bulk weight
    /// above its class capacity is granted the capacity (it runs alone);
    /// serving weight is never reduced. A weight of 0 takes nothing.
    fn take_compute(
        &self,
        state: &mut State,
        weight: ComputeWeight,
    ) -> Result<ComputeWeight, RejectReason> {
        if weight.units == 0 {
            return Ok(weight);
        }
        let limits = self.limits();
        let mut units = weight.units;
        if weight.class == ComputeClass::Bulk {
            if let Some(cap) = limits.class_cap(ComputeClass::Bulk) {
                units = units.min(cap);
                if state.bulk_compute_count + u64::from(units) > u64::from(cap) {
                    return Err(RejectReason::BulkComputeExceeded { cap });
                }
            }
        }
        if let Some(cap) = limits.compute_inflight_max {
            if state.compute_count + u64::from(units) > u64::from(cap) {
                return Err(match weight.class {
                    ComputeClass::Serving => RejectReason::ComputeInFlightExceeded { cap },
                    ComputeClass::Bulk => RejectReason::BulkComputeExceeded {
                        cap: limits.class_cap(ComputeClass::Bulk).unwrap_or(cap),
                    },
                });
            }
        }
        state.compute_count += u64::from(units);
        if weight.class == ComputeClass::Bulk {
            state.bulk_compute_count += u64::from(units);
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
        let compute = self.take_compute(&mut state, compute)?;
        state.operation_count += 1;
        state.operation_bytes = next_global_bytes.expect("checked operation bytes");
        let actor = state.actors.entry(Arc::clone(actor_id)).or_default();
        actor.count += 1;
        actor.bytes = next_actor_bytes.expect("checked actor bytes");
        Ok(AdmissionGuard {
            inner: Arc::clone(&self.inner),
            charge: Some(ActorCharge {
                actor_id: Arc::clone(actor_id),
                est_bytes,
            }),
            compute,
        })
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
    /// What was granted, which for bulk work can be less than was asked.
    compute: ComputeWeight,
}

/// A bulk operation's place in the queue, removed with it however the wait ends.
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
            .bulk_queue
            .retain(|queued| *queued != self.ticket);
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
        if self.compute.class == ComputeClass::Bulk {
            state.bulk_compute_count -= u64::from(self.compute.units);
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
            compute_inflight_max: permits,
            ..WorkloadLimits::default()
        })
    }

    const ONE: ComputeWeight = COMPUTE_WEIGHT_OPERATION;

    const fn serving(units: u32) -> ComputeWeight {
        ComputeWeight {
            class: ComputeClass::Serving,
            units,
        }
    }

    fn classed(total: Option<u32>, bulk: Option<u32>) -> WorkloadController {
        WorkloadController::with_limits(WorkloadLimits {
            compute_inflight_max: total,
            bulk_compute_max: bulk,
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
            controller.try_compute(ONE).unwrap_err(),
            RejectReason::ComputeInFlightExceeded { cap: 2 }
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
        let heavy = controller.try_compute(serving(2)).unwrap();
        assert_eq!(
            controller.try_compute(serving(2)).unwrap_err(),
            RejectReason::ComputeInFlightExceeded { cap: 3 },
            "two more units do not fit beside two"
        );
        let light = controller.try_compute(serving(1)).unwrap();
        let cheap: Vec<_> = (0..100)
            .map(|_| controller.try_compute(ComputeWeight::NONE).unwrap())
            .collect();
        assert_eq!(controller.snapshot().compute_count, 3);
        drop((heavy, light, cheap));
        assert_eq!(controller.snapshot().compute_count, 0);
        // A weight above the limit can never run.
        assert!(controller.try_compute(serving(4)).is_err());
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
        assert_eq!(refused, RejectReason::ComputeInFlightExceeded { cap: 1 });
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

    /// The bulk class is capped below the total, so serving keeps the rest and
    /// can borrow what bulk leaves idle; the cap is the setting, else half.
    #[test]
    fn bulk_weight_is_capped_and_serving_keeps_the_remainder() {
        for (total, bulk, cap) in [
            (Some(8), None, Some(4)),
            (Some(5), None, Some(3)),
            (Some(1), None, Some(1)),
            (Some(8), Some(2), Some(2)),
            (Some(4), Some(9), Some(4)),
            (None, Some(3), Some(3)),
            (None, None, None),
        ] {
            let limits = WorkloadLimits {
                compute_inflight_max: total,
                bulk_compute_max: bulk,
                ..WorkloadLimits::default()
            };
            assert_eq!(
                limits.class_cap(ComputeClass::Bulk),
                cap,
                "{total:?} {bulk:?}"
            );
            assert_eq!(limits.class_cap(ComputeClass::Serving), total);
        }
        let controller = classed(Some(4), Some(2));
        let bulk = controller.try_compute(ComputeWeight::bulk(2)).unwrap();
        assert_eq!(
            controller.try_compute(ComputeWeight::EXPORT).unwrap_err(),
            RejectReason::BulkComputeExceeded { cap: 2 },
            "bulk is at its capacity"
        );
        let _reads = (0..2)
            .map(|_| controller.try_compute(ONE).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            controller.try_compute(ONE).unwrap_err(),
            RejectReason::ComputeInFlightExceeded { cap: 4 }
        );
        drop(bulk);
        // Serving borrows what bulk left.
        let _borrowed = (0..2)
            .map(|_| controller.try_compute(ONE).unwrap())
            .collect::<Vec<_>>();
        let snapshot = controller.snapshot();
        assert_eq!(
            (snapshot.compute_count, snapshot.bulk_compute_count),
            (4, 0)
        );
    }

    /// A bulk request above its capacity is granted the capacity and runs
    /// alone, never refused for ever; serving weight is never reduced.
    #[test]
    fn an_oversized_bulk_weight_is_granted_the_class_capacity() {
        let controller = classed(Some(4), Some(2));
        let guard = controller.try_compute(ComputeWeight::bulk(32)).unwrap();
        assert_eq!(controller.snapshot().bulk_compute_count, 2);
        drop(guard);
        let snapshot = controller.snapshot();
        assert_eq!(
            (snapshot.compute_count, snapshot.bulk_compute_count),
            (0, 0)
        );
        assert!(controller.try_compute(serving(32)).is_err());
    }

    /// Serving is refused at once; bulk waits in order for a bounded time and
    /// gets the weight when it is released, and leaves the queue when it gives
    /// up or is dropped.
    #[tokio::test]
    async fn bulk_waits_its_turn_in_order_and_is_refused_after_the_bound() {
        const WAIT: Duration = Duration::from_millis(400);
        let controller = classed(Some(2), Some(1));
        let held = controller.try_compute(ComputeWeight::EXPORT).unwrap();
        // Serving does not wait.
        let started = tokio::time::Instant::now();
        let _read = controller.compute(ONE).await.unwrap();
        assert!(started.elapsed() < Duration::from_millis(100));

        // Two bulk waiters: the first is served first when `held` drops.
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
        assert_eq!(controller.snapshot().bulk_waiting, 2);
        drop(held);
        let (granted, which) = first.await.unwrap().unwrap();
        assert_eq!(which, 1);
        // The second waits out the bound while the first holds the capacity.
        let refused = second.await.unwrap().unwrap_err();
        assert_eq!(refused, RejectReason::BulkComputeExceeded { cap: 1 });
        assert!(started.elapsed() >= WAIT);
        let snapshot = controller.snapshot();
        assert_eq!((snapshot.bulk_waiting, snapshot.bulk_compute_count), (0, 1));
        drop(granted);
        assert_eq!(controller.snapshot().bulk_compute_count, 0);
        assert_eq!(
            WAIT,
            ComputeClass::Bulk.admission_wait(WAIT),
            "bulk waits the bound"
        );
        assert_eq!(Duration::ZERO, ComputeClass::Serving.admission_wait(WAIT));
    }

    /// A bulk waiter whose future is dropped leaves the queue, so the next
    /// waiter is not stuck behind it.
    #[tokio::test]
    async fn a_dropped_bulk_waiter_leaves_the_queue() {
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
        assert_eq!(controller.snapshot().bulk_waiting, 0);
    }

    /// The limit is the `compute_inflight_max` setting, read from the
    /// environment like the rest, and unlimited when it is `0` or unset.
    #[test]
    fn the_environment_constructor_reads_the_setting() {
        let expected = omnigraph::settings::from_env()
            .unwrap()
            .0
            .compute_inflight_max()
            .map(std::num::NonZeroU32::get);
        assert_eq!(
            WorkloadController::from_env().limits().compute_inflight_max,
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
