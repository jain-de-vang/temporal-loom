use crate::config::MIN_TAIL_SUBCHUNK_BYTES;
use crate::error::{LoomError, LoomResult};
use crate::net::SpeedMonitor;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, watch};

const MIN_HEDGE_REMAINING_BYTES: u64 = 128 * 1024;
const HEDGE_ELAPSED_THRESHOLD: Duration = Duration::from_millis(650);
const HEDGE_EXTREME_ASYMMETRY_THRESHOLD: Duration = Duration::from_millis(300);
const HEDGE_STALL_THRESHOLD: Duration = Duration::from_millis(650);
const HEDGE_SPEED_RATIO: f64 = 1.25;
const HEDGE_EXTREME_RATIO: f64 = 4.0;
const SLOW_LINK_CHUNK_TIME_SECS: f64 = 2.5;
/// When a peer is strictly below 10% of a healthy faster adapter's measured speed,
/// temporarily gate it from grabbing new chunks so extreme asymmetry never slows downloads
/// or wastes HTTP Range requests on rate-limited servers.
const ASYMMETRY_GATE_RATIO: f64 = 0.10;
const ASYMMETRY_MIN_FAST_BPS: f64 = 512.0 * 1024.0;

#[derive(Debug, Clone)]
pub struct ChunkTask {
    pub chunk_id: usize,
    pub req_start: u64,
    pub req_end: u64,
    pub is_hedge: bool,
    pub attempt_id: u64,
    pub cancel_rx: watch::Receiver<bool>,
}

#[derive(Debug, Clone)]
pub enum NextWork {
    Task(ChunkTask),
    Wait(Duration),
    Done,
    Aborted,
}

struct ChunkEntry {
    start: u64,
    end: u64,
    committed_next: u64,
    state: ChunkState,
    retries: usize,
    preferred_adapter: Option<usize>,
    failed_adapters: Vec<usize>,
    primary_attempt: Option<ActiveAttempt>,
    hedge_attempt: Option<ActiveAttempt>,
}

struct ActiveAttempt {
    attempt_id: u64,
    adapter_index: usize,
    started_at: Instant,
    last_progress_at: Instant,
    cancel_tx: watch::Sender<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChunkState {
    Pending,
    InFlight,
    Done,
}

struct SchedulerState {
    chunks: Vec<ChunkEntry>,
    completed_count: usize,
    next_attempt_id: u64,
    fatal_error: Option<LoomError>,
    active_workers_per_adapter: Vec<usize>,
}

pub struct ChunkScheduler {
    state: Mutex<SchedulerState>,
    notify: Notify,
    speed: Arc<SpeedMonitor>,
    adapter_count: usize,
    max_retries: usize,
    max_workers_per_adapter: usize,
    adaptive_allocation: bool,
    adaptive_workers: bool,
    enable_hedging: bool,
    enable_asymmetry_gating: bool,
}

impl ChunkScheduler {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        total_size: u64,
        chunk_size: u64,
        adapter_count: usize,
        speed: Arc<SpeedMonitor>,
        max_retries: usize,
        max_workers_per_adapter: usize,
        adaptive_allocation: bool,
        adaptive_workers: bool,
        enable_hedging: bool,
    ) -> Arc<Self> {
        Self::new_with_options(
            total_size,
            chunk_size,
            adapter_count,
            speed,
            max_retries,
            max_workers_per_adapter,
            adaptive_allocation,
            adaptive_workers,
            enable_hedging,
            true,
            &[],
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_options(
        total_size: u64,
        chunk_size: u64,
        adapter_count: usize,
        speed: Arc<SpeedMonitor>,
        max_retries: usize,
        max_workers_per_adapter: usize,
        adaptive_allocation: bool,
        adaptive_workers: bool,
        enable_hedging: bool,
        enable_asymmetry_gating: bool,
        pre_completed: &[(u64, u64)],
    ) -> Arc<Self> {
        let mut chunks = Vec::new();
        let mut completed_count = 0usize;
        let mut offset = 0u64;
        let mut id = 0usize;
        while offset < total_size {
            let end = (offset + chunk_size - 1).min(total_size - 1);
            let preferred_adapter = if !adaptive_allocation && adapter_count > 0 {
                Some(id % adapter_count)
            } else {
                None
            };
            let already_done = pre_completed.iter().any(|&(s, e)| s == offset && e == end);
            if already_done {
                completed_count += 1;
            }
            chunks.push(ChunkEntry {
                start: offset,
                end,
                committed_next: if already_done { end + 1 } else { offset },
                state: if already_done {
                    ChunkState::Done
                } else {
                    ChunkState::Pending
                },
                retries: 0,
                preferred_adapter,
                failed_adapters: Vec::new(),
                primary_attempt: None,
                hedge_attempt: None,
            });
            offset = end + 1;
            id += 1;
        }

        Arc::new(Self {
            state: Mutex::new(SchedulerState {
                chunks,
                completed_count,
                next_attempt_id: 1,
                fatal_error: None,
                active_workers_per_adapter: vec![0; adapter_count],
            }),
            notify: Notify::new(),
            speed,
            adapter_count,
            max_retries,
            max_workers_per_adapter,
            adaptive_allocation,
            adaptive_workers,
            enable_hedging,
            enable_asymmetry_gating,
        })
    }

    pub fn completed_ranges(&self) -> Vec<(u64, u64)> {
        let st = self.state.lock().unwrap();
        st.chunks
            .iter()
            .filter(|c| c.state == ChunkState::Done)
            .map(|c| (c.start, c.end))
            .collect()
    }

    pub fn chunk_count(&self) -> usize {
        self.state.lock().unwrap().chunks.len()
    }

    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    pub fn take_fatal_error(&self) -> Option<LoomError> {
        self.state
            .lock()
            .unwrap()
            .fatal_error
            .as_ref()
            .map(LoomError::clone_preserving_variant)
    }

    pub fn active_workers(&self, adapter_index: usize) -> usize {
        self.state
            .lock()
            .unwrap()
            .active_workers_per_adapter
            .get(adapter_index)
            .copied()
            .unwrap_or(0)
    }

    pub fn active_mask(&self) -> Vec<bool> {
        self.state
            .lock()
            .unwrap()
            .active_workers_per_adapter
            .iter()
            .map(|&n| n > 0)
            .collect()
    }

    /// Returns true if `adapter_index` is currently gated due to extreme throughput asymmetry
    /// relative to at least one healthy, non-quota-exceeded peer.
    pub fn is_asymmetry_gated(&self, adapter_index: usize) -> bool {
        if !self.enable_asymmetry_gating || !self.adaptive_allocation || self.adapter_count <= 1 {
            return false;
        }
        let my_speed = self.speed.effective_bps(adapter_index);
        if my_speed <= 0.0 {
            return false;
        }
        let mut best_healthy_peer = 0.0f64;
        for i in 0..self.adapter_count {
            if i == adapter_index {
                continue;
            }
            if self.speed.is_quota_exceeded(i) || self.speed.cooldown_remaining(i).is_some() {
                continue;
            }
            let peer_bps = self.speed.effective_bps(i);
            if peer_bps > best_healthy_peer {
                best_healthy_peer = peer_bps;
            }
        }
        best_healthy_peer >= ASYMMETRY_MIN_FAST_BPS
            && my_speed < best_healthy_peer * ASYMMETRY_GATE_RATIO
    }

    pub fn allowed_workers(&self, adapter_index: usize) -> usize {
        if !self.adaptive_workers || self.adapter_count <= 1 {
            return self.max_workers_per_adapter;
        }
        let my_speed = self.speed.effective_bps(adapter_index);
        let total = self.speed.total_effective_bps();
        if total <= 0.0 || my_speed <= 0.0 {
            return 1;
        }
        if self.is_asymmetry_gated(adapter_index) {
            return 0;
        }
        let share = my_speed / total;
        let scaled =
            (share * (self.adapter_count * self.max_workers_per_adapter) as f64).round() as usize;
        scaled.clamp(1, self.max_workers_per_adapter)
    }

    pub fn verify_full_coverage(&self, expected_size: u64) -> LoomResult<()> {
        let st = self.state.lock().unwrap();
        let mut ranges: Vec<(u64, u64, ChunkState)> = st
            .chunks
            .iter()
            .map(|c| (c.start, c.end, c.state))
            .collect();
        ranges.sort_by_key(|(s, e, _)| (*s, *e));

        let mut cursor = 0u64;
        for (start, end, state) in ranges {
            if state != ChunkState::Done {
                return Err(LoomError::Integrity(format!(
                    "Incomplete chunk range {start}-{end} before finalize"
                )));
            }
            if start != cursor || end < start {
                return Err(LoomError::Integrity(format!(
                    "Chunk coverage gap or overlap: expected start {cursor}, got {start}-{end}"
                )));
            }
            cursor = end.saturating_add(1);
        }
        if cursor != expected_size {
            return Err(LoomError::Integrity(format!(
                "Chunk coverage size mismatch: covered {cursor} bytes, expected {expected_size}"
            )));
        }
        Ok(())
    }

    fn decrement_active(st: &mut SchedulerState, adapter_index: usize) {
        if let Some(slot) = st.active_workers_per_adapter.get_mut(adapter_index) {
            *slot = slot.saturating_sub(1);
        }
    }

    pub fn next_work(&self, adapter_index: usize, worker_slot: usize) -> NextWork {
        {
            let mut st = self.state.lock().unwrap();
            if st.fatal_error.is_some() {
                return NextWork::Aborted;
            }
            if st.completed_count >= st.chunks.len() {
                return NextWork::Done;
            }
            if self.speed.all_quotas_exceeded() {
                st.fatal_error = Some(LoomError::QuotaExceeded(
                    "All enabled network adapters reached their configured data quota.".into(),
                ));
                self.notify.notify_waiters();
                return NextWork::Aborted;
            }
        }

        // Stop assigning new work to an adapter whose data quota is exhausted.
        if self.speed.is_quota_exceeded(adapter_index) {
            return NextWork::Wait(Duration::from_millis(250));
        }

        // Always honor cooldowns (429/503 Retry-After and transient/circuit-breaker backoff).
        if let Some(rem) = self.speed.cooldown_remaining(adapter_index) {
            return NextWork::Wait(rem.min(Duration::from_millis(250)));
        }

        if worker_slot >= self.allowed_workers(adapter_index) {
            return NextWork::Wait(Duration::from_millis(200));
        }

        let mut st = self.state.lock().unwrap();
        if st.fatal_error.is_some() {
            return NextWork::Aborted;
        }
        if st.completed_count >= st.chunks.len() {
            return NextWork::Done;
        }

        let chosen_idx = if self.adaptive_allocation {
            st.chunks
                .iter()
                .enumerate()
                .find(|(_, c)| {
                    c.state == ChunkState::Pending && !c.failed_adapters.contains(&adapter_index)
                })
                .map(|(i, _)| i)
                .or_else(|| {
                    st.chunks
                        .iter()
                        .enumerate()
                        .find(|(_, c)| c.state == ChunkState::Pending)
                        .map(|(i, _)| i)
                })
        } else {
            st.chunks
                .iter()
                .enumerate()
                .find(|(_, c)| {
                    c.state == ChunkState::Pending && c.preferred_adapter == Some(adapter_index)
                })
                .map(|(i, _)| i)
                .or_else(|| {
                    st.chunks
                        .iter()
                        .enumerate()
                        .find(|(_, c)| {
                            c.state == ChunkState::Pending
                                && !c.failed_adapters.is_empty()
                                && !c.failed_adapters.contains(&adapter_index)
                        })
                        .map(|(i, _)| i)
                })
        };

        if let Some(idx) = chosen_idx {
            if self.adaptive_allocation && self.adapter_count > 1 {
                let pending_count = st
                    .chunks
                    .iter()
                    .filter(|c| c.state == ChunkState::Pending)
                    .count();
                let my_speed = self.speed.effective_bps(adapter_index);
                let total_speed = self.speed.total_effective_bps();
                let is_slow_link = total_speed > 0.0
                    && my_speed > 0.0
                    && (my_speed / total_speed) < (0.75 / self.adapter_count as f64);
                let rem = st.chunks[idx].end - st.chunks[idx].committed_next + 1;
                let projected_slow =
                    is_slow_link && (rem as f64 / my_speed) > SLOW_LINK_CHUNK_TIME_SECS;
                let near_tail = is_slow_link && pending_count <= self.adapter_count;

                if (projected_slow || near_tail) && rem >= MIN_TAIL_SUBCHUNK_BYTES * 2 {
                    let target_len = ((my_speed * SLOW_LINK_CHUNK_TIME_SECS) as u64)
                        .clamp(MIN_TAIL_SUBCHUNK_BYTES, rem / 2);
                    let give_len = if near_tail {
                        MIN_TAIL_SUBCHUNK_BYTES
                    } else {
                        target_len
                    };
                    let mid = st.chunks[idx].committed_next + give_len - 1;
                    let tail_end = st.chunks[idx].end;
                    if mid < tail_end {
                        st.chunks[idx].end = mid;
                        st.chunks.push(ChunkEntry {
                            start: mid + 1,
                            end: tail_end,
                            committed_next: mid + 1,
                            state: ChunkState::Pending,
                            retries: 0,
                            preferred_adapter: None,
                            failed_adapters: Vec::new(),
                            primary_attempt: None,
                            hedge_attempt: None,
                        });
                    }
                }
            }

            let now = Instant::now();
            let attempt_id = st.next_attempt_id;
            st.next_attempt_id += 1;
            let (cancel_tx, cancel_rx) = watch::channel(false);
            let req_start = st.chunks[idx].committed_next;
            let req_end = st.chunks[idx].end;
            let c = &mut st.chunks[idx];
            c.state = ChunkState::InFlight;
            c.primary_attempt = Some(ActiveAttempt {
                attempt_id,
                adapter_index,
                started_at: now,
                last_progress_at: now,
                cancel_tx,
            });
            st.active_workers_per_adapter[adapter_index] += 1;
            return NextWork::Task(ChunkTask {
                chunk_id: idx,
                req_start,
                req_end,
                is_hedge: false,
                attempt_id,
                cancel_rx,
            });
        }

        if self.enable_hedging && self.adapter_count > 1 {
            let my_speed = self.speed.effective_bps(adapter_index);
            let hedge_candidate = st
                .chunks
                .iter()
                .enumerate()
                .filter(|(_, c)| {
                    if c.state != ChunkState::InFlight || c.hedge_attempt.is_some() {
                        return false;
                    }
                    let Some(primary) = &c.primary_attempt else {
                        return false;
                    };
                    if primary.adapter_index == adapter_index {
                        return false;
                    }
                    let remaining = c.end.saturating_sub(c.committed_next) + 1;
                    if remaining < MIN_HEDGE_REMAINING_BYTES {
                        return false;
                    }
                    let primary_speed = self.speed.effective_bps(primary.adapter_index);
                    let extreme_asymmetry = my_speed > 0.0
                        && primary_speed > 0.0
                        && my_speed >= primary_speed * HEDGE_EXTREME_RATIO;
                    let aged = primary.started_at.elapsed() >= HEDGE_ELAPSED_THRESHOLD;
                    let fast_rescue = extreme_asymmetry
                        && primary.started_at.elapsed() >= HEDGE_EXTREME_ASYMMETRY_THRESHOLD;
                    let stalled = primary.last_progress_at.elapsed() >= HEDGE_STALL_THRESHOLD;
                    let primary_cooling = self
                        .speed
                        .cooldown_remaining(primary.adapter_index)
                        .is_some();
                    if !(aged || fast_rescue || stalled || primary_cooling) {
                        return false;
                    }
                    if stalled || primary_cooling || fast_rescue {
                        return true;
                    }
                    if primary_speed <= 0.0 {
                        return true;
                    }
                    // Only hedge a healthy progressing chunk when this idle peer is genuinely
                    // faster AND expected to beat the primary even after connect/TTFB overhead.
                    if my_speed <= primary_speed * HEDGE_SPEED_RATIO {
                        return false;
                    }
                    let primary_rem_secs = remaining as f64 / primary_speed;
                    let hedge_est_secs = 0.35 + (remaining as f64 / my_speed);
                    primary_rem_secs > hedge_est_secs
                })
                .max_by_key(|(_, c)| c.end.saturating_sub(c.committed_next))
                .map(|(i, _)| i);

            if let Some(idx) = hedge_candidate {
                let now = Instant::now();
                let attempt_id = st.next_attempt_id;
                st.next_attempt_id += 1;
                let (cancel_tx, cancel_rx) = watch::channel(false);
                let req_start = st.chunks[idx].committed_next;
                let req_end = st.chunks[idx].end;
                st.chunks[idx].hedge_attempt = Some(ActiveAttempt {
                    attempt_id,
                    adapter_index,
                    started_at: now,
                    last_progress_at: now,
                    cancel_tx,
                });
                st.active_workers_per_adapter[adapter_index] += 1;
                return NextWork::Task(ChunkTask {
                    chunk_id: idx,
                    req_start,
                    req_end,
                    is_hedge: true,
                    attempt_id,
                    cancel_rx,
                });
            }
        }

        NextWork::Wait(Duration::from_millis(150))
    }

    pub fn advance_primary_offset(&self, chunk_id: usize, attempt_id: u64, new_next: u64) -> bool {
        let mut st = self.state.lock().unwrap();
        let Some(c) = st.chunks.get_mut(chunk_id) else {
            return false;
        };
        if c.state != ChunkState::InFlight {
            return false;
        }
        let Some(primary) = c.primary_attempt.as_mut() else {
            return false;
        };
        if primary.attempt_id != attempt_id {
            return false;
        }
        if new_next > c.committed_next && new_next <= c.end + 1 {
            c.committed_next = new_next;
            primary.last_progress_at = Instant::now();
        }
        true
    }

    pub fn complete_attempt(
        &self,
        chunk_id: usize,
        attempt_id: u64,
        adapter_index: usize,
        is_hedge: bool,
    ) -> bool {
        let won = {
            let mut st = self.state.lock().unwrap();
            let Some(c) = st.chunks.get_mut(chunk_id) else {
                Self::decrement_active(&mut st, adapter_index);
                return false;
            };
            let matches_owner = if is_hedge {
                c.hedge_attempt.as_ref().map(|a| a.attempt_id) == Some(attempt_id)
            } else {
                c.primary_attempt.as_ref().map(|a| a.attempt_id) == Some(attempt_id)
            };
            if c.state == ChunkState::Done {
                if c.primary_attempt.as_ref().map(|a| a.attempt_id) == Some(attempt_id) {
                    c.primary_attempt = None;
                }
                if c.hedge_attempt.as_ref().map(|a| a.attempt_id) == Some(attempt_id) {
                    c.hedge_attempt = None;
                }
                Self::decrement_active(&mut st, adapter_index);
                return false;
            }
            if !matches_owner {
                Self::decrement_active(&mut st, adapter_index);
                return false;
            }

            if is_hedge {
                if let Some(p) = c.primary_attempt.take() {
                    let _ = p.cancel_tx.send(true);
                }
                c.hedge_attempt = None;
            } else {
                if let Some(h) = c.hedge_attempt.take() {
                    let _ = h.cancel_tx.send(true);
                }
                c.primary_attempt = None;
            }

            c.committed_next = c.end + 1;
            c.state = ChunkState::Done;
            st.completed_count += 1;
            Self::decrement_active(&mut st, adapter_index);
            true
        };

        if won {
            self.speed.record_chunk_completed(adapter_index, is_hedge);
        }
        self.notify.notify_waiters();
        won
    }

    pub fn claim_hedge_win(&self, chunk_id: usize, attempt_id: u64) -> bool {
        let mut st = self.state.lock().unwrap();
        let Some(c) = st.chunks.get_mut(chunk_id) else {
            return false;
        };
        if c.state != ChunkState::InFlight {
            return false;
        }
        let is_hedge_owner = c
            .hedge_attempt
            .as_ref()
            .map(|a| a.attempt_id == attempt_id)
            .unwrap_or(false);
        if !is_hedge_owner {
            return false;
        }
        if let Some(p) = c.primary_attempt.take() {
            let _ = p.cancel_tx.send(true);
        }
        c.state = ChunkState::Done;
        c.committed_next = c.end + 1;
        c.hedge_attempt = None;
        st.completed_count += 1;
        true
    }

    pub fn release_hedge_worker(&self, adapter_index: usize, won: bool) {
        {
            let mut st = self.state.lock().unwrap();
            Self::decrement_active(&mut st, adapter_index);
        }
        if won {
            self.speed.record_chunk_completed(adapter_index, true);
        }
        self.notify.notify_waiters();
    }

    pub fn fail_attempt(
        &self,
        chunk_id: usize,
        attempt_id: u64,
        adapter_index: usize,
        is_hedge: bool,
        err: &LoomError,
        was_cancelled_by_peer: bool,
    ) {
        if err.is_hard_fatal() || (err.is_fatal_for_download() && !was_cancelled_by_peer) {
            let mut st = self.state.lock().unwrap();
            Self::decrement_active(&mut st, adapter_index);
            if st.fatal_error.is_none() {
                st.fatal_error = Some(err.clone_preserving_variant());
            }
            if let Some(c) = st.chunks.get_mut(chunk_id) {
                if let Some(p) = c.primary_attempt.take() {
                    let _ = p.cancel_tx.send(true);
                }
                if let Some(h) = c.hedge_attempt.take() {
                    let _ = h.cancel_tx.send(true);
                }
            }
            self.notify.notify_waiters();
            return;
        }

        if !was_cancelled_by_peer {
            if let LoomError::RateLimited { retry_after_ms, .. } = err {
                let min_ms = retry_after_ms.unwrap_or(2_500);
                self.speed
                    .record_failure_with_cooldown(adapter_index, true, Some(min_ms));
            } else {
                self.speed.record_failure(adapter_index, true);
            }
        }

        let mut st = self.state.lock().unwrap();
        Self::decrement_active(&mut st, adapter_index);
        let Some(c) = st.chunks.get_mut(chunk_id) else {
            return;
        };
        if c.state == ChunkState::Done {
            return;
        }

        if !was_cancelled_by_peer {
            if !c.failed_adapters.contains(&adapter_index) {
                c.failed_adapters.push(adapter_index);
            }
            if !is_hedge || c.primary_attempt.is_none() {
                c.retries += 1;
                self.speed.record_retry(adapter_index);
            }
        }

        if is_hedge {
            if c.hedge_attempt.as_ref().map(|a| a.attempt_id) == Some(attempt_id) {
                c.hedge_attempt = None;
            }
            if c.primary_attempt.is_some() {
                self.notify.notify_waiters();
                return;
            }
        } else {
            if c.primary_attempt.as_ref().map(|a| a.attempt_id) == Some(attempt_id) {
                c.primary_attempt = None;
            }
            if c.hedge_attempt.is_some() {
                self.notify.notify_waiters();
                return;
            }
        }

        if was_cancelled_by_peer {
            c.state = ChunkState::Pending;
            self.notify.notify_waiters();
            return;
        }

        let max_total_attempts = self
            .max_retries
            .saturating_mul(self.adapter_count.max(1))
            .max(self.max_retries);
        let exceed_err = if c.retries > max_total_attempts {
            Some(LoomError::AllAttemptsFailed(format!(
                "Chunk {} (bytes {}-{}) exceeded retry limit ({}): {}",
                chunk_id + 1,
                c.start,
                c.end,
                max_total_attempts,
                err
            )))
        } else {
            if c.failed_adapters.len() >= self.adapter_count {
                c.failed_adapters.clear();
            }
            c.state = ChunkState::Pending;
            None
        };
        if let Some(fatal) = exceed_err {
            if st.fatal_error.is_none() {
                st.fatal_error = Some(fatal);
            }
        }

        self.notify.notify_waiters();
    }

    pub fn cancel_all(&self, reason: &str) {
        let mut st = self.state.lock().unwrap();
        if st.fatal_error.is_none() {
            st.fatal_error = Some(if reason == "Cancelled by user" {
                LoomError::Cancelled
            } else {
                LoomError::AllAttemptsFailed(reason.to_string())
            });
        }
        for c in &mut st.chunks {
            if let Some(p) = c.primary_attempt.take() {
                let _ = p.cancel_tx.send(true);
            }
            if let Some(h) = c.hedge_attempt.take() {
                let _ = h.cancel_tx.send(true);
            }
        }
        self.notify.notify_waiters();
    }
}
