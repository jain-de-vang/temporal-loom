use crate::engine::scheduler::{ChunkScheduler, ChunkTask, NextWork};
use crate::error::{LoomError, LoomResult};
use crate::http::{RemoteFileInfo, parse_content_range, parse_unsatisfiable_total};
use crate::net::{BoundClient, SpeedMonitor};
use crate::storage::FileWriteHandle;
use reqwest::header::{
    ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_RANGE, ETAG, IF_RANGE, LAST_MODIFIED, RANGE,
    RETRY_AFTER,
};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use tokio::sync::watch;

pub async fn race2<A, B>(mut first: Pin<&mut A>, mut second: Pin<&mut B>) -> bool
where
    A: Future,
    B: Future,
{
    std::future::poll_fn(|cx| {
        if first.as_mut().poll(cx).is_ready() {
            return Poll::Ready(true);
        }
        if second.as_mut().poll(cx).is_ready() {
            return Poll::Ready(false);
        }
        Poll::Pending
    })
    .await
}

async fn wait_for_true(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

async fn race_with_cancel<F: Future>(
    fut: F,
    peer_cancel: &mut watch::Receiver<bool>,
    global_cancel: &mut watch::Receiver<bool>,
) -> Option<F::Output> {
    let mut fut = std::pin::pin!(fut);
    let mut peer = std::pin::pin!(wait_for_true(peer_cancel));
    let mut global = std::pin::pin!(wait_for_true(global_cancel));
    std::future::poll_fn(|cx| {
        if let Poll::Ready(val) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(val));
        }
        if peer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        if global.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

pub struct WorkerContext {
    pub adapter_index: usize,
    pub worker_slot: usize,
    pub bound: BoundClient,
    pub remote: Arc<RemoteFileInfo>,
    pub scheduler: Arc<ChunkScheduler>,
    pub speed: Arc<SpeedMonitor>,
    pub writer: FileWriteHandle,
    pub global_cancel: watch::Receiver<bool>,
    pub verbose: bool,
    pub started_at: std::time::Instant,
}

pub async fn run_worker(ctx: WorkerContext) {
    loop {
        if *ctx.global_cancel.borrow() {
            return;
        }

        // Pre-register notification before checking next_work() to eliminate lost wakeups.
        let notified = ctx.scheduler.notified();
        match ctx.scheduler.next_work(ctx.adapter_index, ctx.worker_slot) {
            NextWork::Done | NextWork::Aborted => return,
            NextWork::Wait(dur) => {
                let mut cancel = ctx.global_cancel.clone();
                let mut sleep = std::pin::pin!(tokio::time::sleep(dur));
                let mut notify = std::pin::pin!(notified);
                let mut cancel_true = std::pin::pin!(wait_for_true(&mut cancel));
                let _ = std::future::poll_fn(|cx| {
                    if sleep.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(());
                    }
                    if notify.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(());
                    }
                    if cancel_true.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(());
                    }
                    Poll::Pending
                })
                .await;
                if *ctx.global_cancel.borrow() {
                    return;
                }
            }
            NextWork::Task(task) => {
                let is_hedge = task.is_hedge;
                let chunk_id = task.chunk_id;
                let attempt_id = task.attempt_id;
                let req_start = task.req_start;
                let req_end = task.req_end;
                let hedge_cancel = task.cancel_rx.clone();

                let result = execute_chunk(&ctx, task).await;
                let cancelled_by_peer = *hedge_cancel.borrow();

                match result {
                    Ok(Some(hedge_buf)) => {
                        let won = ctx.scheduler.claim_hedge_win(chunk_id, attempt_id);
                        if won {
                            if let Err(e) = ctx.writer.write_all_at(req_start, &hedge_buf) {
                                ctx.scheduler.cancel_all(&format!("Disk write error: {e}"));
                                ctx.scheduler.release_hedge_worker(ctx.adapter_index, false);
                                return;
                            }
                            ctx.scheduler.release_hedge_worker(ctx.adapter_index, true);
                        } else {
                            ctx.scheduler.release_hedge_worker(ctx.adapter_index, false);
                        }
                        if ctx.verbose {
                            eprintln!(
                                "[{:5.2}s] {} w{} HEDGE-{} chunk {} ({req_start}-{req_end})",
                                ctx.started_at.elapsed().as_secs_f64(),
                                ctx.bound.adapter.short_label(),
                                ctx.worker_slot,
                                if won { "WON" } else { "LOST" },
                                chunk_id + 1
                            );
                        }
                    }
                    Ok(None) => {
                        if ctx.verbose {
                            eprintln!(
                                "[{:5.2}s] {} w{} DONE chunk {} ({req_start}-{req_end}, hedge={is_hedge})",
                                ctx.started_at.elapsed().as_secs_f64(),
                                ctx.bound.adapter.short_label(),
                                ctx.worker_slot,
                                chunk_id + 1
                            );
                        }
                        let _ = ctx.scheduler.complete_attempt(
                            chunk_id,
                            attempt_id,
                            ctx.adapter_index,
                            is_hedge,
                        );
                    }
                    Err(err) => {
                        if ctx.verbose && !cancelled_by_peer {
                            eprintln!(
                                "[{:5.2}s] {} w{} FAIL chunk {} (start={req_start}, end={req_end}, hedge={is_hedge}): {err}",
                                ctx.started_at.elapsed().as_secs_f64(),
                                ctx.bound.adapter.short_label(),
                                ctx.worker_slot,
                                chunk_id + 1
                            );
                        }
                        ctx.scheduler.fail_attempt(
                            chunk_id,
                            attempt_id,
                            ctx.adapter_index,
                            is_hedge,
                            &err,
                            cancelled_by_peer,
                        );
                        if err.is_hard_fatal()
                            || (err.is_fatal_for_download() && !cancelled_by_peer)
                        {
                            return;
                        }
                    }
                }
            }
        }
    }
}

async fn execute_chunk(ctx: &WorkerContext, mut task: ChunkTask) -> LoomResult<Option<Vec<u8>>> {
    let expected_len = task.req_end - task.req_start + 1;
    let mut req = ctx
        .bound
        .client
        .get(&ctx.remote.final_url)
        .header(RANGE, format!("bytes={}-{}", task.req_start, task.req_end))
        .header(ACCEPT_ENCODING, "identity");

    if let Some(if_range) = &ctx.remote.if_range {
        req = req.header(IF_RANGE, if_range);
    }

    let mut global_cancel = ctx.global_cancel.clone();
    let Some(resp_result) =
        race_with_cancel(req.send(), &mut task.cancel_rx, &mut global_cancel).await
    else {
        return Err(LoomError::Cancelled);
    };

    let mut resp = resp_result.map_err(|e| {
        LoomError::Network(format!(
            "{} request failed: {e}",
            ctx.bound.adapter.short_label()
        ))
    })?;

    let status = resp.status().as_u16();
    if status == 412 {
        return Err(LoomError::ValidatorMismatch(
            "Server returned HTTP 412 Precondition Failed".into(),
        ));
    }
    if status == 410 {
        return Err(LoomError::ValidatorMismatch(
            "Server returned HTTP 410 Gone (remote file removed)".into(),
        ));
    }
    if status == 416 {
        if let Some(raw_cr) = resp
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
        {
            if let Some(new_total) = parse_unsatisfiable_total(raw_cr) {
                if new_total != ctx.remote.total_size {
                    return Err(LoomError::ValidatorMismatch(format!(
                        "Remote file size changed from {} to {new_total} (HTTP 416)",
                        ctx.remote.total_size
                    )));
                }
            }
        }
        return Err(LoomError::Http(format!(
            "{} returned HTTP 416 Range Not Satisfiable",
            ctx.bound.adapter.short_label()
        )));
    }
    if status == 200 {
        if ctx.remote.if_range.is_some() {
            return Err(LoomError::ValidatorMismatch(
                "Server returned HTTP 200 instead of 206 for If-Range (file likely changed)".into(),
            ));
        }
        return Err(LoomError::RangeNotSupported(
            "Server returned HTTP 200 instead of 206".into(),
        ));
    }
    if status == 429 || status == 503 {
        let retry_after_ms = resp
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map(|secs| secs.saturating_mul(1000).min(15_000));
        return Err(LoomError::RateLimited {
            message: format!("{} returned HTTP {status}", ctx.bound.adapter.short_label()),
            retry_after_ms,
        });
    }
    if status != 206 {
        return Err(LoomError::Http(format!(
            "{} returned HTTP {status} instead of 206",
            ctx.bound.adapter.short_label()
        )));
    }

    if let Some(ce) = resp
        .headers()
        .get(CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
    {
        let enc = ce.trim();
        if !enc.is_empty() && !enc.eq_ignore_ascii_case("identity") {
            return Err(LoomError::Integrity(format!(
                "Unexpected Content-Encoding '{enc}' on HTTP 206 response (expected identity)"
            )));
        }
    }

    if let Some(expected_etag) = &ctx.remote.etag {
        if let Some(got_etag) = resp.headers().get(ETAG).and_then(|v| v.to_str().ok()) {
            if got_etag.trim() != expected_etag.trim() {
                return Err(LoomError::ValidatorMismatch(format!(
                    "ETag changed from {expected_etag} to {}",
                    got_etag.trim()
                )));
            }
        }
    }
    if let Some(expected_lm) = &ctx.remote.last_modified {
        if let Some(got_lm) = resp
            .headers()
            .get(LAST_MODIFIED)
            .and_then(|v| v.to_str().ok())
        {
            if got_lm.trim() != expected_lm.trim() {
                return Err(LoomError::ValidatorMismatch(format!(
                    "Last-Modified changed from {expected_lm} to {}",
                    got_lm.trim()
                )));
            }
        }
    }

    let raw_cr = resp
        .headers()
        .get(CONTENT_RANGE)
        .ok_or_else(|| LoomError::Http("Missing Content-Range header".into()))?
        .to_str()
        .map_err(|e| LoomError::Http(format!("Invalid Content-Range encoding: {e}")))?;
    let cr = parse_content_range(raw_cr)?;
    if cr.total != ctx.remote.total_size {
        return Err(LoomError::ValidatorMismatch(format!(
            "Remote file size changed from {} to {} (Content-Range: {raw_cr})",
            ctx.remote.total_size, cr.total
        )));
    }
    if cr.start != task.req_start || cr.end != task.req_end {
        return Err(LoomError::Http(format!(
            "Range mismatch: expected {}-{}, got {}-{}",
            task.req_start, task.req_end, cr.start, cr.end
        )));
    }

    let mut received = 0u64;
    let mut hedge_buf = if task.is_hedge {
        Some(Vec::with_capacity(expected_len as usize))
    } else {
        None
    };

    loop {
        if *task.cancel_rx.borrow() || *ctx.global_cancel.borrow() {
            return Err(LoomError::Cancelled);
        }
        let Some(next_chunk) =
            race_with_cancel(resp.chunk(), &mut task.cancel_rx, &mut global_cancel).await
        else {
            return Err(LoomError::Cancelled);
        };
        let bytes_opt = next_chunk.map_err(|e| {
            LoomError::Network(format!(
                "{} read/stall error: {e}",
                ctx.bound.adapter.short_label()
            ))
        })?;
        let Some(bytes) = bytes_opt else {
            break;
        };
        if bytes.is_empty() {
            continue;
        }
        let n = bytes.len() as u64;
        if received + n > expected_len {
            return Err(LoomError::Http(format!(
                "Server sent more bytes than requested range ({} > {expected_len})",
                received + n
            )));
        }

        if let Some(buf) = hedge_buf.as_mut() {
            buf.extend_from_slice(&bytes);
            ctx.speed.record_bytes(ctx.adapter_index, n);
        } else {
            if *task.cancel_rx.borrow() || *ctx.global_cancel.borrow() {
                return Err(LoomError::Cancelled);
            }
            let write_offset = task.req_start + received;
            ctx.writer
                .write_all_at(write_offset, &bytes)
                .map_err(LoomError::Io)?;
            ctx.speed.record_bytes(ctx.adapter_index, n);
            let _ = ctx.scheduler.advance_primary_offset(
                task.chunk_id,
                task.attempt_id,
                write_offset + n,
            );
        }
        received += n;
    }

    if received != expected_len {
        return Err(LoomError::Network(format!(
            "Truncated chunk response: expected {expected_len} bytes, received {received}"
        )));
    }
    Ok(hedge_buf)
}
