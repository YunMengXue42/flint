//! Pi-inspired dual mid-turn input queue (`Steering` vs `FollowUp`) + cancellation handle.
//!
//! - **Steering**: drained at the tool-batch boundary right before the next model call so the user
//!   can redirect an active loop without aborting an in-flight write tool mid-mutation.
//! - **Follow-up**: drained only after the active turn naturally settles, enabling smooth chaining
//!   of queued tasks without disturbing the current tool loop.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tokio_util::sync::CancellationToken;

/// One queued user message (text + optional inline image parts).
#[derive(Debug, Clone)]
pub struct QueuedInput {
    pub id: String,
    pub text: String,
    pub images: Vec<Value>,
}

impl QueuedInput {
    pub fn new(text: impl Into<String>, images: Vec<Value>) -> Self {
        Self {
            id: uuid::Uuid::new_v4().simple().to_string(),
            text: text.into(),
            images,
        }
    }
}

#[derive(Debug, Default)]
struct SteeringQueue {
    accepting: bool,
    items: VecDeque<QueuedInput>,
}

/// Thread-safe concurrent control handle shared between the host UI and a running `KernelSession`.
#[derive(Clone, Default)]
pub struct DualInputQueue {
    steering: Arc<Mutex<SteeringQueue>>,
    follow_up: Arc<Mutex<VecDeque<QueuedInput>>>,
    cancel: Arc<Mutex<CancellationToken>>,
    cancel_epoch: Arc<AtomicU64>,
}

impl DualInputQueue {
    pub fn new() -> Self {
        Self {
            steering: Arc::new(Mutex::new(SteeringQueue::default())),
            follow_up: Arc::new(Mutex::new(VecDeque::new())),
            cancel: Arc::new(Mutex::new(CancellationToken::new())),
            cancel_epoch: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Mark the active turn as accepting mid-turn steering directives.
    pub fn open_steering(&self) {
        if let Ok(mut q) = self.steering.lock() {
            q.accepting = true;
        }
    }

    /// Atomically close mid-turn steering intake and return any unconsumed steering items
    /// that arrived before closure. Once closed, [`Self::try_push_steering`] returns `None`.
    pub fn close_steering(&self) -> Vec<QueuedInput> {
        self.steering
            .lock()
            .map(|mut q| {
                q.accepting = false;
                q.items.drain(..).collect()
            })
            .unwrap_or_default()
    }

    /// Enqueue a mid-turn steering message only if the active turn is still accepting steering.
    /// Returns `None` once the turn has entered its closing / post-turn checkpoint phase.
    pub fn try_push_steering(&self, text: impl Into<String>, images: Vec<Value>) -> Option<String> {
        let mut q = self.steering.lock().ok()?;
        if !q.accepting {
            return None;
        }
        let item = QueuedInput::new(text, images);
        let id = item.id.clone();
        q.items.push_back(item);
        Some(id)
    }

    /// Enqueue a mid-turn steering message unconditionally (used by tests and direct harness callers).
    pub fn push_steering(&self, text: impl Into<String>, images: Vec<Value>) -> String {
        let item = QueuedInput::new(text, images);
        let id = item.id.clone();
        if let Ok(mut q) = self.steering.lock() {
            q.items.push_back(item);
        }
        id
    }

    /// Re-queue unconsumed steering directives at the front of `follow_up` (preserving FIFO order)
    /// so directives arriving at a turn boundary are never silently dropped.
    pub fn requeue_steering_as_follow_up(&self, items: Vec<QueuedInput>) {
        if items.is_empty() {
            return;
        }
        if let Ok(mut q) = self.follow_up.lock() {
            for item in items.into_iter().rev() {
                q.push_front(item);
            }
        }
    }

    /// Enqueue a follow-up prompt (delivered only after the current turn naturally settles).
    pub fn push_follow_up(&self, text: impl Into<String>, images: Vec<Value>) -> String {
        let item = QueuedInput::new(text, images);
        let id = item.id.clone();
        if let Ok(mut q) = self.follow_up.lock() {
            q.push_back(item);
        }
        id
    }

    /// Drain all pending steering inputs in FIFO order.
    pub fn drain_steering(&self) -> Vec<QueuedInput> {
        self.steering
            .lock()
            .map(|mut q| q.items.drain(..).collect())
            .unwrap_or_default()
    }

    /// Pop the next queued follow-up task (FIFO) after turn settlement.
    pub fn pop_follow_up(&self) -> Option<QueuedInput> {
        self.follow_up.lock().ok().and_then(|mut q| q.pop_front())
    }

    pub fn pending_steering_count(&self) -> usize {
        self.steering.lock().map(|q| q.items.len()).unwrap_or(0)
    }

    pub fn pending_follow_up_count(&self) -> usize {
        self.follow_up.lock().map(|q| q.len()).unwrap_or(0)
    }

    /// Immediately cancel the active model call or running tool batch and clear queued inputs.
    pub fn cancel(&self) {
        if let Ok(tok) = self.cancel.lock() {
            self.cancel_epoch.fetch_add(1, Ordering::SeqCst);
            tok.cancel();
        }
        if let Ok(mut q) = self.steering.lock() {
            q.accepting = false;
            q.items.clear();
        }
        if let Ok(mut q) = self.follow_up.lock() {
            q.clear();
        }
    }

    /// Current monotonic cancellation generation (incremented on every [`Self::cancel`] call).
    pub fn cancel_epoch(&self) -> u64 {
        self.cancel_epoch.load(Ordering::SeqCst)
    }

    /// Replace the cancellation token at the start of a new interactive turn.
    pub fn reset_cancel(&self) -> CancellationToken {
        let fresh = CancellationToken::new();
        if let Ok(mut tok) = self.cancel.lock() {
            *tok = fresh.clone();
        }
        fresh
    }

    /// Atomically replace the cancellation token only if no [`Self::cancel`] occurred since
    /// `expected_epoch`. If a cancel arrived in the meantime, returns an already-cancelled token
    /// so startup cancellation is never swallowed.
    pub fn reset_cancel_since(&self, expected_epoch: u64) -> CancellationToken {
        let fresh = CancellationToken::new();
        if let Ok(mut tok) = self.cancel.lock() {
            if self.cancel_epoch.load(Ordering::SeqCst) != expected_epoch {
                fresh.cancel();
                return fresh;
            }
            *tok = fresh.clone();
        }
        fresh
    }

    pub fn current_token(&self) -> CancellationToken {
        self.cancel
            .lock()
            .map(|t| t.clone())
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steering_and_follow_up_queues_are_isolated_and_fifo() {
        let q = DualInputQueue::new();
        q.push_steering("redirect 1", vec![]);
        q.push_steering("redirect 2", vec![]);
        q.push_follow_up("next task 1", vec![]);
        q.push_follow_up("next task 2", vec![]);

        assert_eq!(q.pending_steering_count(), 2);
        assert_eq!(q.pending_follow_up_count(), 2);

        let steered = q.drain_steering();
        assert_eq!(steered.len(), 2);
        assert_eq!(steered[0].text, "redirect 1");
        assert_eq!(steered[1].text, "redirect 2");
        assert_eq!(q.pending_steering_count(), 0);
        // Follow-up queue remains untouched until turn settles.
        assert_eq!(q.pending_follow_up_count(), 2);

        assert_eq!(q.pop_follow_up().unwrap().text, "next task 1");
        assert_eq!(q.pop_follow_up().unwrap().text, "next task 2");
        assert!(q.pop_follow_up().is_none());
    }

    #[test]
    fn cancel_clears_steering_and_follow_up_and_preserves_startup_cancel() {
        let q = DualInputQueue::new();
        q.push_steering("redirect", vec![]);
        q.push_follow_up("follow-up", vec![]);
        let epoch_before = q.cancel_epoch();

        q.cancel();
        assert_eq!(q.pending_steering_count(), 0);
        assert_eq!(q.pending_follow_up_count(), 0);
        assert_eq!(q.cancel_epoch(), epoch_before + 1);

        // Startup cancel must not be swallowed when arming against the pre-cancel epoch.
        let stale_tok = q.reset_cancel_since(epoch_before);
        assert!(stale_tok.is_cancelled());

        // Arming with the current epoch succeeds with a live uncancelled token.
        let fresh_epoch = q.cancel_epoch();
        let live_tok = q.reset_cancel_since(fresh_epoch);
        assert!(!live_tok.is_cancelled());
        q.cancel();
        assert!(live_tok.is_cancelled());
    }

    #[test]
    fn steering_gate_closes_atomically_and_requeues_leftovers_fifo() {
        let q = DualInputQueue::new();
        // Closed by default when no turn is running.
        assert!(q.try_push_steering("too early", vec![]).is_none());

        q.open_steering();
        assert!(q.try_push_steering("late-1", vec![]).is_some());
        assert!(q.try_push_steering("late-2", vec![]).is_some());

        let leftover = q.close_steering();
        assert_eq!(leftover.len(), 2);
        // Once closed, late steering is rejected instead of silently dropped.
        assert!(q.try_push_steering("during checkpoint", vec![]).is_none());

        q.push_follow_up("existing-follow-up", vec![]);
        q.requeue_steering_as_follow_up(leftover);
        assert_eq!(q.pop_follow_up().unwrap().text, "late-1");
        assert_eq!(q.pop_follow_up().unwrap().text, "late-2");
        assert_eq!(q.pop_follow_up().unwrap().text, "existing-follow-up");
    }
}
