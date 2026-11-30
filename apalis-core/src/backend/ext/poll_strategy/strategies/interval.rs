use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use futures_timer::Delay;

use crate::backend::ext::poll_strategy::{
    BackoffConfig, BackoffStrategy, PollSnapshot, PollStrategy,
};

/// Interval-based polling strategy with optional backoff
#[derive(Debug)]
pub struct IntervalStrategy {
    poll_interval: Duration,
    delay: Option<futures_timer::Delay>,
}

impl Clone for IntervalStrategy {
    fn clone(&self) -> Self {
        Self {
            poll_interval: self.poll_interval,
            delay: None,
        }
    }
}

impl IntervalStrategy {
    /// Create a new IntervalStrategy with the specified interval
    #[must_use]
    pub fn new(poll_interval: Duration) -> Self {
        Self {
            poll_interval,
            delay: None,
        }
    }

    /// Get the current polling interval
    #[must_use]
    pub fn poll_interval(&self) -> Duration {
        self.poll_interval
    }

    /// Wrap the IntervalStrategy with a BackoffStrategy
    /// This will apply exponential backoff to the polling interval
    /// based on the provided [`BackoffConfig`].`
    #[must_use]
    pub fn with_backoff(self, config: BackoffConfig) -> BackoffStrategy {
        BackoffStrategy::new(self.poll_interval(), config)
    }
}

impl PollStrategy for IntervalStrategy {
    fn poll_drive(&mut self, cx: &mut Context<'_>, _ps: &PollSnapshot) -> Poll<Option<()>> {
        let interval = self.poll_interval();

        let delay = self.delay.get_or_insert_with(|| Delay::new(interval));

        match Pin::new(delay).poll(cx) {
            Poll::Ready(()) => {
                // Arm the next tick: polling the new Delay registers the waker,
                // otherwise nothing wakes the task when it elapses.
                let mut next = Delay::new(interval);
                if Pin::new(&mut next).poll(cx).is_ready() {
                    // Zero (or already elapsed) interval: ask to be polled again.
                    cx.waker().wake_by_ref();
                }
                self.delay = Some(next);
                Poll::Ready(Some(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Wake, Waker},
    };

    use super::*;

    struct CountingWaker(AtomicUsize);

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn wait_for_wakes_above(waker: &CountingWaker, above: usize) -> bool {
        for _ in 0..200 {
            if waker.0.load(Ordering::SeqCst) > above {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        false
    }

    #[test]
    fn interval_strategy_rearms_after_each_tick() {
        let wakes = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let snapshot = PollSnapshot::default();
        let mut strategy = IntervalStrategy::new(Duration::from_millis(20));

        assert!(strategy.poll_drive(&mut cx, &snapshot).is_pending());
        assert!(
            wait_for_wakes_above(&wakes, 0),
            "the first tick must wake the task"
        );
        assert_eq!(
            strategy.poll_drive(&mut cx, &snapshot),
            Poll::Ready(Some(()))
        );

        // No further call to `poll_drive`: the strategy must have armed the next tick itself.
        assert!(
            wait_for_wakes_above(&wakes, 1),
            "no wake-up registered for the next tick after Ready"
        );
    }
}
