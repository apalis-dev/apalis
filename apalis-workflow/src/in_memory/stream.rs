use std::{
    collections::HashSet,
    marker::PhantomData,
    pin::Pin,
    sync::{Arc, atomic::Ordering},
    task::{Context, Poll},
};

use apalis_core::{
    backend::{TaskResult, memory::MemoryStorageError},
    task::task_id::TaskId,
};
use futures_util::Stream;
use serde::de::DeserializeOwned;

use crate::in_memory::result_store::ResultStore;

pub(crate) type WaitId = u64;

#[derive(Debug, Clone)]
pub struct WaitForStream<O> {
    task_ids: Vec<TaskId>,
    completed: HashSet<TaskId>,
    store: Arc<ResultStore>,
    id: WaitId,
    _marker: PhantomData<O>,
}

impl<O> WaitForStream<O> {
    pub(super) fn new(task_ids: impl IntoIterator<Item = TaskId>, store: Arc<ResultStore>) -> Self {
        // Completion is tracked per distinct task ID.
        let mut seen = HashSet::new();
        let task_ids = task_ids
            .into_iter()
            .filter(|id| seen.insert(id.clone()))
            .collect();
        let id = store.next_id.fetch_add(1, Ordering::Relaxed);
        Self {
            task_ids,
            completed: HashSet::new(),
            store,
            id,
            _marker: PhantomData,
        }
    }
}

impl<O> Stream for WaitForStream<O>
where
    O: DeserializeOwned + Unpin,
{
    type Item = Result<TaskResult<O>, MemoryStorageError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        #[cfg(feature = "tracing")]
        tracing::trace!(
            completed = ?this.completed.len(),
            results = ?&this.store.results.len(),
            wakers = ?&this.store.wakers.len(),
            "Checking the results",
        );
        for task_id in &this.task_ids {
            if this.completed.contains(task_id) {
                continue;
            }

            if let Some(value) = this.store.get(task_id) {
                this.completed.insert(task_id.clone());
                let decoded = value
                    .result
                    .map(|a| O::deserialize(a).map_err(|e| e.to_string()))
                    .map_err(|e| MemoryStorageError::Other(e.into()))?;

                return Poll::Ready(Some(Ok(TaskResult {
                    task_id: value.task_id,
                    attempt: value.attempt,
                    status: value.status,
                    result: decoded,
                })));
            }
        }

        if this.completed.len() == this.task_ids.len() {
            return Poll::Ready(None);
        }
        this.store.register_waker(this.id, cx.waker());
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use apalis_core::task::status::Status;
    use futures_util::StreamExt;
    use serde_json::json;

    use super::*;

    #[test]
    fn duplicate_ids_end_the_stream_after_all_distinct_results() {
        let store = Arc::new(ResultStore::default());
        let first = TaskId::from_int(1);
        let second = TaskId::from_int(2);
        let mut stream = WaitForStream::<u32>::new(
            [first.clone(), first.clone(), second.clone(), first.clone()],
            Arc::clone(&store),
        );
        let mut cx = Context::from_waker(Waker::noop());

        for (task_id, value) in [(first, 10), (second, 20)] {
            assert!(stream.poll_next_unpin(&mut cx).is_pending());
            store.insert(
                task_id.clone(),
                TaskResult {
                    task_id: task_id.clone(),
                    attempt: 1,
                    status: Status::Done,
                    result: Ok(json!(value)),
                },
            );
            let Poll::Ready(Some(Ok(result))) = stream.poll_next_unpin(&mut cx) else {
                panic!("expected the newly completed task result");
            };
            assert_eq!(result.task_id(), &task_id);
            assert_eq!(result.take(), Ok(value));
        }

        assert!(matches!(stream.poll_next_unpin(&mut cx), Poll::Ready(None)));
    }
}
