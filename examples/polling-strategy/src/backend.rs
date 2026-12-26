use std::{
    marker::PhantomData,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use apalis::prelude::*;
use apalis_codec::json::JsonCodec;
use apalis_core::backend::{
    BackendConfig, WireFormatBackend,
    finalize::Durable,
    persistence::{Persisted, Persistence, TaskEvent, TaskPersistLayer},
};
use serde_json::Value;

pub(crate) type Store = Arc<Mutex<Vec<Task<Vec<u8>>>>>;

#[derive(Debug)]
pub(crate) struct MemError;
impl std::fmt::Display for MemError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("mem error")
    }
}
impl std::error::Error for MemError {}

/// In-memory persistence: every future is ready on its first poll.
#[derive(Clone, Default)]
pub(crate) struct MemPersistence {
    store: Store,
    pub fetches: Arc<AtomicUsize>,
}

impl Persistence for MemPersistence {
    type Compact = Vec<u8>;
    type Response = Value;
    type Error = MemError;

    async fn register(&mut self, _: &WorkerContext) -> Result<(), MemError> {
        Ok(())
    }
    async fn heartbeat(&mut self, _: &WorkerContext) -> Result<(), MemError> {
        Ok(())
    }
    async fn fetch_next(&mut self, _: &WorkerContext) -> Result<Vec<Task<Vec<u8>>>, MemError> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Ok(std::mem::take(&mut *self.store.lock().unwrap()))
    }
    async fn reenqueue_abandoned(
        &mut self,
        _: Vec<Task<Vec<u8>>>,
        _: &WorkerContext,
    ) -> Result<u64, MemError> {
        Ok(0)
    }
    async fn handle_events(
        &mut self,
        _: Vec<TaskEvent<Value>>,
        _: &WorkerContext,
    ) -> Result<(), MemError> {
        Ok(())
    }
    async fn push_tasks(&mut self, tasks: Vec<Task<Vec<u8>>>) -> Result<(), MemError> {
        self.store.lock().unwrap().extend(tasks);
        Ok(())
    }
}

/// A backend built like `PostgresStorage`: `Persisted` + JSON codec.
pub(crate) struct MemStorage<Args> {
    pub persistence: Persisted<MemPersistence>,
    codec: JsonCodec,
    _marker: PhantomData<Args>,
}

impl<Args> Default for MemStorage<Args> {
    fn default() -> Self {
        Self {
            persistence: Persisted::new(MemPersistence {
                store: Default::default(),
                fetches: Default::default(),
            }),
            codec: JsonCodec::default(),
            _marker: PhantomData,
        }
    }
}

impl<Args> Backend for MemStorage<Args> {
    type Task = Task<Vec<u8>>;
    type Error = MemError;

    fn poll_ready(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), MemError>> {
        self.persistence
            .poll_ready(cx, worker, Duration::from_secs(30))
    }
    fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Option<Result<Task<Vec<u8>>, MemError>>> {
        self.persistence.poll_next(cx, worker)
    }
    fn poll_close(
        &mut self,
        cx: &mut Context<'_>,
        worker: &WorkerContext,
    ) -> Poll<Result<(), MemError>> {
        self.persistence.poll_close(cx, worker)
    }
}

impl<Args> BackendConfig for MemStorage<Args> {
    type Args = Args;
    type Id = RandomId;
    type Kind = Durable;
    type Config = ();
    type Layer = TaskPersistLayer<JsonCodec<Value>, Value>;

    fn config(&self) -> &() {
        &()
    }
    fn middleware(&mut self, _: &mut WorkerContext) -> Self::Layer {
        self.persistence.layer(JsonCodec::<Value>::default(), 10)
    }
}

impl<Args> WireFormatBackend for MemStorage<Args> {
    type Codec = JsonCodec;
    type Compact = Vec<u8>;
    fn codec(&self) -> &JsonCodec {
        &self.codec
    }
}
