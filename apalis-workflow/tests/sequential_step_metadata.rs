//! Regression tests for sequential workflow step metadata.

use std::{
    future::ready,
    sync::{Arc, Mutex},
};

use apalis_core::{
    error::BoxDynError,
    task::{Task, builder::TaskBuilder, metadata::MetadataStore},
    worker::service::IntoWorkerService,
};
use apalis_workflow::{
    SteppedFlow,
    in_memory::InMemoryWorkflow,
    sequential::{GoTo, StepResponse, context::WorkflowContextError},
};
use tower::{Service, ServiceExt};

fn two_step_service(
    calls: &Arc<Mutex<Vec<usize>>>,
) -> impl Service<Task<Vec<u8>>, Response = GoTo<StepResponse>, Error = BoxDynError> {
    let first_calls = Arc::clone(calls);
    let second_calls = Arc::clone(calls);
    SteppedFlow::new("sequential-step-metadata")
        .and_then(move |input: u32| {
            first_calls.lock().unwrap().push(0);
            ready(input + 1)
        })
        .and_then(move |input: u32| {
            second_calls.lock().unwrap().push(1);
            ready(input + 1)
        })
        .into_service(InMemoryWorkflow::<u32>::create())
        .service
}

fn task_with_step(step: Option<&str>) -> Task<Vec<u8>> {
    let mut metadata = MetadataStore::new();
    if let Some(step) = step {
        metadata
            .insert("apalis_workflow.context.step_index", step)
            .unwrap();
    }
    TaskBuilder::new(b"7".to_vec())
        .with_metadata(metadata)
        .build()
}

#[tokio::test]
async fn missing_step_starts_at_zero_and_valid_step_resumes() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = two_step_service(&calls);

    let entry = service.ready().await.unwrap().call(task_with_step(None));
    let GoTo::Next(response) = entry.await.unwrap() else {
        panic!("the entry step should schedule its successor");
    };
    assert_eq!(response.result, serde_json::json!(8));
    assert!(response.next_task_id.is_some());
    assert_eq!(*calls.lock().unwrap(), [0]);

    let resumed = service.oneshot(task_with_step(Some("1"))).await.unwrap();
    assert!(matches!(resumed, GoTo::Done));
    assert_eq!(*calls.lock().unwrap(), [0, 1]);
}

#[tokio::test]
async fn malformed_step_returns_parse_error_without_running_a_step() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut service = two_step_service(&calls);

    let error = service
        .ready()
        .await
        .unwrap()
        .call(task_with_step(Some("not-a-step")))
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<WorkflowContextError>(),
        Some(WorkflowContextError::Parse(_))
    ));
    assert!(calls.lock().unwrap().is_empty());

    let resumed = service.oneshot(task_with_step(Some("1"))).await.unwrap();
    assert!(matches!(resumed, GoTo::Done));
    assert_eq!(*calls.lock().unwrap(), [1]);
}

async fn assert_unknown_step(index: usize) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let error = two_step_service(&calls)
        .oneshot(task_with_step(Some(&index.to_string())))
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<WorkflowContextError>(),
        Some(WorkflowContextError::UnknownStep(actual)) if *actual == index
    ));
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unknown_step_returns_error_without_running_a_step() {
    assert_unknown_step(42).await;
}

#[tokio::test]
async fn maximum_step_index_returns_error_without_overflowing() {
    assert_unknown_step(usize::MAX).await;
}
