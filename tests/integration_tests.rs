use actix_web::{test, web, App};
use ml_ci_cd::api::{get_metrics, get_pipeline_status, start_pipeline, API_TOKEN};
use ml_ci_cd::ml::DurationPredictor;
use ml_ci_cd::models::{PipelineRequest, QueuedTask, Task, TaskResult};
use ml_ci_cd::state::{PipelineContext, SystemState};
use std::sync::Arc;
use tokio::sync::{mpsc, watch, RwLock};
use uuid::Uuid;

#[actix_web::test]
async fn test_dependency_graph_topological_order() {
    let tasks = vec![
        Task {
            id: 3,
            command: "echo deploy".to_string(),
            dependencies: vec![1, 2],
        },
        Task {
            id: 1,
            command: "echo build".to_string(),
            dependencies: vec![],
        },
        Task {
            id: 2,
            command: "echo test".to_string(),
            dependencies: vec![1],
        },
    ];

    let (ctx, order) = PipelineContext::new("https://example.com".to_string(), &tasks)
        .expect("Граф должен быть валидным");

    assert_eq!(order, vec![1, 2, 3]);
    assert!(ctx.is_ready(&tasks[1]));
    assert!(!ctx.is_ready(&tasks[2]));
}

#[actix_web::test]
async fn test_dependency_graph_cycle_detection() {
    let tasks = vec![
        Task {
            id: 1,
            command: "echo a".to_string(),
            dependencies: vec![2],
        },
        Task {
            id: 2,
            command: "echo b".to_string(),
            dependencies: vec![1],
        },
    ];

    let result = PipelineContext::new("https://example.com".to_string(), &tasks);
    assert!(result.is_err());
}

#[actix_web::test]
async fn test_ml_predictor_positive_output() {
    let predictor = DurationPredictor::load_or_init();
    let short_task = Task {
        id: 1,
        command: "ls".to_string(),
        dependencies: vec![],
    };
    let long_task = Task {
        id: 2,
        command: "cargo build --release --all-targets --workspace".to_string(),
        dependencies: vec![1],
    };

    let t1 = predictor.predict(&short_task);
    let t2 = predictor.predict(&long_task);

    assert!(t1 > 0.0);
    assert!(t2 > t1);
}

#[actix_web::test]
async fn test_api_auth_and_metrics() {
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let (pipeline_tx, _pipeline_rx) = mpsc::channel::<(Uuid, PipelineRequest)>(10);
    let (task_tx, task_rx) = async_channel::bounded::<QueuedTask>(10);
    let (result_tx, _result_rx) = mpsc::channel::<TaskResult>(10);

    let state = Arc::new(RwLock::new(SystemState::new(
        task_tx,
        task_rx,
        result_tx,
        shutdown_rx,
    )));

    let app = test::init_service(
        App::new()
            .app_data(web::Data::new(state))
            .app_data(web::Data::new(pipeline_tx))
            .route("/start", web::post().to(start_pipeline))
            .route("/status/{pipeline_id}", web::get().to(get_pipeline_status))
            .route("/metrics", web::get().to(get_metrics)),
    )
    .await;

    let req_unauth = test::TestRequest::post()
        .uri("/start")
        .set_json(&PipelineRequest {
            repo_url: "https://example.com".to_string(),
            tasks: vec![Task {
                id: 1,
                command: "echo ok".to_string(),
                dependencies: vec![],
            }],
        })
        .to_request();

    let resp_unauth = test::call_service(&app, req_unauth).await;
    assert_eq!(resp_unauth.status().as_u16(), 401);

    let req_auth = test::TestRequest::post()
        .uri("/start")
        .insert_header(("Authorization", format!("Bearer {}", API_TOKEN)))
        .set_json(&PipelineRequest {
            repo_url: "https://example.com".to_string(),
            tasks: vec![Task {
                id: 1,
                command: "echo ok".to_string(),
                dependencies: vec![],
            }],
        })
        .to_request();

    let resp_auth = test::call_service(&app, req_auth).await;
    assert_eq!(resp_auth.status().as_u16(), 202);

    let req_metrics = test::TestRequest::get().uri("/metrics").to_request();
    let resp_metrics = test::call_service(&app, req_metrics).await;
    assert_eq!(resp_metrics.status().as_u16(), 200);
}
