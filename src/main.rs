use actix_web::{middleware::Logger, web, App, HttpServer};
use log::{error, info, warn};
use ml_ci_cd::api::{get_metrics, get_pipeline_status, start_pipeline};
use ml_ci_cd::models::{PipelineRequest, QueuedTask, TaskResult};
use ml_ci_cd::state::{orchestrator, SystemState, MIN_WORKERS};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch, RwLock};
use uuid::Uuid;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    console_subscriber::init();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (pipeline_tx, pipeline_rx) = mpsc::channel::<(Uuid, PipelineRequest)>(100);
    let (task_tx, task_rx) = async_channel::bounded::<QueuedTask>(500);
    let (result_tx, mut result_rx) = mpsc::channel::<TaskResult>(500);

    let state = Arc::new(RwLock::new(SystemState::new(
        task_tx.clone(),
        task_rx,
        result_tx,
        shutdown_rx.clone(),
    )));

    {
        let mut st = state.write().await;
        st.scale_up(MIN_WORKERS);
    }

    let orch_handle = tokio::spawn(orchestrator(
        state.clone(),
        pipeline_rx,
        shutdown_rx.clone(),
    ));

    let res_state = state.clone();
    let res_handle = tokio::spawn(async move {
        while let Some(res) = result_rx.recv().await {
            let mut st = res_state.write().await;
            st.metrics.task_duration.observe(res.duration_secs);

            let mut task_to_learn = None;
            let mut should_remove_pipeline = false;

            if let Some(ctx) = st.pipelines.get_mut(&res.pipeline_id) {
                if res.success {
                    ctx.completed_tasks.insert(res.task_id);
                    task_to_learn = ctx.tasks_catalog.get(&res.task_id).cloned();
                } else {
                    ctx.failed = true;
                    error!(
                        "[Pipeline {}] Задача #{} провалена: {}",
                        res.pipeline_id, res.task_id, res.output
                    );
                }

                if ctx.is_finished() {
                    info!("[Pipeline {}] Завершён и удалён из памяти", res.pipeline_id);
                    should_remove_pipeline = true;
                }
            }

            if res.success {
                st.metrics.tasks_completed.inc();
                if let Some(task) = task_to_learn {
                    st.ml_predictor.record_and_save(&task, res.duration_secs);
                }
            } else {
                st.metrics.tasks_failed.inc();
            }

            if should_remove_pipeline {
                st.pipelines.remove(&res.pipeline_id);
                st.metrics.active_pipelines.set(st.pipelines.len() as f64);
            }
        }
    });

    info!("Сервер запущен на http://127.0.0.1:8080. Нажмите Ctrl+C для остановки.");

    let http_state = state.clone();
    let server_res = HttpServer::new(move || {
        App::new()
            .wrap(Logger::default())
            .app_data(web::Data::new(http_state.clone()))
            .app_data(web::Data::new(pipeline_tx.clone()))
            .route("/start", web::post().to(start_pipeline))
            .route("/status/{pipeline_id}", web::get().to(get_pipeline_status))
            .route("/metrics", web::get().to(get_metrics))
    })
    .shutdown_timeout(10)
    .bind("127.0.0.1:8080")?
    .run()
    .await;

    warn!("Инициирован Graceful Shutdown: останавливаем воркеры и контейнеры...");
    task_tx.close();
    let _ = shutdown_tx.send(true);

    let wait_workers = async {
        loop {
            let active = state.read().await.active_workers.load(Ordering::Acquire);
            if active == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };

    if tokio::time::timeout(Duration::from_secs(15), wait_workers)
        .await
        .is_err()
    {
        error!("Таймаут ожидания завершения воркеров!");
    } else {
        info!("Все воркеры и Docker-контейнеры корректно остановлены.");
    }

    {
        let st = state.read().await;
        st.ml_predictor.save_sync();
    }

    orch_handle.abort();
    res_handle.abort();

    info!("Сервер полностью остановлен.");
    server_res
}
