use crate::models::{PipelineRequest, PipelineStatusResponse, StartResponse};
use crate::state::SystemState;
use actix_web::{
    error::{ErrorBadRequest, ErrorInternalServerError, ErrorNotFound, ErrorUnauthorized},
    web, Error, HttpRequest, HttpResponse, Responder,
};
use prometheus::{Encoder, TextEncoder};
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;

pub const API_TOKEN: &str = "super-secret-ci-token";

fn verify_auth(req: &HttpRequest) -> Result<(), Error> {
    let auth_header = req
        .headers()
        .get("Authorization")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");

    if auth_header == format!("Bearer {}", API_TOKEN) {
        Ok(())
    } else {
        Err(ErrorUnauthorized("Неверный или отсутствующий токен"))
    }
}

pub async fn start_pipeline(
    req: HttpRequest,
    info: web::Json<PipelineRequest>,
    pipeline_tx: web::Data<mpsc::Sender<(Uuid, PipelineRequest)>>,
) -> Result<impl Responder, Error> {
    verify_auth(&req)?;

    let payload = info.into_inner();
    if payload.tasks.is_empty() {
        return Err(ErrorBadRequest("Список задач пайплайна не может быть пустым"));
    }

    let pipeline_id = Uuid::new_v4();
    pipeline_tx
        .send((pipeline_id, payload))
        .await
        .map_err(|_| ErrorInternalServerError("Очередь пайплайнов переполнена"))?;

    Ok(HttpResponse::Accepted().json(StartResponse {
        pipeline_id,
        status: "accepted".to_string(),
    }))
}

pub async fn get_pipeline_status(
    req: HttpRequest,
    path: web::Path<Uuid>,
    state: web::Data<Arc<RwLock<SystemState>>>,
) -> Result<impl Responder, Error> {
    verify_auth(&req)?;
    let pipeline_id = path.into_inner();

    let st = state.read().await;
    let ctx = st
        .pipelines
        .get(&pipeline_id)
        .ok_or_else(|| ErrorNotFound("Пайплайн не найден или уже завершён"))?;

    let mut completed: Vec<u32> = ctx.completed_tasks.iter().copied().collect();
    completed.sort_unstable();

    Ok(HttpResponse::Ok().json(PipelineStatusResponse {
        pipeline_id,
        repo_url: ctx.repo_url.clone(),
        total_tasks: ctx.total_tasks,
        completed_tasks: completed,
        failed: ctx.failed,
    }))
}

pub async fn get_metrics(state: web::Data<Arc<RwLock<SystemState>>>) -> impl Responder {
    let st = state.read().await;
    let mut buffer = vec![];
    let encoder = TextEncoder::new();
    let metric_families = st.metrics.registry.gather();
    encoder.encode(&metric_families, &mut buffer).unwrap();

    HttpResponse::Ok()
        .content_type("text/plain; version=0.0.4")
        .body(buffer)
}
