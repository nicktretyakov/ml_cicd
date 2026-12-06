use crate::models::{QueuedTask, Task, TaskResult};
use crate::state::{IDLE_TIMEOUT, MIN_WORKERS};
use bollard::container::{
    Config, CreateContainerOptions, LogsOptions, RemoveContainerOptions, StartContainerOptions,
    StopContainerOptions, WaitContainerOptions,
};
use bollard::models::HostConfig;
use bollard::Docker;
use futures_util::StreamExt;
use log::{error, info, warn};
use prometheus::Gauge;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

pub async fn worker_loop(
    worker_id: u32,
    rx: async_channel::Receiver<QueuedTask>,
    result_tx: mpsc::Sender<TaskResult>,
    active_workers: Arc<AtomicU32>,
    workers_gauge: Gauge,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let docker = match Docker::connect_with_local_defaults() {
        Ok(d) => d,
        Err(e) => {
            error!("Воркер #{} не смог подключиться к Docker: {}", worker_id, e);
            let left = active_workers.fetch_sub(1, Ordering::SeqCst) - 1;
            workers_gauge.set(left as f64);
            return;
        }
    };

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                info!("Воркер #{} получил сигнал остановки и завершается", worker_id);
                let left = active_workers.fetch_sub(1, Ordering::SeqCst) - 1;
                workers_gauge.set(left as f64);
                break;
            }
            recv_res = tokio::time::timeout(IDLE_TIMEOUT, rx.recv()) => {
                match recv_res {
                    Ok(Ok(queued)) => {
                        info!(
                            "Воркер #{} взял задачу #{} [Pipeline {}]",
                            worker_id, queued.task.id, queued.pipeline_id
                        );
                        let result = execute_with_retries(&docker, &queued, 3, shutdown_rx.clone()).await;
                        let _ = result_tx.send(result).await;
                    }
                    Ok(Err(_)) => {
                        info!("Воркер #{} остановлен: очередь закрыта", worker_id);
                        let left = active_workers.fetch_sub(1, Ordering::SeqCst) - 1;
                        workers_gauge.set(left as f64);
                        break;
                    }
                    Err(_) => {
                        let scaled_down = active_workers.try_update(
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                            |count| if count > MIN_WORKERS { Some(count - 1) } else { None },
                        );
                        if let Ok(prev) = scaled_down {
                            let rem = prev - 1;
                            workers_gauge.set(rem as f64);
                            info!("Scale-Down: воркер #{} завершён (осталось: {})", worker_id, rem);
                            break;
                        }
                    }
                }
            }
        }
    }
}

async fn execute_with_retries(
    docker: &Docker,
    queued: &QueuedTask,
    max_retries: u32,
    shutdown_rx: watch::Receiver<bool>,
) -> TaskResult {
    let mut attempt = 0;
    loop {
        if *shutdown_rx.borrow() {
            return TaskResult {
                pipeline_id: queued.pipeline_id,
                task_id: queued.task.id,
                success: false,
                output: "Отменено при остановке сервера".to_string(),
                duration_secs: 0.0,
            };
        }

        let start = Instant::now();
        match run_in_docker_cancellable(docker, &queued.task, shutdown_rx.clone()).await {
            Ok(output) => {
                return TaskResult {
                    pipeline_id: queued.pipeline_id,
                    task_id: queued.task.id,
                    success: true,
                    output,
                    duration_secs: start.elapsed().as_secs_f64(),
                };
            }
            Err(err) if attempt < max_retries && !*shutdown_rx.borrow() => {
                attempt += 1;
                warn!(
                    "[Pipeline {}] Задача #{} упала (попытка {}/{}): {}",
                    queued.pipeline_id, queued.task.id, attempt, max_retries, err
                );
                tokio::time::sleep(Duration::from_secs(2u64.pow(attempt))).await;
            }
            Err(err) => {
                return TaskResult {
                    pipeline_id: queued.pipeline_id,
                    task_id: queued.task.id,
                    success: false,
                    output: err,
                    duration_secs: start.elapsed().as_secs_f64(),
                };
            }
        }
    }
}

async fn run_in_docker_cancellable(
    docker: &Docker,
    task: &Task,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<String, String> {
    let container_name = format!("ci-task-{}-{}", task.id, Uuid::new_v4());

    let host_config = HostConfig {
        auto_remove: Some(true),
        memory: Some(512 * 1024 * 1024),
        cap_drop: Some(vec!["ALL".to_string()]),
        ..Default::default()
    };

    let config = Config {
        image: Some("rust:slim"),
        user: Some("nobody"),
        cmd: Some(vec!["sh", "-c", &task.command]),
        host_config: Some(host_config),
        ..Default::default()
    };

    docker
        .create_container(
            Some(CreateContainerOptions {
                name: container_name.as_str(),
                platform: None,
            }),
            config,
        )
        .await
        .map_err(|e| format!("Ошибка создания контейнера: {}", e))?;

    docker
        .start_container(&container_name, None::<StartContainerOptions<String>>)
        .await
        .map_err(|e| format!("Ошибка запуска контейнера: {}", e))?;

    let mut wait_stream =
        docker.wait_container(&container_name, None::<WaitContainerOptions<String>>);

    let exit_code = tokio::select! {
        wait_res = wait_stream.next() => {
            match wait_res {
                Some(Ok(res)) => res.status_code,
                Some(Err(e)) => return Err(format!("Ошибка ожидания контейнера: {}", e)),
                None => -1,
            }
        }
        _ = shutdown_rx.changed() => {
            warn!("Получен сигнал остановки: прерываем контейнер {}", container_name);
            let _ = docker.stop_container(
                &container_name,
                Some(StopContainerOptions { t: 3 }),
            ).await;
            let _ = docker.remove_container(
                &container_name,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            ).await;
            return Err("Задача прервана из-за остановки сервера".to_string());
        }
    };

    let mut logs_stream = docker.logs(
        &container_name,
        Some(LogsOptions::<String> {
            stdout: true,
            stderr: true,
            ..Default::default()
        }),
    );

    let mut output = String::new();
    while let Some(Ok(log)) = logs_stream.next().await {
        output.push_str(&log.to_string());
    }

    if exit_code == 0 {
        Ok(output)
    } else {
        Err(format!("Код возврата {}: {}", exit_code, output))
    }
}
