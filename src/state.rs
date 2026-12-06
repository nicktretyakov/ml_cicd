use crate::ml::DurationPredictor;
use crate::models::{PipelineRequest, QueuedTask, Task, TaskResult};
use crate::worker::worker_loop;
use log::{error, info, warn};
use petgraph::algo::toposort;
use petgraph::graph::DiGraph;
use prometheus::{Counter, Gauge, Histogram, HistogramOpts, Registry};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch, RwLock};
use uuid::Uuid;

pub const MIN_WORKERS: u32 = 4;
pub const MAX_WORKERS: u32 = 16;
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub struct Metrics {
    pub registry: Registry,
    pub tasks_completed: Counter,
    pub tasks_failed: Counter,
    pub active_pipelines: Gauge,
    pub active_workers: Gauge,
    pub task_duration: Histogram,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        let registry = Registry::new();
        let tasks_completed =
            Counter::new("ci_tasks_completed_total", "Успешно выполненные задачи").unwrap();
        let tasks_failed =
            Counter::new("ci_tasks_failed_total", "Задачи, завершившиеся ошибкой").unwrap();
        let active_pipelines =
            Gauge::new("ci_active_pipelines", "Активные пайплайны в работе").unwrap();
        let active_workers =
            Gauge::new("ci_active_workers", "Текущее количество воркеров").unwrap();
        let task_duration = Histogram::with_opts(HistogramOpts::new(
            "ci_task_duration_seconds",
            "Время выполнения задач в секундах",
        ))
        .unwrap();

        registry.register(Box::new(tasks_completed.clone())).unwrap();
        registry.register(Box::new(tasks_failed.clone())).unwrap();
        registry.register(Box::new(active_pipelines.clone())).unwrap();
        registry.register(Box::new(active_workers.clone())).unwrap();
        registry.register(Box::new(task_duration.clone())).unwrap();

        Self {
            registry,
            tasks_completed,
            tasks_failed,
            active_pipelines,
            active_workers,
            task_duration,
        }
    }
}

pub struct PipelineContext {
    pub repo_url: String,
    pub total_tasks: usize,
    pub completed_tasks: HashSet<u32>,
    pub failed: bool,
    pub tasks_catalog: HashMap<u32, Task>,
}

impl PipelineContext {
    pub fn new(repo_url: String, tasks: &[Task]) -> Result<(Self, Vec<u32>), &'static str> {
        let mut graph = DiGraph::<u32, ()>::new();
        let mut node_map = HashMap::new();
        let mut catalog = HashMap::new();

        for task in tasks {
            if node_map.contains_key(&task.id) {
                return Err("Обнаружены дублирующиеся ID задач");
            }
            let node = graph.add_node(task.id);
            node_map.insert(task.id, node);
            catalog.insert(task.id, task.clone());
        }

        for task in tasks {
            let task_node = node_map[&task.id];
            for &dep in &task.dependencies {
                if let Some(&dep_node) = node_map.get(&dep) {
                    graph.add_edge(dep_node, task_node, ());
                } else {
                    return Err("Указана несуществующая зависимость задачи");
                }
            }
        }

        let sorted = toposort(&graph, None)
            .map_err(|_| "Обнаружена циклическая зависимость в графе задач")?;

        let order = sorted.into_iter().map(|idx| graph[idx]).collect();

        Ok((
            Self {
                repo_url,
                total_tasks: tasks.len(),
                completed_tasks: HashSet::new(),
                failed: false,
                tasks_catalog: catalog,
            },
            order,
        ))
    }

    pub fn is_ready(&self, task: &Task) -> bool {
        !self.failed
            && task
                .dependencies
                .iter()
                .all(|dep| self.completed_tasks.contains(dep))
    }

    pub fn is_finished(&self) -> bool {
        self.failed || self.completed_tasks.len() == self.total_tasks
    }
}

pub struct SystemState {
    pub metrics: Metrics,
    pub pipelines: HashMap<Uuid, PipelineContext>,
    pub task_tx: async_channel::Sender<QueuedTask>,
    pub task_rx: async_channel::Receiver<QueuedTask>,
    pub result_tx: mpsc::Sender<TaskResult>,
    pub active_workers: Arc<AtomicU32>,
    pub next_worker_id: u32,
    pub ml_predictor: DurationPredictor,
    pub shutdown_rx: watch::Receiver<bool>,
}

impl SystemState {
    pub fn new(
        task_tx: async_channel::Sender<QueuedTask>,
        task_rx: async_channel::Receiver<QueuedTask>,
        result_tx: mpsc::Sender<TaskResult>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            metrics: Metrics::new(),
            pipelines: HashMap::new(),
            task_tx,
            task_rx,
            result_tx,
            active_workers: Arc::new(AtomicU32::new(0)),
            next_worker_id: 0,
            ml_predictor: DurationPredictor::load_or_init(),
            shutdown_rx,
        }
    }

    pub fn scale_up(&mut self, additional: u32) {
        let current = self.active_workers.load(Ordering::Acquire);
        let target = (current + additional).min(MAX_WORKERS);

        while self.active_workers.load(Ordering::Acquire) < target {
            let worker_id = self.next_worker_id;
            self.next_worker_id += 1;

            let rx = self.task_rx.clone();
            let tx = self.result_tx.clone();
            let counter = self.active_workers.clone();
            let gauge = self.metrics.active_workers.clone();
            let shutdown = self.shutdown_rx.clone();

            let new_count = counter.fetch_add(1, Ordering::SeqCst) + 1;
            gauge.set(new_count as f64);

            tokio::spawn(worker_loop(worker_id, rx, tx, counter, gauge, shutdown));
            info!(
                "Scale-Up: запущен воркер #{} (всего активных: {})",
                worker_id, new_count
            );
        }
    }
}

pub async fn orchestrator(
    state: Arc<RwLock<SystemState>>,
    mut pipeline_rx: mpsc::Receiver<(Uuid, PipelineRequest)>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                info!("Оркестратор остановлен по сигналу Graceful Shutdown");
                break;
            }
            msg = pipeline_rx.recv() => {
                let Some((pipeline_id, request)) = msg else { break };
                info!("[Pipeline {}] Запуск для репозитория: {}", pipeline_id, request.repo_url);

                let (context, execution_order) =
                    match PipelineContext::new(request.repo_url.clone(), &request.tasks) {
                        Ok(res) => res,
                        Err(e) => {
                            error!("[Pipeline {}] Ошибка валидации графа: {}", pipeline_id, e);
                            continue;
                        }
                    };

                {
                    let mut st = state.write().await;
                    st.pipelines.insert(pipeline_id, context);
                    st.metrics.active_pipelines.set(st.pipelines.len() as f64);

                    let current_workers = st.active_workers.load(Ordering::Acquire);
                    let pending_tasks = st.task_tx.len() + request.tasks.len();

                    if pending_tasks > (current_workers as usize * 2) && current_workers < MAX_WORKERS {
                        st.scale_up(2);
                    }
                }

                for task_id in execution_order {
                    if let Some(task) = request.tasks.iter().find(|t| t.id == task_id).cloned() {
                        let state_clone = state.clone();
                        let shutdown_clone = shutdown_rx.clone();
                        tokio::spawn(async move {
                            wait_and_enqueue(state_clone, pipeline_id, task, shutdown_clone).await;
                        });
                    }
                }
            }
        }
    }
}

async fn wait_and_enqueue(
    state: Arc<RwLock<SystemState>>,
    pipeline_id: Uuid,
    task: Task,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        let action = {
            let st = state.read().await;
            match st.pipelines.get(&pipeline_id) {
                None => Err("Пайплайн удалён"),
                Some(ctx) if ctx.failed => Err("Пайплайн прерван из-за сбоя другой задачи"),
                Some(ctx) if ctx.is_ready(&task) => Ok((
                    true,
                    st.ml_predictor.predict(&task),
                    st.task_tx.clone(),
                )),
                Some(_) => Ok((false, 0.0, st.task_tx.clone())),
            }
        };

        match action {
            Err(reason) => {
                warn!(
                    "[Pipeline {}] Отмена задачи #{}: {}",
                    pipeline_id, task.id, reason
                );
                break;
            }
            Ok((true, predicted, tx)) => {
                info!(
                    "[Pipeline {}] Задача #{} готова. Прогноз ML: {:.2} сек.",
                    pipeline_id, task.id, predicted
                );
                let queued = QueuedTask { pipeline_id, task };
                if let Err(e) = tx.send(queued).await {
                    error!("Ошибка постановки задачи в очередь: {}", e);
                }
                break;
            }
            Ok((false, _, _)) => {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                }
            }
        }
    }
}
