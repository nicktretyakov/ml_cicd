use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Task {
    pub id: u32,
    pub command: String,
    pub dependencies: Vec<u32>,
}

#[derive(Clone, Debug)]
pub struct QueuedTask {
    pub pipeline_id: Uuid,
    pub task: Task,
}

#[derive(Debug)]
pub struct TaskResult {
    pub pipeline_id: Uuid,
    pub task_id: u32,
    pub success: bool,
    pub output: String,
    pub duration_secs: f64,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct PipelineRequest {
    pub repo_url: String,
    pub tasks: Vec<Task>,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct StartResponse {
    pub pipeline_id: Uuid,
    pub status: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct PipelineStatusResponse {
    pub pipeline_id: Uuid,
    pub repo_url: String,
    pub total_tasks: usize,
    pub completed_tasks: Vec<u32>,
    pub failed: bool,
}
