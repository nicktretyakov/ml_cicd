use crate::models::Task;
use log::{error, info, warn};
use serde::{Deserialize, Serialize};
use smartcore::linalg::basic::matrix::DenseMatrix;
use smartcore::linear::linear_regression::LinearRegression;
use std::fs;
use std::path::Path;

pub const ML_DATA_PATH: &str = "ml_dataset.bin";

#[derive(Serialize, Deserialize, Clone)]
pub struct TrainingDataset {
    pub features: Vec<Vec<f64>>,
    pub targets: Vec<f64>,
}

impl Default for TrainingDataset {
    fn default() -> Self {
        Self {
            features: vec![vec![10.0, 0.0], vec![50.0, 1.0], vec![120.0, 3.0]],
            targets: vec![1.5, 5.0, 15.0],
        }
    }
}

pub struct DurationPredictor {
    model: Option<LinearRegression<f64, f64, DenseMatrix<f64>, Vec<f64>>>,
    pub dataset: TrainingDataset,
}

impl DurationPredictor {
    pub fn load_or_init() -> Self {
        let dataset = if Path::new(ML_DATA_PATH).exists() {
            match fs::read(ML_DATA_PATH)
                .ok()
                .and_then(|bytes| bincode::deserialize::<TrainingDataset>(&bytes).ok())
            {
                Some(data) => {
                    info!("Загружен ML-датасет с диска ({} записей)", data.targets.len());
                    data
                }
                None => {
                    warn!("Ошибка чтения {}, создаётся базовый датасет", ML_DATA_PATH);
                    TrainingDataset::default()
                }
            }
        } else {
            TrainingDataset::default()
        };

        let mut predictor = Self {
            model: None,
            dataset,
        };
        predictor.retrain();
        predictor
    }

    pub fn record_and_save(&mut self, task: &Task, actual_secs: f64) {
        self.dataset
            .features
            .push(vec![task.command.len() as f64, task.dependencies.len() as f64]);
        self.dataset.targets.push(actual_secs);
        self.retrain();

        let snapshot = self.dataset.clone();
        tokio::task::spawn_blocking(move || {
            if let Ok(encoded) = bincode::serialize(&snapshot) {
                if let Err(e) = fs::write(ML_DATA_PATH, encoded) {
                    error!("Ошибка сохранения ML-датасета: {}", e);
                }
            }
        });
    }

    pub fn save_sync(&self) {
        if let Ok(encoded) = bincode::serialize(&self.dataset) {
            if let Err(e) = fs::write(ML_DATA_PATH, encoded) {
                error!("Ошибка финального сохранения ML-датасета: {}", e);
            } else {
                info!("ML-датасет успешно сохранён на диск ({}).", ML_DATA_PATH);
            }
        }
    }

    fn retrain(&mut self) {
        if self.dataset.features.is_empty() {
            return;
        }
        let x = DenseMatrix::from_2d_vec(&self.dataset.features);
        if let Ok(fitted) = LinearRegression::fit(&x, &self.dataset.targets, Default::default()) {
            self.model = Some(fitted);
        }
    }

    pub fn predict(&self, task: &Task) -> f64 {
        let features = vec![vec![
            task.command.len() as f64,
            task.dependencies.len() as f64,
        ]];
        if let Some(model) = &self.model {
            let x = DenseMatrix::from_2d_vec(&features);
            if let Ok(preds) = model.predict(&x) {
                return preds[0].max(0.1);
            }
        }
        1.0
    }
}
