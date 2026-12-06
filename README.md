# ML CI/CD Service on Rust

Распределённый сервис оркестрации CI/CD-пайплайнов на Rust с изоляцией задач в Docker, lock-free пулом воркеров (`async-channel`), динамическим масштабированием (`Scale-Up` / `Scale-Down`), предсказанием времени выполнения через `smartcore` (`LinearRegression`) и профилированием через `tokio-console`.

## Быстрый старт

1. Запуск сервера:
```bash
RUST_LOG=info cargo run
```

2. Запуск профилировщика `tokio-console` (во втором терминале):
```bash
tokio-console
```

3. Запуск тестов:
```bash
cargo test
```

4. Отправка тестового пайплайна:
```bash
curl -X POST http://127.0.0.1:8080/start \
  -H "Authorization: Bearer super-secret-ci-token" \
  -H "Content-Type: application/json" \
  -d '{
    "repo_url": "https://github.com/example/repo",
    "tasks": [
      {"id": 1, "command": "echo Checkout && sleep 1", "dependencies": []},
      {"id": 2, "command": "echo Lint && sleep 2", "dependencies": [1]},
      {"id": 3, "command": "echo UnitTests && sleep 2", "dependencies": [1]},
      {"id": 4, "command": "echo BuildRelease", "dependencies": [2, 3]}
    ]
  }'
```
