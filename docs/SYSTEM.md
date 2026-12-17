# Архитектура и воспроизведение ПАС

## Поток данных

```mermaid
flowchart TD
    A[CSV банка] --> D[Оригинал и SHA-256]
    B[JSON календаря] --> D
    C[XML Банка России] --> D
    D --> S[Промежуточные строки staging]
    S --> Q{Полный контроль и отпечатки}
    Q -->|Запрет| X[Остановка и отчёт]
    Q -->|Допуск| K[Факты, периоды и факторы core]
    K --> V[mart_features]
    V --> F[Матрица по срезу]
    K --> F
    F --> E[Настройка, выбор и оценка]
    E --> M[Локальные модели и хеши]
    M --> P[Транзакция публикации]
    P --> Y[mart_forecasting]
    Y --> U[Streamlit и CSV]
    Q --> O[mart_operations]
    P --> O
    O --> U
```

Компоненты подготовки имеют отдельные транзакции. При сбое повторный запуск использует зафиксированные результаты. Эксперимент читает согласованный снимок PostgreSQL и отчёт с выбранными версиями. Новые результаты публикуются явно. Интерфейс не обучает модели и не запускает загрузку.

## Алгоритм построения прогноза

```mermaid
flowchart LR
    A[Начало периода T] --> B[Отсечь факты от T]
    B --> C[Календарные лаги и статистика]
    C --> D[14 строк с разными шагами]
    D --> E{Прогноз доступен?}
    E -->|Да| F[Ограничение снизу нулём]
    E -->|Нет| G[Резерв и причина]
    G --> F
    F --> H{Есть факт проверки?}
    H -->|Да| I[Ошибка пары]
    H -->|Нет| J[Только прогноз]
```

```text
получить разрешённые версии банка, календаря и курсов
для каждого обучающего начала S, где S + 14 дней ≤ границы обучения
    построить признаки по фактам всех устройств строго до S
    обучать только на известных метках S … S+13
сравнить две глубины на августовском срезе
зафиксировать метод по худшему из двух сентябрьских WAPE
для каждой индивидуальной даты T из blind
    сформировать 14 прогнозов по замороженной истории до T
для каждого контрольного T и варианта
    вычислить ошибки на общих известных парах без подстановки пропусков
проверить ключи, хеши и конечность
при явном разрешении опубликовать новые выпуски и сверить сохранённые шаги
```

## Windows 11

Понадобятся Python 3.13 x64, Git, Docker Desktop в режиме Linux и доступ к приватному репозиторию. PowerShell на новой машине из каталога для проектов.

```powershell
git clone https://github.com/Aucyly/atm-cash-forecasting.git
Set-Location atm-cash-forecasting
py -3.13 -m venv .venv
$py = '.\.venv\Scripts\python.exe'
& $py -m pip install -r requirements.txt
& $py -m pip check
if (!(Test-Path .env)) {
    .\.venv\Scripts\python.exe -c "from pathlib import Path; import secrets; t=Path('.env.example').read_text(); f=Path('.env').open('x', encoding='ascii'); f.write(t.replace('POSTGRES_PASSWORD=', 'POSTGRES_PASSWORD='+secrets.token_hex(32)).replace('APP_PASSWORD=', 'APP_PASSWORD='+secrets.token_hex(32))); f.close()"
}
docker compose config --quiet
docker compose up -d --wait --wait-timeout 90
& $py scripts/check_infrastructure.py
```

На новом пустом томе Docker применит database/init/apply.sql. Разместить полученные файлы train.csv, test.csv и sample_submition.csv в data/input. Только для первого наполнения с доступом к источникам выполнить команду получения JSON и XML.

```powershell
& $py scripts/run_pipeline.py --apply --refresh
```

Внешние версии могут измениться. Для точного воспроизведения нужны прежние данные и версии схемы. Сценарий ниже рассчитан на уже подготовленную базу и фиксированные срезы архива 2020–2021. Первая команда запускается из корня проекта.

```powershell
$py = '.\.venv\Scripts\python.exe'
& $py scripts/run_pipeline.py --dry-run --offline
if ($LASTEXITCODE) { throw 'Проверка источников' }
$report = (Get-ChildItem reports/pipeline/*/report.json | Sort-Object LastWriteTime -Descending | Select-Object -First 1).FullName
if ((Get-Content -Raw -Encoding UTF8 $report | ConvertFrom-Json).status -notin @('success','success_with_warnings')) { throw 'Нет допуска' }
& $py scripts/experiment.py --report $report
if ($LASTEXITCODE) { throw 'Эксперимент' }
& $py scripts/publish_forecasts.py --report $report
if ($LASTEXITCODE) { throw 'Проверка выпуска' }
& $py scripts/publish_forecasts.py --report $report --apply
if ($LASTEXITCODE) { throw 'Публикация' }
& $py scripts/materials.py --report $report
& $py -m pytest -q
```

Запуск готовой системы без переобучения

```powershell
docker compose up -d --wait
.\.venv\Scripts\python.exe -m streamlit run dashboards/app.py --server.address=127.0.0.1 --server.headless=true --browser.gatherUsageStats=false --theme.base=light --theme.primaryColor="#047f78"
```

Открыть http://127.0.0.1:8501. Если приложение уже запущено, достаточно открыть адрес. Для завершения своего процесса в терминале использовать Ctrl+C. Служба базы остаётся запущенной.

## Демонстрация за шесть минут

| Время | Показ |
|---|---|
| 0–1 | Обзор, источники и масштаб архива. Различие между временной оценкой и слепым горизонтом |
| 1–2 | Сезонность одного устройства, разрыв ряда, календарь и курсы |
| 2–3 | История проверок и происхождение данных по номеру выпуска |
| 3–4 | Выбор даты и модели на валидации. Показать факты и прогноз |
| 4–5 | Сравнить WAPE, ошибку по шагам и эффект внешних факторов |
| 5–6 | Слепой период, 14 шагов, сумма, локальный CSV и отсутствие факта |

## Границы применимости

Время опубликования исторических внешних данных неизвестно. Визуализация курса следует датам действия. Результаты экспериментов с внешними признаками носят исследовательский характер. Единица target не подтверждена источником. Нет планировщика, онлайн-сервиса выдачи и автоматического восстановления. Код ориентирован на архив и локальную доверенную среду. Вариант обучения и срезы зафиксированы в src/forecasting/experiment.py. Для другого архива требуются новые границы, проверка покрытия и отдельная валидация.
