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

### 1. Окружение и PostgreSQL

Понадобятся Git, Python 3.13 x64 с командой `py` и Docker Desktop с Linux-контейнерами и Compose. Запустите Docker Desktop. Выполняйте блоки по порядку в одном окне PowerShell. Если папка проекта уже открыта, пропустите клонирование и переход в каталог.

Подключение по умолчанию использует порты 5432 и 8501. Если 5432 занят, после создания `.env` задайте в нём свободный `DB_PORT` до запуска контейнера. Переменные текущей сессии имеют приоритет над файлом. Пароли создаются локально только при отсутствии `.env`. Сохраните этот файл для последующих подключений к тому же тому.

```powershell
git clone https://github.com/Aucyly/atm-cash-forecasting.git
Set-Location atm-cash-forecasting
py -3.13 -m venv .venv
if ($LASTEXITCODE) { throw 'Проверьте установку Python 3.13' }
$py = '.\.venv\Scripts\python.exe'
& $py -m pip install -r requirements.txt
if ($LASTEXITCODE) { throw 'Установка зависимостей не завершена' }
& $py -m pip check
if ($LASTEXITCODE) { throw 'Конфликт зависимостей' }
'experiments','exports','testing','tables','figures' | ForEach-Object {
    New-Item -ItemType Directory -Force -Path "reports/final/$_" | Out-Null
}
if (!(Test-Path .env)) {
    .\.venv\Scripts\python.exe -c "from pathlib import Path; import secrets; t=Path('.env.example').read_text(); f=Path('.env').open('x', encoding='ascii'); f.write(t.replace('POSTGRES_PASSWORD=', 'POSTGRES_PASSWORD='+secrets.token_hex(32)).replace('APP_PASSWORD=', 'APP_PASSWORD='+secrets.token_hex(32))); f.close()"
}
```

```powershell
docker compose config --quiet
if ($LASTEXITCODE) { throw 'Проверьте .env' }
docker compose up -d --wait --wait-timeout 90
if ($LASTEXITCODE) { throw 'Проверьте состояние Docker и порт PostgreSQL' }
& $py scripts/check_infrastructure.py
if ($LASTEXITCODE) { throw 'Ошибка инфраструктуры' }
```

На пустом томе контейнер выполняет [apply.sql](../database/init/apply.sql). Диагностика проверяет доступность 17 таблиц, трёх представлений и права прикладной роли. Дальше можно выбрать демонстрацию или полный расчёт.

### 2. Проверка без банковских файлов

```powershell
& $py -m pytest -q -s tests/integration/test_pipeline.py::test_demo
```

Тест создаёт временную базу, использует синтетические CSV и имитирует ответы HTTP. В выводе видны первичная публикация, повторное использование результатов и остановка при отрицательном значении. После проверки временная БД удаляется. Для заполнения приложения нужны следующие шаги.

### 3. Получение данных

Откройте [Data соревнования Alfa&MIPT на Kaggle](https://www.kaggle.com/competitions/alfamipt-2023-atm-cash-prediction/data). Войдите в свою учётную запись, при необходимости примите условия и скачайте архив. Доступ определяется правилами площадки. Извлеките три файла непосредственно в `data/input/`, сохранив написание `sample_submition.csv`. Шаблон задаёт порядок экспорта. Столбец `yhat` шаблона не используется как факт.

При первом наполнении загрузчики обращаются к `raw.githubusercontent.com` за JSON и к `www.cbr.ru` за XML. Для уже подготовленной базы можно сразу перейти к шагу 4.

```powershell
Get-Item data/input/train.csv,data/input/test.csv,data/input/sample_submition.csv -ErrorAction Stop
& $py scripts/run_pipeline.py --apply --refresh
if ($LASTEXITCODE) { throw 'См. сводку в reports/pipeline' }
```

### 4. Обучение и публикация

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
if ($LASTEXITCODE) { throw 'Ошибка формирования материалов' }
```

При первом запуске `experiment.py` обучает XGBoost и рассчитывает базовые прогнозы. При повторе он проверяет контрольные суммы и использует сохранённые деревья. `publish_forecasts.py` сначала проверяет результаты и шаблон, затем с флагом `--apply` записывает выпуски в PostgreSQL. В `reports/final/` появятся `tables/metrics.csv`, `tables/results.xlsx`, графики в `figures/` и локальная выгрузка `exports/submission.csv`. Файлы с индивидуальными прогнозами не публикуются.

Для автоматизированной проверки выполните `& $py -m pytest -q`. Команды для [отдельной базы SQL-проверок](OPERATIONS.md#проверки) выполняются при работающем контейнере.

### 5. Запуск готовой системы без переобучения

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
