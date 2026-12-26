# Аналитическая система эпидемиологического мониторинга COVID-19 на PySpark

## Цель проекта

Разработать аналитическую систему для эпидемиологического мониторинга COVID-19 на основе метаданных рентгеновских снимков, используя стек PySpark. Данные анализируются в локальной распределённой среде: подготовка данных и запуск PySpark-кода выполняются в окружении на macOS, а вычисления распределяются между контейнерами Spark Master и Spark Worker (Docker Compose).

## Датасет

Используется репозиторий [COVID-19 Chest X-Ray Dataset](https://github.com/ieee8023/covid-chestxray-dataset).

Метаданные: файл `metadata.csv` с полями:

| Поле | Описание |
| --- | --- |
| `patientid` | идентификатор пациента |
| `age` | возраст (есть не для всех записей) |
| `sex` | пол (не для всех записей) |
| `finding` | диагноз: COVID-19, Pneumonia, Normal и другие |
| `view` | проекция снимка: PA, AP и так далее |
| `date` | дата исследования |

## Структура проекта

```
covid-pyspark-analytics/
└── scripts/
    ├── check_env.py        # проверка окружения и запуска Spark-сессии
    ├── data_load.py        # проверка базовых операций с данными
    ├── block_quality.py    # предобработка и анализ качества данных
    ├── sql_analityc.py     # SQL-аналитика (Spark SQL)
    ├── udf.py              # обработка данных в PySpark (UDF)
    ├── VZ.py               # визуализация результатов
    ├── data/               # папка для датасета и  сохранения результатов
    |   ├── metadata.csv    # метаданные датасета               
    ├── docker-compose.yml  # контейнеры Spark Master и Spark Worker
    └── Dockerfile          # образ для Spark-контейнеров
```

## Требования

- macOS
- Python 3.11
- OpenJDK 21
- Docker + Docker Compose
- Apache Spark 3.5.0

## Подготовка среды

### 1. Виртуальное окружение и зависимости

```bash
python3.11 -m venv venv
source venv/bin/activate

pip install pyspark==3.5.0 pandas matplotlib pyarrow requests
```

### 2. Установка OpenJDK 21 на macOS

```bash
brew install --cask temurin@21
```

### 3. Настройка переменных окружения (JAVA_HOME, SPARK_HOME)

Добавьте в `~/.zshrc` (или `~/.bash_profile`):

```bash
export JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home
export SPARK_HOME=~/spark/spark-3.5.0-bin-hadoop3
export PATH=$SPARK_HOME/bin:$PATH
```

После правки перезапустите shell или выполните `source ~/.zshrc`.

### 4. Скачивание Apache Spark

```bash
wget https://archive.apache.org/dist/spark/spark-3.5.0/spark-3.5.0-bin-hadoop3.tgz
mkdir -p ~/spark && tar -xzf spark-3.5.0-bin-hadoop3.tgz -C ~/spark
```

### 5. Запуск кластера в Docker Compose

```bash
docker compose up -d        # поднимет контейнеры spark-master и spark-worker
docker compose ps           # убедиться, что контейнеры запущены
```

Master доступен по адресу `spark://localhost:7077`, веб-интерфейс — `http://localhost:8080`.

## Этапы работы и запуск скриптов

### 1. Проверка окружения — `check_env.py`

Убеждается, что Spark-сессия корректно запускается и подключается к кластеру.

```bash
python check_env.py
```

### 2. Проверка базовых операций с данными — `data_load.py`

Загрузка `metadata.csv` в Spark DataFrame и базовые операции (чтение, схема, подсчёт строк).

```bash
python data_load.py
```

### 3. Предобработка и анализ качества данных — `block_quality.py`

Проверка пропусков и дубликатов, приведение типов.

```bash
python block_quality.py
```

### 4. SQL-аналитика — `sql_analityc.py`

Агрегации по диагнозам, полу, проекциям и датам через Spark SQL.

```bash
python sql_analityc.py
```

### 5. Обработка в PySpark — `udf.py`

Пользовательские функции (UDF) для категоризации возраста и чистки дат.

```bash
python udf.py
```

### 6. Визуализация — `VZ.py`

Построение графиков: распределение диагнозов, COVID-исследования по кварталам, тепловая карта «диагноз × проекция».

```bash
python VZ.py
```

## Основные результаты анализа

- В выборке 950 записей, из них 282 полных дубликата (29,7%); после дедупликации остаётся 668 строк.
- Группа диагнозов Pneumonia/Viral/COVID-19 — 584 записи (61,5%); `todo` — 83 (8,7%); Pneumonia — 81 (8,5%).
- Пол: M — 559 (58,8%), F — 311 (32,7%), отсутствует — 80 (8,4%).
- Проекции: PA — 344 (36,2%), AP Supine — 234 (24,6%), AP — 203 (21,4%).
- Возраст заполнен у 713 записей (75,1%): медиана — 54 года, среднее — 53,5, диапазон — 18–94.
- Дата отсутствует у 289 записей (30,4%) — перед анализом временной динамики даты нужно очистить и привести к единому формату.
- После дедупликации COVID-19 составляет 70,5% записей; самая многочисленная возрастная группа — 40–59 лет.
- Число подтверждённых COVID-исследований резко возрастает в I квартале 2020 года, после чего снижается почти до нуля (динамика набора данных, а не заболеваемости населения).

> Примечание: наблюдаемые различия в распределении диагнозов по проекциям описывают данный набор снимков и сами по себе не показывают распространённость заболевания в популяции.
