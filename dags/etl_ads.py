import os
import io
import logging
from datetime import datetime, timedelta, timezone
from typing import List, Optional

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

import clickhouse_connect
from clickhouse_connect.driver.client import Client


DATA_DIR: str = "/opt/airflow/data"
CLEAN_DIR: str = os.path.join(DATA_DIR, "clean")
DDL_PATH: str = "/opt/airflow/clickhouse/ddl.sql"
QUERIES_PATH: str = "/opt/airflow/queries.sql"

CLICKHOUSE_HOST: str = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT: int = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER: str = os.environ.get("CLICKHOUSE_USER", "airflow")
CLICKHOUSE_PASSWORD: str = os.environ.get("CLICKHOUSE_PASSWORD", "airflow")
MAX_LOG_ROWS: int = int(os.environ.get("AGG_LOG_ROWS", "30"))

DB: str = "ads"

logger: logging.Logger = logging.getLogger(__name__)

description: str = """
ETL по рекламным событиям (ежеминутно)

Пайплайн делает следующее:

1. **ensure_tables** — применяет `clickhouse/ddl.sql` (создаёт БД `ads` и таблицы).
2. **extract** — берёт CSV (`/opt/airflow/data/impressions.csv`, `clicks.csv`) или генерирует демо-данные через `scripts/generate_data.py`.
3. **validate_and_clean** — базовая валидация/очистка, дедуп по `req_id`, нормализация `ts` → UTC, сохранение в `/opt/airflow/data/clean`.
4. **load_to_clickhouse** — загрузка в `ads.raw_impressions` и `ads.raw_clicks`.
5. **data_check** — sanity-check: есть ли свежие строки за последний час.
6. **run_aggregations** — выполняет SQL из `queries.sql`, складывает результаты в `/opt/airflow/logs/results/*.csv`.
7. **fraud_check** — простое антифрод-правило: `> 5` кликов за `10s` по одному `ip` → запись в `ads.fraud_alerts`.

Расписание: `* * * * *` (каждую минуту). Retries: `2` с задержкой `1m`.
"""

def get_ch_client() -> Client:
    """
    Создаёт и возвращает HTTP-клиент ClickHouse с параметрами из переменных окружения.

    Returns:
        Client: инстанс `clickhouse_connect` клиента с выбранной БД.

    Raises:
        clickhouse_connect.driver.exceptions.BaseClickhouseException:
            В случае сетевой ошибки/ошибки аутентификации и т.п.
    """
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=DB,
        connect_timeout=10,
    )


def _log_df(title: str, df: pd.DataFrame, max_rows: int = MAX_LOG_ROWS) -> None:
    """
    Печатает DataFrame в лог в удобочитаемом виде (обрезает до max_rows).
    """
    if df is None:
        logger.info("%s: <no dataframe>", title)
        return
    if df.empty:
        logger.info("%s: <empty result>", title)
        return
    head = df.head(max_rows)
    with pd.option_context("display.max_rows", max_rows,
                           "display.max_columns", None,
                           "display.width", 200):
        logger.info("%s (showing up to %d rows):\n%s", title, len(head), head.to_string(index=False))


def run_sql_file(path: str) -> None:
    """
    Читает SQL-файл и выполняет его по стейтментам, разделённым `;`.

    Args:
        path (str): абсолютный путь к SQL файлу (например, `DDL_PATH` или `QUERIES_PATH`).

    Notes:
        Простой split по `;` корректен при отсутствии вложенных `;` внутри блоков/функций.
    """
    with open(path, "r", encoding="utf-8") as f:
        sql: str = f.read()
    client: Client = get_ch_client()
    statements: List[str] = [s.strip() for s in sql.split(";") if s.strip()]
    for stmt in statements:
        client.command(stmt)


def ensure_tables() -> None:
    """
    Гарантирует наличие БД/таблиц, выполнив скрипт DDL.

    Использует: `clickhouse/ddl.sql`.
    """
    run_sql_file(DDL_PATH)


def extract() -> None:
    """
    Готовит входные данные:

    - Если есть `/opt/airflow/data/impressions.csv` и `/opt/airflow/data/clicks.csv` — использует их.
    - Иначе запускает генератор `/opt/airflow/scripts/generate_data.py`.
    """
    impr: str = os.path.join(DATA_DIR, "impressions.csv")
    clk: str = os.path.join(DATA_DIR, "clicks.csv")
    if not (os.path.exists(impr) and os.path.exists(clk)):
        logger.info("CSV не найдены — генерируем demo-данные…")
        os.system("python /opt/airflow/scripts/generate_data.py")
    else:
        logger.info("Нашёл готовые CSV в /opt/airflow/data")


def _to_utc(series: pd.Series) -> pd.Series:
    """
    Приводит столбец дат/времени к tz-aware UTC.

    Args:
        series (pd.Series): исходный столбец с датами/строками.

    Returns:
        pd.Series: `datetime64[ns, UTC]` с некорректными значениями, переведёнными в NaT.
    """
    return pd.to_datetime(series, errors="coerce", utc=True)


def validate_and_clean() -> None:
    """
    Валидирует и очищает `impressions.csv`/`clicks.csv`:

    - проверяет обязательные колонки;
    - фильтрует пустые `req_id`/`ts`;
    - приводит числовые поля к int;
    - нормализует `ts` → UTC (tz-aware);
    - дедуп по `req_id` внутри батча;
    - сохраняет очищенные файлы в `/opt/airflow/data/clean`.
    """
    os.makedirs(CLEAN_DIR, exist_ok=True)
    required_cols: List[str] = ["req_id", "user_id", "campaign_id", "creative_id", "ip", "ua", "ts"]

    def load_and_clean(path: str, out_name: str) -> None:
        df: pd.DataFrame = pd.read_csv(path)

        missing: List[str] = [c for c in required_cols if c not in df.columns]
        if missing:
            raise ValueError(f"{path}: отсутствуют обязательные колонки: {missing}")

        df = df.dropna(subset=["req_id", "ts"])
        df["user_id"] = pd.to_numeric(df["user_id"], errors="coerce").fillna(0).astype("int64")
        df["campaign_id"] = pd.to_numeric(df["campaign_id"], errors="coerce").fillna(0).astype("int64")
        df["creative_id"] = pd.to_numeric(df["creative_id"], errors="coerce").fillna(0).astype("int64")
        df["ua"] = df["ua"].fillna("").astype(str).str.strip().replace({"": "unknown"})
        df["ip"] = df["ip"].fillna("").astype(str).str.strip()

        df["ts"] = _to_utc(df["ts"])
        df = df.dropna(subset=["ts"])

        df = df.drop_duplicates(subset=["req_id"], keep="first")

        out_path: str = os.path.join(CLEAN_DIR, out_name)
        df.to_csv(out_path, index=False)
        logger.info("Сохранён очищенный файл: %s (rows=%d)", out_path, len(df))

    load_and_clean(os.path.join(DATA_DIR, "impressions.csv"), "impressions_clean.csv")
    load_and_clean(os.path.join(DATA_DIR, "clicks.csv"), "clicks_clean.csv")


def load_to_clickhouse() -> None:
    """
    Загружает очищенные CSV в ClickHouse:

    - создаёт БД `ads`, если её нет;
    - вставляет данные в `ads.raw_impressions` и `ads.raw_clicks`;
    - перед вставкой приводит `ts` к Python `datetime` с tz=UTC (как требует `DateTime('UTC')`).
    """
    client: Client = get_ch_client()
    client.command("CREATE DATABASE IF NOT EXISTS ads")

    def insert_csv(csv_name: str, table: str) -> None:
        path: str = os.path.join(CLEAN_DIR, csv_name)
        df: pd.DataFrame = pd.read_csv(path)

        cols: List[str] = ["req_id", "user_id", "campaign_id", "creative_id", "ip", "ua", "ts"]

        ts = pd.to_datetime(df["ts"], utc=True)
        df["ts"] = ts.dt.tz_convert("UTC").dt.to_pydatetime()

        df["user_id"] = pd.to_numeric(df["user_id"], errors="coerce").fillna(0).astype("int64")
        df["campaign_id"] = pd.to_numeric(df["campaign_id"], errors="coerce").fillna(0).astype("int64")
        df["creative_id"] = pd.to_numeric(df["creative_id"], errors="coerce").fillna(0).astype("int64")

        if df.empty:
            logger.info("%s: пусто после очистки — пропускаю insert", csv_name)
            return

        rows = df[cols].values.tolist()
        client.insert(f"{DB}.{table}", rows, column_names=cols)
        logger.info("Загружено в %s.%s: %d строк", DB, table, len(df))

    insert_csv("impressions_clean.csv", "raw_impressions")
    insert_csv("clicks_clean.csv", "raw_clicks")


def data_check() -> None:
    """
    Проверка успешности загрузки: убеждаемся, что за последний час есть данные
    в `raw_impressions` и/или `raw_clicks`. Если обе выборки пустые — падаем с ошибкой.
    """
    client: Client = get_ch_client()
    one_hour: int = client.query(
        f"SELECT count() FROM {DB}.raw_impressions WHERE ts >= now() - INTERVAL 1 HOUR"
    ).result_rows[0][0]
    clk_hour: int = client.query(
        f"SELECT count() FROM {DB}.raw_clicks WHERE ts >= now() - INTERVAL 1 HOUR"
    ).result_rows[0][0]
    logger.info("Импрешены за час: %s, клики за час: %s", one_hour, clk_hour)
    if one_hour == 0 and clk_hour == 0:
        raise RuntimeError("В ClickHouse нет свежих данных за последний час.")


def run_aggregations() -> None:
    """
    Выполняет проверки/агрегации из `queries.sql`, сохраняет результат каждого
    стейтмента в CSV и ПЕЧАТАЕТ ИХ В ЛОГ.
    """
    client: Client = get_ch_client()
    with open(QUERIES_PATH, "r", encoding="utf-8") as f:
        raw: str = f.read()

    statements: List[str] = [s.strip() for s in raw.split(";") if s.strip()]
    out_dir: str = "/opt/airflow/logs/results"
    os.makedirs(out_dir, exist_ok=True)

    for i, stmt in enumerate(statements, start=1):
        rs = client.query(stmt)
        title = f"[Query {i}] {stmt.replace(os.linesep, ' ')[:120]}"

        df: Optional[pd.DataFrame] = getattr(rs, "result_df", None)
        if df is None or df.empty:
            rows = rs.result_rows or []
            if rows:
                df = pd.DataFrame(rows, columns=rs.column_names)
            else:
                df = pd.DataFrame()

        _log_df(title, df)

        out_file: str = os.path.join(
            out_dir, f"query_{i}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}.csv"
        )
        if not df.empty:
            df.to_csv(out_file, index=False)
            logger.info("[Query %d] сохранён результат: %s", i, out_file)
        else:
            logger.info("[Query %d] результат пуст — файл не записан.", i)


def fraud_check() -> None:
    """
    Антифрод: >5 кликов за 10s с одного IP за последний час.
    Печатает последние срабатывания в лог.
    """
    client: Client = get_ch_client()
    stmt: str = f"""
    INSERT INTO {DB}.fraud_alerts (ts, ip, clicks, window_start, window_end)
    SELECT
      now('UTC') AS ts,
      ip,
      clicks,
      window_start,
      window_start + INTERVAL 10 SECOND AS window_end
    FROM
    (
      SELECT
        ip,
        toStartOfInterval(ts, INTERVAL 10 SECOND, 'UTC') AS window_start,
        count() AS clicks
      FROM {DB}.raw_clicks
      WHERE ts >= now('UTC') - INTERVAL 1 HOUR
      GROUP BY ip, window_start
      HAVING clicks > 5
    );
    """
    inserted = client.command(stmt)
    logger.info("fraud_check: вставлено алертов (возможно 0): %s", inserted)

    rs = client.query(f"""
        SELECT ts, ip, clicks, window_start, window_end
        FROM {DB}.fraud_alerts
        WHERE ts >= now('UTC') - INTERVAL 24 HOUR
        ORDER BY ts DESC
        LIMIT 10
    """)
    df = getattr(rs, "result_df", None) or pd.DataFrame(rs.result_rows or [], columns=rs.column_names)
    _log_df("Последние алерты (за 24 часа)", df, max_rows=10)



default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="etl_ads_minutely",
    default_args=default_args,
    start_date=days_ago(1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["ads", "clickhouse", "demo"],
    doc_md=description,
    description="Ежеминутный ETL по рекламным событиям (импрешны/клики) с проверками и антифродом.",
) as dag:

    t0_init = PythonOperator(
        task_id="ensure_tables",
        python_callable=ensure_tables,
        sla=timedelta(minutes=2),
    )

    t1_extract = PythonOperator(
        task_id="extract",
        python_callable=extract,
        sla=timedelta(minutes=2),
    )

    t2_validate = PythonOperator(
        task_id="validate_and_clean",
        python_callable=validate_and_clean,
        sla=timedelta(minutes=2),
    )

    t3_load = PythonOperator(
        task_id="load_to_clickhouse",
        python_callable=load_to_clickhouse,
        sla=timedelta(minutes=2),
    )

    t4_check = PythonOperator(
        task_id="data_check",
        python_callable=data_check,
        sla=timedelta(minutes=2),
    )

    t5_aggs = PythonOperator(
        task_id="run_aggregations",
        python_callable=run_aggregations,
        sla=timedelta(minutes=2),
    )

    t6_fraud = PythonOperator(
        task_id="fraud_check",
        python_callable=fraud_check,
        sla=timedelta(minutes=2), 
    )

    t0_init >> t1_extract >> t2_validate >> t3_load >> t4_check >> t5_aggs >> t6_fraud
