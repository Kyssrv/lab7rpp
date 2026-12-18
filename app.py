
import os
import time
import threading
from datetime import datetime, timezone

import psycopg
from flask import Flask, jsonify

app = Flask(__name__)

# Настройки экземпляра
INSTANCE_ID = os.getenv("INSTANCE_ID", "instance-1")
PORT = int(os.getenv("PORT", "5001"))

# Настройки PostgreSQL
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "lr7_db"),
    "user": os.getenv("DB_USER", "lr7_user"),
    "password": os.getenv("DB_PASSWORD", "lr7_password")
}

# Общий ключ блокировки для всех экземпляров
JOB_LOCK_KEY = 742019

# Интервал фоновой задачи
JOB_INTERVAL = 10


def get_db_connection():
    return psycopg.connect(**DB_CONFIG)


# Инициализация таблиц
def init_db():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS visits (
                    id INTEGER PRIMARY KEY,
                    count BIGINT NOT NULL DEFAULT 0
                )
            """)

            cur.execute("""
                INSERT INTO visits (id, count)
                VALUES (1, 0)
                ON CONFLICT (id) DO NOTHING
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS job_runs (
                    slot TIMESTAMPTZ PRIMARY KEY,
                    instance_id VARCHAR(100) NOT NULL,
                    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)


# Вычисление начала текущего 10-секундного интервала
def get_current_slot():
    now = time.time()
    slot_timestamp = int(now // JOB_INTERVAL) * JOB_INTERVAL

    return datetime.fromtimestamp(
        slot_timestamp,
        tz=timezone.utc
    )


# Выполнение распределенной задачи
def run_periodic_job():
    slot = get_current_slot()

    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:

                # Пытаемся получить общую блокировку
                cur.execute(
                    "SELECT pg_try_advisory_xact_lock(%s)",
                    (JOB_LOCK_KEY,)
                )

                lock_acquired = cur.fetchone()[0]

                if not lock_acquired:
                    print(
                        f"[{INSTANCE_ID}] Пропуск задачи: "
                        f"блокировка занята. Slot: {slot}",
                        flush=True
                    )
                    return

                # Проверяем, выполнялась ли задача в этом интервале
                cur.execute("""
                    SELECT instance_id
                    FROM job_runs
                    WHERE slot = %s
                """, (slot,))

                existing = cur.fetchone()

                if existing:
                    print(
                        f"[{INSTANCE_ID}] Задача уже выполнена "
                        f"экземпляром {existing[0]}. Slot: {slot}",
                        flush=True
                    )
                    return

                # Выполняем полезную работу
                print(
                    f"[{INSTANCE_ID}] ВЫПОЛНЕНИЕ ЗАДАЧИ. "
                    f"Slot: {slot}",
                    flush=True
                )

                # Регистрируем выполнение в PostgreSQL
                cur.execute("""
                    INSERT INTO job_runs (slot, instance_id)
                    VALUES (%s, %s)
                    ON CONFLICT (slot) DO NOTHING
                """, (slot, INSTANCE_ID))

                print(
                    f"[{INSTANCE_ID}] Задача успешно записана в job_runs",
                    flush=True
                )

    except Exception as error:
        print(
            f"[{INSTANCE_ID}] Ошибка фоновой задачи: {error}",
            flush=True
        )


# Фоновый цикл с интервалом 10 секунд
def background_scheduler():
    print(
        f"[{INSTANCE_ID}] Фоновый планировщик запущен",
        flush=True
    )

    while True:
        run_periodic_job()

        # Синхронизация по границам 10-секундных интервалов
        next_run = (
            (int(time.time() // JOB_INTERVAL) + 1)
            * JOB_INTERVAL
        )

        time.sleep(max(0.05, next_run - time.time()))


# HTTP-маршруты
@app.route("/health", methods=["GET"])
def health():
    return jsonify({
        "status": "ok",
        "instance_id": INSTANCE_ID
    })


@app.route("/process", methods=["GET"])
def process():
    return jsonify({
        "instance_id": INSTANCE_ID,
        "message": "Request processed successfully"
    })


# Увеличение общего счетчика посещений
@app.route("/visits", methods=["POST"])
def increment_visits():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE visits
                SET count = count + 1
                WHERE id = 1
                RETURNING count
            """)
            visits = cur.fetchone()[0]

    return jsonify({
        "visits": visits,
        "instance_id": INSTANCE_ID
    })


# Получение общего счетчика посещений
@app.route("/visits", methods=["GET"])
def get_visits():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT count
                FROM visits
                WHERE id = 1
            """)
            visits = cur.fetchone()[0]

    return jsonify({
        "visits": visits,
        "instance_id": INSTANCE_ID
    })


if __name__ == "__main__":
    init_db()

    scheduler_thread = threading.Thread(
        target=background_scheduler,
        daemon=True
    )
    scheduler_thread.start()

    app.run(
        host="0.0.0.0",
        port=PORT,
        debug=False,
        use_reloader=False
    )
