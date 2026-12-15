import os
from datetime import datetime
import pytz
from sqlalchemy import create_engine, text

KST = pytz.timezone("Asia/Seoul")

DEFAULT_PLANTS = [
    {"plant_id": "PLT-HN-01", "spc_name": "해남그린에너지SPC", "capacity_kw": 1000.0, "psi_threshold": 0.25, "spike_ratio_limit": 1.15},
    {"plant_id": "PLT-YJ-02", "spc_name": "영암솔라파크SPC", "capacity_kw": 850.0, "psi_threshold": 0.25, "spike_ratio_limit": 1.15},
    {"plant_id": "PLT-SS-03", "spc_name": "서산태양광발전SPC", "capacity_kw": 1200.0, "psi_threshold": 0.25, "spike_ratio_limit": 1.15},
    {"plant_id": "PLT-JJ-04", "spc_name": "제주클린파워SPC", "capacity_kw": 600.0, "psi_threshold": 0.25, "spike_ratio_limit": 1.15},
    {"plant_id": "PLT-GC-05", "spc_name": "김천햇빛발전SPC", "capacity_kw": 950.0, "psi_threshold": 0.25, "spike_ratio_limit": 1.15},
]


def get_engine():
    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5432")
    user = os.getenv("DB_USER", "enerdot_admin")
    password = os.getenv("DB_PASSWORD", "enerdot_pass_2026")
    db_name = os.getenv("DB_NAME", "solar_mlops_dw")

    url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db_name}"
    return create_engine(url, pool_pre_ping=True)


def init_schema(engine):
    with open("db/init.sql", "r", encoding="utf-8") as f:
        ddl_sql = f.read()
    statements = [stmt.strip() for stmt in ddl_sql.split(";") if stmt.strip()]
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))

        seed_sql = text("""
            INSERT INTO plant_master_config (plant_id, spc_name, capacity_kw, psi_threshold, spike_ratio_limit)
            VALUES (:plant_id, :spc_name, :capacity_kw, :psi_threshold, :spike_ratio_limit)
            ON CONFLICT (plant_id) DO NOTHING;
        """)
        conn.execute(seed_sql, DEFAULT_PLANTS)


def log_pipeline_start(engine, run_id: str, step_name: str):
    now = datetime.now(KST)
    sql = text("""
        INSERT INTO pipeline_run_log (run_id, step_name, started_at, status)
        VALUES (:run_id, :step_name, :started_at, 'RUNNING')
        ON CONFLICT (run_id) DO UPDATE
        SET step_name = EXCLUDED.step_name,
            started_at = EXCLUDED.started_at,
            status = 'RUNNING',
            error_message = NULL;
    """)
    with engine.begin() as conn:
        conn.execute(sql, {"run_id": run_id, "step_name": step_name, "started_at": now})


def log_pipeline_end(
    engine,
    run_id: str,
    status: str,
    total_records: int = 0,
    passed_records: int = 0,
    quarantined_records: int = 0,
    error_message: str = None,
):
    now = datetime.now(KST)
    pass_rate = round((passed_records / total_records) * 100, 2) if total_records > 0 else 0.0

    sql = text("""
        UPDATE pipeline_run_log
        SET finished_at = :finished_at,
            duration_sec = EXTRACT(EPOCH FROM (:finished_at - started_at)),
            total_records = :total_records,
            passed_records = :passed_records,
            quarantined_records = :quarantined_records,
            pass_rate_pct = :pass_rate_pct,
            status = :status,
            error_message = :error_message
        WHERE run_id = :run_id;
    """)
    with engine.begin() as conn:
        conn.execute(
            sql,
            {
                "run_id": run_id,
                "finished_at": now,
                "total_records": total_records,
                "passed_records": passed_records,
                "quarantined_records": quarantined_records,
                "pass_rate_pct": pass_rate,
                "status": status,
                "error_message": error_message,
            },
        )
