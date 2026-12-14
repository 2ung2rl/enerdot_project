import os
from datetime import datetime
import pytz
from sqlalchemy import create_engine, text

KST = pytz.timezone("Asia/Seoul")


def get_engine():
    """PostgreSQL 데이터베이스 연결 엔진 생성"""
    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5432")
    user = os.getenv("DB_USER", "enerdot_admin")
    password = os.getenv("DB_PASSWORD", "enerdot_pass_2026")
    db_name = os.getenv("DB_NAME", "solar_mlops_dw")

    url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db_name}"
    return create_engine(url, pool_pre_ping=True)


def init_schema(engine):
    """db/init.sql 파일을 읽어 세미콜론 단위로 순차 실행"""
    with open("db/init.sql", "r", encoding="utf-8") as f:
        ddl_sql = f.read()
    statements = [stmt.strip() for stmt in ddl_sql.split(";") if stmt.strip()]
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))


def log_pipeline_start(engine, run_id: str, step_name: str):
    """파이프라인 단계 시작을 pipeline_run_log 테이블에 기록"""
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
    """파이프라인 단계 종료 및 처리 건수/통과율을 기록"""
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