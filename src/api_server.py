import json
import os
from datetime import datetime, timedelta
from typing import Optional
import pandas as pd
import pytz
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel
from sqlalchemy import text
import sys
sys.path.append("/app/src")
from db_utils import get_engine, init_schema
from main_pipeline import main as run_full_pipeline
from src.db_utils import get_engine, init_schema
from src.main_pipeline import main as run_full_pipeline

KST = pytz.timezone("Asia/Seoul")
REPORT_DIR = "/app/reports" if os.path.exists("/app/reports") else "reports"

app = FastAPI(
    title="Enerdot Solar Data Governance & MLOps Admin API",
    description="격리 데이터 보정 승인/폐기, 발전소 임계치 관리 및 감사 로그 API",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def on_startup():
    engine = get_engine()
    init_schema(engine)


class ApproveRequest(BaseModel):
    irradiance: float
    generation_kw: float
    operator_note: str


class DiscardRequest(BaseModel):
    operator_note: str


class PlantConfigUpdate(BaseModel):
    capacity_kw: float
    psi_threshold: float
    spike_ratio_limit: float


@app.get("/")
def serve_dashboard():
    html_path = os.path.join(REPORT_DIR, "enerdot_pipeline_dashboard.html")
    if os.path.exists(html_path):
        return FileResponse(html_path)
    return {"message": "대시보드가 아직 생성되지 않았습니다. POST /api/pipeline/rerun 을 호출해 주세요."}


@app.get("/api/health")
def health_check():
    engine = get_engine()
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return {"status": "ok", "database": "connected"}


@app.get("/api/quarantine")
def list_pending_quarantine():
    engine = get_engine()
    sql = """
    SELECT
        quarantine_id,
        to_char(observed_at AT TIME ZONE 'Asia/Seoul', 'YYYY-MM-DD HH24:MI') AS observed_at_kst,
        plant_id,
        spc_name,
        defect_code,
        defect_category,
        severity,
        recommended_action,
        resolution_status,
        raw_snapshot::text AS raw_snapshot
    FROM quarantine_anomaly_log
    WHERE resolution_status = 'PENDING'
    ORDER BY severity ASC, observed_at DESC;
    """
    df = pd.read_sql(sql, engine)
    return df.to_dict(orient="records")


@app.post("/api/quarantine/{quarantine_id}/approve")
def approve_and_remediate(quarantine_id: int, req: ApproveRequest):
    engine = get_engine()
    with engine.begin() as conn:
        q_row = conn.execute(
            text("SELECT * FROM quarantine_anomaly_log WHERE quarantine_id = :qid FOR UPDATE;"),
            {"qid": quarantine_id},
        ).mappings().first()

        if not q_row:
            raise HTTPException(status_code=404, detail="격리 레코드를 찾을 수 없습니다.")

        raw_row = conn.execute(
            text("SELECT * FROM raw_weather_solar WHERE plant_id = :pid AND observed_at = :obs;"),
            {"pid": q_row["plant_id"], "obs": q_row["observed_at"]},
        ).mappings().first()

        if not raw_row:
            raise HTTPException(status_code=404, detail="원천 시계열 레코드를 찾을 수 없습니다.")

        cap = float(raw_row["capacity_kw"])
        temp = float(raw_row["temp"]) if raw_row["temp"] is not None and -35 <= float(raw_row["temp"]) <= 55 else 18.0
        wind = float(raw_row["wind_speed"]) if raw_row["wind_speed"] is not None else 2.5
        cloud = float(raw_row["cloud_cover"]) if raw_row["cloud_cover"] is not None else 30.0
        mod_temp = round(temp + (req.irradiance / 800.0) * 22.0 - wind * 0.4, 2)

        obs_kst = q_row["observed_at"].astimezone(KST)
        hour_of_day = obs_kst.hour
        is_daylight = 6 <= hour_of_day <= 19
        theo_gen = cap * (req.irradiance / 1000.0)
        pr = round(min(max(req.generation_kw / theo_gen, 0.0), 1.2), 4) if theo_gen > 10.0 else 0.0

        # 1) 보정된 정상 데이터를 피처 마트(std_feature_mart)에 Upsert 적재
        conn.execute(
            text("""
                INSERT INTO std_feature_mart (
                    observed_at, plant_id, spc_name, capacity_kw,
                    temp, irradiance, wind_speed, cloud_cover, module_temp, generation_kw,
                    hour_of_day, is_daylight, temp_diff_module, performance_ratio,
                    irradiance_ma3h, generation_lag1h, dataset_split
                )
                VALUES (
                    :observed_at, :plant_id, :spc_name, :capacity_kw,
                    :temp, :irradiance, :wind_speed, :cloud_cover, :module_temp, :generation_kw,
                    :hour_of_day, :is_daylight, :temp_diff_module, :performance_ratio,
                    :irradiance_ma3h, :generation_lag1h, 'CURRENT'
                )
                ON CONFLICT (plant_id, observed_at) DO UPDATE SET
                    temp = EXCLUDED.temp,
                    irradiance = EXCLUDED.irradiance,
                    module_temp = EXCLUDED.module_temp,
                    generation_kw = EXCLUDED.generation_kw,
                    performance_ratio = EXCLUDED.performance_ratio,
                    processed_at = NOW();
            """),
            {
                "observed_at": q_row["observed_at"],
                "plant_id": q_row["plant_id"],
                "spc_name": q_row["spc_name"],
                "capacity_kw": cap,
                "temp": temp,
                "irradiance": req.irradiance,
                "wind_speed": wind,
                "cloud_cover": cloud,
                "module_temp": mod_temp,
                "generation_kw": req.generation_kw,
                "hour_of_day": hour_of_day,
                "is_daylight": is_daylight,
                "temp_diff_module": round(mod_temp - temp, 2),
                "performance_ratio": pr,
                "irradiance_ma3h": req.irradiance,
                "generation_lag1h": req.generation_kw,
            },
        )

        # 2) 격리 상태 APPROVED로 갱신
        conn.execute(
            text("""
                UPDATE quarantine_anomaly_log
                SET resolution_status = 'APPROVED', resolved_at = NOW()
                WHERE quarantine_id = :qid;
            """),
            {"qid": quarantine_id},
        )

        # 3) 감사 로그 기록
        conn.execute(
            text("""
                INSERT INTO data_governance_audit_log (
                    action_type, target_table, plant_id, observed_at,
                    operator_note, before_payload, after_payload
                )
                VALUES (
                    'APPROVE_AND_REMEDIATE', 'std_feature_mart', :pid, :obs,
                    :note, CAST(:before_p AS JSONB), CAST(:after_p AS JSONB)
                );
            """),
            {
                "pid": q_row["plant_id"],
                "obs": q_row["observed_at"],
                "note": f"[{q_row['defect_code']}] {req.operator_note}",
                "before_p": json.dumps(q_row["raw_snapshot"], ensure_ascii=False),
                "after_p": json.dumps({"irradiance": req.irradiance, "generation_kw": req.generation_kw}, ensure_ascii=False),
            },
        )

    return {"status": "approved", "quarantine_id": quarantine_id}


@app.delete("/api/quarantine/{quarantine_id}")
def discard_quarantine_record(quarantine_id: int, req: DiscardRequest):
    engine = get_engine()
    with engine.begin() as conn:
        q_row = conn.execute(
            text("SELECT * FROM quarantine_anomaly_log WHERE quarantine_id = :qid FOR UPDATE;"),
            {"qid": quarantine_id},
        ).mappings().first()

        if not q_row:
            raise HTTPException(status_code=404, detail="격리 레코드를 찾을 수 없습니다.")

        conn.execute(
            text("""
                UPDATE quarantine_anomaly_log
                SET resolution_status = 'DISCARDED', resolved_at = NOW()
                WHERE quarantine_id = :qid;
            """),
            {"qid": quarantine_id},
        )

        conn.execute(
            text("""
                INSERT INTO data_governance_audit_log (
                    action_type, target_table, plant_id, observed_at,
                    operator_note, before_payload
                )
                VALUES (
                    'DISCARD_ANOMALY', 'quarantine_anomaly_log', :pid, :obs,
                    :note, CAST(:before_p AS JSONB)
                );
            """),
            {
                "pid": q_row["plant_id"],
                "obs": q_row["observed_at"],
                "note": f"[{q_row['defect_code']}] {req.operator_note}",
                "before_p": json.dumps(q_row["raw_snapshot"], ensure_ascii=False),
            },
        )

    return {"status": "discarded", "quarantine_id": quarantine_id}


@app.get("/api/plants")
def get_plant_configs():
    engine = get_engine()
    df = pd.read_sql(
        "SELECT plant_id, spc_name, capacity_kw, psi_threshold, spike_ratio_limit, is_active FROM plant_master_config ORDER BY plant_id;",
        engine,
    )
    return df.to_dict(orient="records")


@app.put("/api/plants/{plant_id}")
def update_plant_config(plant_id: str, cfg: PlantConfigUpdate):
    engine = get_engine()
    with engine.begin() as conn:
        old = conn.execute(
            text("SELECT * FROM plant_master_config WHERE plant_id = :pid;"),
            {"pid": plant_id},
        ).mappings().first()
        if not old:
            raise HTTPException(status_code=404, detail="발전소 ID를 찾을 수 없습니다.")

        conn.execute(
            text("""
                UPDATE plant_master_config
                SET capacity_kw = :cap,
                    psi_threshold = :psi,
                    spike_ratio_limit = :spk,
                    updated_at = NOW()
                WHERE plant_id = :pid;
            """),
            {"pid": plant_id, "cap": cfg.capacity_kw, "psi": cfg.psi_threshold, "spk": cfg.spike_ratio_limit},
        )

        conn.execute(
            text("""
                INSERT INTO data_governance_audit_log (
                    action_type, target_table, plant_id, operator_note, before_payload, after_payload
                )
                VALUES (
                    'UPDATE_PLANT_THRESHOLD', 'plant_master_config', :pid, :note,
                    CAST(:before_p AS JSONB), CAST(:after_p AS JSONB)
                );
            """),
            {
                "pid": plant_id,
                "note": f"용량 {cfg.capacity_kw}kW, PSI 임계치 {cfg.psi_threshold}, 스파이크 한도 {cfg.spike_ratio_limit}배로 변경",
                "before_p": json.dumps({"capacity_kw": float(old["capacity_kw"]), "psi_threshold": float(old["psi_threshold"]), "spike_ratio_limit": float(old["spike_ratio_limit"])}),
                "after_p": json.dumps(cfg.model_dump()),
            },
        )
    return {"status": "updated", "plant_id": plant_id}


@app.post("/api/pipeline/rerun")
def rerun_pipeline():
    run_full_pipeline()
    return {"status": "completed"}


@app.get("/api/audit-logs")
def get_audit_logs():
    engine = get_engine()
    sql = """
    SELECT
        audit_id,
        action_type,
        plant_id,
        to_char(observed_at AT TIME ZONE 'Asia/Seoul', 'YYYY-MM-DD HH24:MI') AS observed_at_kst,
        operator_note,
        to_char(created_at AT TIME ZONE 'Asia/Seoul', 'YYYY-MM-DD HH24:MI:SS') AS created_at_kst
    FROM data_governance_audit_log
    ORDER BY audit_id DESC
    LIMIT 50;
    """
    df = pd.read_sql(sql, engine)
    return df.to_dict(orient="records")
