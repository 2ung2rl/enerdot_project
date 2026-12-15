from datetime import datetime, timedelta
import numpy as np
import pandas as pd
import pytz
from sqlalchemy import text
from db_utils import get_engine, log_pipeline_start, log_pipeline_end

KST = pytz.timezone("Asia/Seoul")


def load_active_plants(engine) -> list[dict]:
    df = pd.read_sql(
        "SELECT plant_id, spc_name, capacity_kw FROM plant_master_config WHERE is_active = TRUE ORDER BY plant_id;",
        engine,
    )
    return df.to_dict(orient="records")


def generate_solar_timeseries(plants: list[dict], days: int = 60) -> pd.DataFrame:
    rng = np.random.default_rng(seed=2026)

    end_time = datetime.now(KST).replace(minute=0, second=0, microsecond=0)
    start_time = end_time - timedelta(days=days)
    timestamps = pd.date_range(start=start_time, end=end_time - timedelta(hours=1), freq="1h", tz=KST)

    records = []
    drift_cutoff = end_time - timedelta(days=10)

    for plant in plants:
        pid = plant["plant_id"]
        spc = plant["spc_name"]
        cap = float(plant["capacity_kw"])

        for ts in timestamps:
            hour = ts.hour
            is_recent_drift = ts >= drift_cutoff

            base_temp = 16.0 + 6.0 * np.sin((hour - 9) * np.pi / 12) + rng.normal(0, 1.5)
            if is_recent_drift and pid in ["PLT-HN-01", "PLT-YJ-02"]:
                base_temp += 6.5
                cloud = np.clip(rng.normal(68, 18), 0, 100)
            else:
                cloud = np.clip(rng.normal(30, 20), 0, 100)

            wind = np.clip(rng.normal(2.8, 1.1), 0.1, 15.0)

            if 6 <= hour <= 19:
                solar_angle = np.sin((hour - 6) * np.pi / 13)
                clear_sky_irr = 950.0 * (solar_angle ** 1.2)
                irr = max(0.0, clear_sky_irr * (1 - 0.65 * (cloud / 100.0)) + rng.normal(0, 20))
            else:
                irr = 0.0

            mod_temp = base_temp + (irr / 800.0) * 22.0 - (wind * 0.4) + rng.normal(0, 0.8)

            temp_loss = max(0.0, (mod_temp - 25.0) * 0.004)
            eff = 0.84 - temp_loss
            if is_recent_drift and pid in ["PLT-HN-01", "PLT-YJ-02"]:
                eff *= 0.78

            gen_kw = max(0.0, cap * (irr / 1000.0) * eff + rng.normal(0, cap * 0.01))
            if irr == 0.0:
                gen_kw = 0.0

            records.append(
                {
                    "observed_at": ts,
                    "plant_id": pid,
                    "spc_name": spc,
                    "capacity_kw": cap,
                    "temp": round(float(base_temp), 2),
                    "irradiance": round(float(irr), 2),
                    "wind_speed": round(float(wind), 2),
                    "cloud_cover": round(float(cloud), 2),
                    "module_temp": round(float(mod_temp), 2),
                    "generation_kw": round(float(gen_kw), 3),
                }
            )

    df = pd.DataFrame(records)

    # 결함 1: 야간 시간대 일사량/발전량 양수 기록
    night_mask = (df["plant_id"] == "PLT-HN-01") & (df["observed_at"].dt.hour == 2) & (df.index % 7 == 0)
    df.loc[night_mask, "irradiance"] = 185.5
    df.loc[night_mask, "generation_kw"] = 142.3

    # 결함 2: 인버터 스파이크
    spike_mask = (df["plant_id"] == "PLT-SS-03") & (df["observed_at"].dt.hour == 13) & (df.index % 11 == 0)
    df.loc[spike_mask, "generation_kw"] = df.loc[spike_mask, "capacity_kw"] * 1.42

    # 결함 3: 센서 고착 (Flatline)
    flat_idx = df[(df["plant_id"] == "PLT-JJ-04") & (df["observed_at"].dt.hour == 10)].index[:3]
    for start_i in flat_idx:
        df.loc[start_i : start_i + 4, "irradiance"] = 512.40
        df.loc[start_i : start_i + 4, "generation_kw"] = 258.120

    # 결함 4: 결측치 및 물리 범위 이탈
    gc_sub = df[df["plant_id"] == "PLT-GC-05"]
    if len(gc_sub) >= 12:
        null_idx = gc_sub.sample(n=12, random_state=42).index
        df.loc[null_idx[:6], "irradiance"] = np.nan
        df.loc[null_idx[6:], "temp"] = -99.0

    # 결함 5: 시계열 누락
    yj_sub = df[(df["plant_id"] == "PLT-YJ-02") & (df["observed_at"].dt.hour == 15)]
    if len(yj_sub) >= 6:
        gap_idx = yj_sub.sample(n=6, random_state=7).index
        df = df.drop(index=gap_idx).reset_index(drop=True)

    return df


def run_step1(run_id: str) -> int:
    engine = get_engine()
    step_run_id = f"{run_id}_STEP1"
    log_pipeline_start(engine, step_run_id, "STEP1_INGEST_RAW_TIMESERIES")

    try:
        plants = load_active_plants(engine)
        df = generate_solar_timeseries(plants=plants, days=60)
        df = df.where(pd.notnull(df), None)

        upsert_sql = text("""
            INSERT INTO raw_weather_solar (
                observed_at, plant_id, spc_name, capacity_kw,
                temp, irradiance, wind_speed, cloud_cover, module_temp, generation_kw
            )
            VALUES (
                :observed_at, :plant_id, :spc_name, :capacity_kw,
                :temp, :irradiance, :wind_speed, :cloud_cover, :module_temp, :generation_kw
            )
            ON CONFLICT (plant_id, observed_at) DO UPDATE SET
                spc_name = EXCLUDED.spc_name,
                capacity_kw = EXCLUDED.capacity_kw,
                temp = EXCLUDED.temp,
                irradiance = EXCLUDED.irradiance,
                wind_speed = EXCLUDED.wind_speed,
                cloud_cover = EXCLUDED.cloud_cover,
                module_temp = EXCLUDED.module_temp,
                generation_kw = EXCLUDED.generation_kw,
                ingested_at = NOW();
        """)

        rows = df.to_dict(orient="records")
        with engine.begin() as conn:
            conn.execute(upsert_sql, rows)

        log_pipeline_end(
            engine,
            step_run_id,
            status="SUCCESS",
            total_records=len(rows),
            passed_records=len(rows),
            quarantined_records=0,
        )
        print(f"[Step 1 완료] raw_weather_solar 테이블에 총 {len(rows):,}건 적재(Upsert) 성공")
        return len(rows)

    except Exception as e:
        log_pipeline_end(engine, step_run_id, status="FAILED", error_message=str(e))
        raise
