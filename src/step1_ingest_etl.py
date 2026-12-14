from datetime import datetime, timedelta
import numpy as np
import pandas as pd
import pytz
from sqlalchemy import text
from db_utils import get_engine, log_pipeline_start, log_pipeline_end

KST = pytz.timezone("Asia/Seoul")

# 에너닷 관리 대상 5개 태양광 발전소 (SPC별 포트폴리오)
PLANTS = [
    {"plant_id": "PLT-HN-01", "spc_name": "해남그린에너지SPC", "capacity_kw": 1000.0},
    {"plant_id": "PLT-YJ-02", "spc_name": "영암솔라파크SPC", "capacity_kw": 850.0},
    {"plant_id": "PLT-SS-03", "spc_name": "서산태양광발전SPC", "capacity_kw": 1200.0},
    {"plant_id": "PLT-JJ-04", "spc_name": "제주클린파워SPC", "capacity_kw": 600.0},
    {"plant_id": "PLT-GC-05", "spc_name": "김천햇빛발전SPC", "capacity_kw": 950.0},
]


def generate_solar_timeseries(days: int = 60) -> pd.DataFrame:
    """현실적인 기상·태양광 시계열 데이터 생성 + 의도적 데이터 결함 및 드리프트 주입"""
    rng = np.random.default_rng(seed=2026)

    end_time = datetime.now(KST).replace(minute=0, second=0, microsecond=0)
    start_time = end_time - timedelta(days=days)
    timestamps = pd.date_range(start=start_time, end=end_time - timedelta(hours=1), freq="1h", tz=KST)

    records = []
    drift_cutoff = end_time - timedelta(days=10)  # 최근 10일은 추론(CURRENT) 구간 + 드리프트 시나리오

    for plant in PLANTS:
        pid = plant["plant_id"]
        spc = plant["spc_name"]
        cap = plant["capacity_kw"]

        for ts in timestamps:
            hour = ts.hour
            is_recent_drift = ts >= drift_cutoff

            # 1. 정상 물리 패턴 생성
            # 외기온도: 일교차 반영
            base_temp = 16.0 + 6.0 * np.sin((hour - 9) * np.pi / 12) + rng.normal(0, 1.5)
            # 최근 10일간 이상 고온 및 구름 증가(드리프트 시나리오)
            if is_recent_drift and pid in ["PLT-HN-01", "PLT-YJ-02"]:
                base_temp += 6.5
                cloud = np.clip(rng.normal(68, 18), 0, 100)
            else:
                cloud = np.clip(rng.normal(30, 20), 0, 100)

            wind = np.clip(rng.normal(2.8, 1.1), 0.1, 15.0)

            # 일사량 (06시~19시 주간에만 양수)
            if 6 <= hour <= 19:
                solar_angle = np.sin((hour - 6) * np.pi / 13)
                clear_sky_irr = 950.0 * (solar_angle ** 1.2)
                irr = max(0.0, clear_sky_irr * (1 - 0.65 * (cloud / 100.0)) + rng.normal(0, 20))
            else:
                irr = 0.0

            # 모듈 표면온도
            mod_temp = base_temp + (irr / 800.0) * 22.0 - (wind * 0.4) + rng.normal(0, 0.8)

            # 발전량 계산 (온도 상승 시 효율 저하 반영)
            temp_loss = max(0.0, (mod_temp - 25.0) * 0.004)
            eff = 0.84 - temp_loss
            if is_recent_drift and pid in ["PLT-HN-01", "PLT-YJ-02"]:
                eff *= 0.78  # 패널 오염/열화로 인한 효율 저하 드리프트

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

    # =========================================================================
    # 실무 데이터 결함 시나리오 의도적 주입 (Step 2 Quality Gate 검증용)
    # =========================================================================
    # 결함 1: 야간 시간대(새벽 2시) 센서 오작동으로 일사량 및 발전량 양수 기록
    night_mask = (df["plant_id"] == "PLT-HN-01") & (df["observed_at"].dt.hour == 2) & (df.index % 7 == 0)
    df.loc[night_mask, "irradiance"] = 185.5
    df.loc[night_mask, "generation_kw"] = 142.3

    # 결함 2: 인버터/통신 스파이크 오류 (설비 정격용량의 130% 초과 폭증)
    spike_mask = (df["plant_id"] == "PLT-SS-03") & (df["observed_at"].dt.hour == 13) & (df.index % 11 == 0)
    df.loc[spike_mask, "generation_kw"] = df.loc[spike_mask, "capacity_kw"] * 1.42

    # 결함 3: 센서 고착 (Flatline - 동일 일사량/발전량 값이 5시간 연속 고정)
    flat_idx = df[(df["plant_id"] == "PLT-JJ-04") & (df["observed_at"].dt.hour == 10)].index[:3]
    for start_i in flat_idx:
        df.loc[start_i : start_i + 4, "irradiance"] = 512.40
        df.loc[start_i : start_i + 4, "generation_kw"] = 258.120

    # 결함 4: 결측치(NaN) 및 물리적 허용 범위 이탈 (외기온도 -99도 오류)
    null_idx = df[df["plant_id"] == "PLT-GC-05"].sample(n=12, random_state=42).index
    df.loc[null_idx[:6], "irradiance"] = np.nan
    df.loc[null_idx[6:], "temp"] = -99.0

    # 결함 5: 시계열 누락 (Timestamp Gap - 일부 시간대 레코드 유실 시뮬레이션)
    gap_idx = df[(df["plant_id"] == "PLT-YJ-02") & (df["observed_at"].dt.hour == 15)].sample(n=6, random_state=7).index
    df = df.drop(index=gap_idx).reset_index(drop=True)

    return df


def run_step1(run_id: str) -> int:
    engine = get_engine()
    step_run_id = f"{run_id}_STEP1"
    log_pipeline_start(engine, step_run_id, "STEP1_INGEST_RAW_TIMESERIES")

    try:
        df = generate_solar_timeseries(days=60)

        # NaN 값을 SQL NULL(None)로 안전하게 변환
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


if __name__ == "__main__":
    run_step1(datetime.now(KST).strftime("RUN_%Y%m%d_%H%M%S"))