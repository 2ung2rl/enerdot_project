import json
from datetime import timedelta
import numpy as np
import pandas as pd
import pytz
from sqlalchemy import text
from db_utils import get_engine, log_pipeline_start, log_pipeline_end

KST = pytz.timezone("Asia/Seoul")


def run_step2(run_id: str) -> tuple[int, int]:
    engine = get_engine()
    step_run_id = f"{run_id}_STEP2"
    log_pipeline_start(engine, step_run_id, "STEP2_QUALITY_GATE_AND_FEATURE_MART")

    try:
        window_query = """
        SELECT
            r.raw_id,
            r.observed_at AT TIME ZONE 'Asia/Seoul' AS observed_at_kst,
            r.observed_at,
            r.plant_id,
            r.spc_name,
            COALESCE(c.capacity_kw, r.capacity_kw) AS capacity_kw,
            COALESCE(c.spike_ratio_limit, 1.15) AS spike_ratio_limit,
            r.temp,
            r.irradiance,
            r.wind_speed,
            r.cloud_cover,
            r.module_temp,
            r.generation_kw,
            EXTRACT(EPOCH FROM (
                r.observed_at - LAG(r.observed_at) OVER (PARTITION BY r.plant_id ORDER BY r.observed_at)
            )) / 3600.0 AS hours_since_prev,
            LAG(r.irradiance, 1) OVER (PARTITION BY r.plant_id ORDER BY r.observed_at) AS prev_irr_1h,
            LAG(r.irradiance, 2) OVER (PARTITION BY r.plant_id ORDER BY r.observed_at) AS prev_irr_2h
        FROM raw_weather_solar r
        LEFT JOIN plant_master_config c ON r.plant_id = c.plant_id
        WHERE COALESCE(c.is_active, TRUE) = TRUE
        ORDER BY r.plant_id, r.observed_at;
        """
        df = pd.read_sql(window_query, engine)
        total_cnt = len(df)

        quarantine_rows = []
        bad_row_ids = set()

        def add_quarantine(row, code, category, severity, action):
            bad_row_ids.add(row["raw_id"])
            snapshot = {
                "temp": None if pd.isna(row["temp"]) else float(row["temp"]),
                "irradiance": None if pd.isna(row["irradiance"]) else float(row["irradiance"]),
                "wind_speed": None if pd.isna(row["wind_speed"]) else float(row["wind_speed"]),
                "cloud_cover": None if pd.isna(row["cloud_cover"]) else float(row["cloud_cover"]),
                "module_temp": None if pd.isna(row["module_temp"]) else float(row["module_temp"]),
                "generation_kw": None if pd.isna(row["generation_kw"]) else float(row["generation_kw"]),
            }
            quarantine_rows.append(
                {
                    "run_id": run_id,
                    "observed_at": row["observed_at"],
                    "plant_id": row["plant_id"],
                    "spc_name": row["spc_name"],
                    "defect_code": code,
                    "defect_category": category,
                    "severity": severity,
                    "raw_snapshot": json.dumps(snapshot, ensure_ascii=False),
                    "recommended_action": action,
                }
            )

        for _, row in df.iterrows():
            hour = pd.to_datetime(row["observed_at_kst"]).hour

            if (
                pd.isna(row["temp"])
                or pd.isna(row["irradiance"])
                or pd.isna(row["generation_kw"])
                or not (-35.0 <= row["temp"] <= 55.0)
                or not (0.0 <= row["irradiance"] <= 1400.0)
                or row["generation_kw"] < 0
            ):
                add_quarantine(
                    row,
                    "OUT_OF_RANGE_OR_NULL",
                    "결측치 및 물리 허용범위 이탈",
                    "P1",
                    "기상청/RTU 센서 통신 점검 및 결측 구간 선형보간 검토 필요",
                )
                continue

            if pd.notna(row["hours_since_prev"]) and row["hours_since_prev"] > 1.0:
                gap_hrs = int(row["hours_since_prev"] - 1)
                add_quarantine(
                    row,
                    "TIMESTAMP_GAP",
                    f"시계열 데이터 누락 ({gap_hrs}시간 공백 후 복구)",
                    "P2",
                    f"직전 {gap_hrs}시간 누락 레코드 백필(Backfill) 수집 실행 권고",
                )

            if (hour >= 21 or hour <= 4) and (row["irradiance"] > 10.0 or row["generation_kw"] > 5.0):
                add_quarantine(
                    row,
                    "NIGHT_SOLAR_ANOMALY",
                    "야간 시간대 일사량/발전량 이상치",
                    "P1",
                    "일사량계 영점(Zero-offset) 보정 및 인버터 야간 역전류 점검",
                )

            limit_ratio = float(row["spike_ratio_limit"])
            if row["generation_kw"] > row["capacity_kw"] * limit_ratio:
                add_quarantine(
                    row,
                    "SPIKE_OVER_CAPACITY",
                    f"정격용량({int(limit_ratio*100)}%) 초과 발전량 스파이크",
                    "P1",
                    "인버터 계측 펄스 오류 확인 및 원시 1분 단위 로그 재집계",
                )

            if (
                6 <= hour <= 18
                and row["irradiance"] > 50.0
                and pd.notna(row["prev_irr_1h"])
                and pd.notna(row["prev_irr_2h"])
                and row["irradiance"] == row["prev_irr_1h"] == row["prev_irr_2h"]
            ):
                add_quarantine(
                    row,
                    "SENSOR_FLATLINE",
                    "주간 일사량/발전량 센서 고착(Flatline)",
                    "P2",
                    "현장 데이터로거(RTU) 프리즈 상태 확인 및 재부팅 권고",
                )

        if quarantine_rows:
            q_sql = text("""
                INSERT INTO quarantine_anomaly_log (
                    run_id, observed_at, plant_id, spc_name,
                    defect_code, defect_category, severity, raw_snapshot, recommended_action, resolution_status
                )
                VALUES (
                    :run_id, :observed_at, :plant_id, :spc_name,
                    :defect_code, :defect_category, :severity, CAST(:raw_snapshot AS JSONB), :recommended_action, 'PENDING'
                )
                ON CONFLICT (plant_id, observed_at, defect_code) DO UPDATE SET
                    run_id = EXCLUDED.run_id,
                    raw_snapshot = EXCLUDED.raw_snapshot,
                    detected_at = NOW()
                WHERE quarantine_anomaly_log.resolution_status = 'PENDING';
            """)
            with engine.begin() as conn:
                conn.execute(q_sql, quarantine_rows)

        # 이미 운영자가 수동 승인(APPROVED)한 레코드는 마트에서 유지
        approved_df = pd.read_sql(
            "SELECT plant_id, observed_at FROM quarantine_anomaly_log WHERE resolution_status IN ('APPROVED', 'DISCARDED');",
            engine,
        )
        handled_keys = set(zip(approved_df["plant_id"], approved_df["observed_at"]))

        clean_df = df[~df["raw_id"].isin(bad_row_ids)].copy()
        if handled_keys:
            clean_df = clean_df[
                ~clean_df.apply(lambda r: (r["plant_id"], r["observed_at"]) in handled_keys, axis=1)
            ].copy()

        clean_df = clean_df.sort_values(["plant_id", "observed_at"]).reset_index(drop=True)

        obs_kst = pd.to_datetime(clean_df["observed_at_kst"])
        clean_df["hour_of_day"] = obs_kst.dt.hour
        clean_df["is_daylight"] = clean_df["hour_of_day"].between(6, 19)
        clean_df["temp_diff_module"] = (clean_df["module_temp"] - clean_df["temp"]).round(2)

        theo_gen = clean_df["capacity_kw"] * (clean_df["irradiance"] / 1000.0)
        clean_df["performance_ratio"] = np.where(
            theo_gen > 10.0,
            np.clip(clean_df["generation_kw"] / theo_gen, 0.0, 1.2),
            0.0,
        ).round(4)

        clean_df["irradiance_ma3h"] = (
            clean_df.groupby("plant_id")["irradiance"]
            .transform(lambda s: s.rolling(3, min_periods=1).mean())
            .round(2)
        )
        clean_df["generation_lag1h"] = clean_df.groupby("plant_id")["generation_kw"].shift(1)
        clean_df["generation_lag1h"] = clean_df["generation_lag1h"].fillna(clean_df["generation_kw"]).round(3)

        max_obs = clean_df["observed_at"].max()
        split_cutoff = max_obs - timedelta(days=10)
        clean_df["dataset_split"] = np.where(clean_df["observed_at"] >= split_cutoff, "CURRENT", "BASELINE")

        mart_cols = [
            "observed_at", "plant_id", "spc_name", "capacity_kw",
            "temp", "irradiance", "wind_speed", "cloud_cover", "module_temp", "generation_kw",
            "hour_of_day", "is_daylight", "temp_diff_module", "performance_ratio",
            "irradiance_ma3h", "generation_lag1h", "dataset_split",
        ]
        mart_records = clean_df[mart_cols].to_dict(orient="records")

        mart_sql = text("""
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
                :irradiance_ma3h, :generation_lag1h, :dataset_split
            )
            ON CONFLICT (plant_id, observed_at) DO UPDATE SET
                capacity_kw = EXCLUDED.capacity_kw,
                temp = EXCLUDED.temp,
                irradiance = EXCLUDED.irradiance,
                wind_speed = EXCLUDED.wind_speed,
                cloud_cover = EXCLUDED.cloud_cover,
                module_temp = EXCLUDED.module_temp,
                generation_kw = EXCLUDED.generation_kw,
                performance_ratio = EXCLUDED.performance_ratio,
                irradiance_ma3h = EXCLUDED.irradiance_ma3h,
                generation_lag1h = EXCLUDED.generation_lag1h,
                dataset_split = EXCLUDED.dataset_split,
                processed_at = NOW();
        """)
        with engine.begin() as conn:
            conn.execute(mart_sql, mart_records)

        quarantined_cnt = len(bad_row_ids)
        passed_cnt = len(mart_records)
        log_pipeline_end(
            engine,
            step_run_id,
            status="SUCCESS",
            total_records=total_cnt,
            passed_records=passed_cnt,
            quarantined_records=quarantined_cnt,
        )
        print(
            f"[Step 2 완료] 전체 {total_cnt:,}건 중 정상 {passed_cnt:,}건 마트 적재 / "
            f"불량 {quarantined_cnt:,}건 격리 차단 (통과율 {passed_cnt/total_cnt*100:.2f}%)"
        )
        return passed_cnt, quarantined_cnt

    except Exception as e:
        log_pipeline_end(engine, step_run_id, status="FAILED", error_message=str(e))
        raise
