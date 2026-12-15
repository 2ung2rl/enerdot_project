import numpy as np
import pandas as pd
from scipy import stats
from sqlalchemy import text
from db_utils import get_engine, log_pipeline_start, log_pipeline_end


def calculate_psi(baseline: np.ndarray, current: np.ndarray, bins: int = 10) -> float:
    quantiles = np.linspace(0, 100, bins + 1)
    bin_edges = np.unique(np.percentile(baseline, quantiles))
    if len(bin_edges) < 3:
        return 0.0

    bin_edges[0] = -np.inf
    bin_edges[-1] = np.inf

    base_counts, _ = np.histogram(baseline, bins=bin_edges)
    curr_counts, _ = np.histogram(current, bins=bin_edges)

    base_pct = np.clip(base_counts / len(baseline), 1e-6, 1.0)
    curr_pct = np.clip(curr_counts / len(current), 1e-6, 1.0)

    psi = np.sum((curr_pct - base_pct) * np.log(curr_pct / base_pct))
    return round(float(psi), 4)


def run_step3(run_id: str) -> int:
    engine = get_engine()
    step_run_id = f"{run_id}_STEP3"
    log_pipeline_start(engine, step_run_id, "STEP3_MLOPS_DRIFT_MONITORING")

    try:
        df = pd.read_sql(
            "SELECT * FROM std_feature_mart WHERE is_daylight = TRUE;",
            engine,
        )
        cfg_df = pd.read_sql("SELECT plant_id, psi_threshold FROM plant_master_config;", engine)
        psi_map = dict(zip(cfg_df["plant_id"], cfg_df["psi_threshold"].astype(float)))

        target_features = [
            "temp",
            "irradiance",
            "cloud_cover",
            "module_temp",
            "performance_ratio",
            "generation_kw",
        ]

        drift_records = []
        plants = ["ALL"] + sorted(df["plant_id"].unique().tolist())

        for pid in plants:
            sub = df if pid == "ALL" else df[df["plant_id"] == pid]
            base_df = sub[sub["dataset_split"] == "BASELINE"]
            curr_df = sub[sub["dataset_split"] == "CURRENT"]
            threshold = psi_map.get(pid, 0.25)

            for feat in target_features:
                b_vals = base_df[feat].dropna().to_numpy(dtype=float)
                c_vals = curr_df[feat].dropna().to_numpy(dtype=float)
                if len(b_vals) == 0 or len(c_vals) == 0:
                    continue

                psi = calculate_psi(b_vals, c_vals, bins=10)
                ks_stat, ks_pval = stats.ks_2samp(b_vals, c_vals)

                if psi >= threshold:
                    status = "DRIFT_DETECTED"
                    retrain = True
                    note = f"[재학습 권고] {feat} 분포 급변(PSI={psi:.3f} >= {threshold:.2f}). 최신 기상/패널 열화 반영 재학습 필요"
                elif psi >= threshold * 0.4:
                    status = "WARNING"
                    retrain = False
                    note = f"[주의 관찰] {feat} 완만한 분포 이동 감지(PSI={psi:.3f}). 추이 모니터링 지속"
                else:
                    status = "NORMAL"
                    retrain = False
                    note = f"[정상] {feat} 학습 기준 분포 유지 중(PSI={psi:.3f})"

                drift_records.append(
                    {
                        "run_id": run_id,
                        "plant_id": pid,
                        "feature_name": feat,
                        "baseline_mean": round(float(np.mean(b_vals)), 4),
                        "current_mean": round(float(np.mean(c_vals)), 4),
                        "psi_score": psi,
                        "ks_statistic": round(float(ks_stat), 4),
                        "ks_pvalue": round(float(ks_pval), 6),
                        "drift_status": status,
                        "retrain_recommended": retrain,
                        "action_note": note,
                    }
                )

        insert_sql = text("""
            INSERT INTO data_drift_log (
                run_id, plant_id, feature_name, baseline_mean, current_mean,
                psi_score, ks_statistic, ks_pvalue, drift_status, retrain_recommended, action_note
            )
            VALUES (
                :run_id, :plant_id, :feature_name, :baseline_mean, :current_mean,
                :psi_score, :ks_statistic, :ks_pvalue, :drift_status, :retrain_recommended, :action_note
            );
        """)
        with engine.begin() as conn:
            conn.execute(insert_sql, drift_records)

        drift_cnt = sum(1 for r in drift_records if r["drift_status"] == "DRIFT_DETECTED")
        log_pipeline_end(
            engine,
            step_run_id,
            status="SUCCESS",
            total_records=len(drift_records),
            passed_records=len(drift_records) - drift_cnt,
            quarantined_records=drift_cnt,
        )
        print(f"[Step 3 완료] 총 {len(drift_records)}개 피처 구간 점검 완료 (드리프트 경보 {drift_cnt}건 탐지)")
        return drift_cnt

    except Exception as e:
        log_pipeline_end(engine, step_run_id, status="FAILED", error_message=str(e))
        raise
