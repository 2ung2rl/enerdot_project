import os
from datetime import datetime
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import pytz
from db_utils import get_engine, log_pipeline_start, log_pipeline_end

KST = pytz.timezone("Asia/Seoul")
REPORT_DIR = "/app/reports" if os.path.exists("/app/reports") else "reports"


def run_step4(run_id: str):
    engine = get_engine()
    step_run_id = f"{run_id}_STEP4"
    log_pipeline_start(engine, step_run_id, "STEP4_GENERATE_DASHBOARD_AND_REPORTS")

    try:
        os.makedirs(REPORT_DIR, exist_ok=True)

        # 1. 발전소별 Quality Gate 통과율 집계
        plant_summary_sql = """
        WITH raw_cnt AS (
            SELECT plant_id, spc_name, COUNT(*) AS raw_records
            FROM raw_weather_solar
            GROUP BY plant_id, spc_name
        ),
        pass_cnt AS (
            SELECT plant_id, COUNT(*) AS passed_records,
                   ROUND(AVG(performance_ratio)::numeric, 4) AS avg_pr
            FROM std_feature_mart
            GROUP BY plant_id
        ),
        quar_cnt AS (
            SELECT plant_id, COUNT(DISTINCT observed_at) AS quarantined_records
            FROM quarantine_anomaly_log
            GROUP BY plant_id
        )
        SELECT
            r.plant_id,
            r.spc_name,
            r.raw_records,
            COALESCE(p.passed_records, 0) AS passed_records,
            COALESCE(q.quarantined_records, 0) AS quarantined_records,
            ROUND(COALESCE(p.passed_records, 0) * 100.0 / r.raw_records, 2) AS pass_rate_pct,
            COALESCE(p.avg_pr, 0) AS avg_performance_ratio
        FROM raw_cnt r
        LEFT JOIN pass_cnt p ON r.plant_id = p.plant_id
        LEFT JOIN quar_cnt q ON r.plant_id = q.plant_id
        ORDER BY r.plant_id;
        """
        df_plant = pd.read_sql(plant_summary_sql, engine)

        # 2. 결함 유형별 격리 상세 내역
        quarantine_sql = """
        SELECT
            observed_at AT TIME ZONE 'Asia/Seoul' AS observed_at_kst,
            plant_id,
            spc_name,
            defect_code,
            defect_category,
            severity,
            recommended_action,
            raw_snapshot::text AS raw_snapshot
        FROM quarantine_anomaly_log
        ORDER BY severity ASC, observed_at DESC;
        """
        df_quar = pd.read_sql(quarantine_sql, engine)

        # 3. 최신 실행 기준 피처 드리프트 리포트
        drift_sql = """
        SELECT
            plant_id,
            feature_name,
            baseline_mean,
            current_mean,
            psi_score,
            ks_statistic,
            ks_pvalue,
            drift_status,
            retrain_recommended,
            action_note
        FROM data_drift_log
        WHERE run_id = %(run_id)s
        ORDER BY psi_score DESC;
        """
        df_drift = pd.read_sql(drift_sql, engine, params={"run_id": run_id})

        # CSV 산출물 3종 저장
        df_plant.to_csv(os.path.join(REPORT_DIR, "plant_quality_summary.csv"), index=False, encoding="utf-8-sig")
        df_quar.to_csv(os.path.join(REPORT_DIR, "quarantine_anomaly_details.csv"), index=False, encoding="utf-8-sig")
        df_drift.to_csv(os.path.join(REPORT_DIR, "feature_drift_report.csv"), index=False, encoding="utf-8-sig")

        # 4. Plotly 4분할 운영 대시보드 생성
        fig = make_subplots(
            rows=2,
            cols=2,
            subplot_titles=(
                "1. 발전소별 Quality Gate 통과율 (%)",
                "2. 결함 유형별 이상 데이터 격리 건수",
                "3. 발전소×피처별 데이터 드리프트 PSI 점수 (임계치 0.25)",
                "4. 해남(PLT-HN-01) 최근 7일 발전량 & 효율(PR) 추이",
            ),
            vertical_spacing=0.14,
            horizontal_spacing=0.10,
        )

        # 차트 1: 발전소별 통과율
        fig.add_trace(
            go.Bar(
                x=df_plant["plant_id"],
                y=df_plant["pass_rate_pct"],
                text=df_plant["pass_rate_pct"].astype(str) + "%",
                textposition="outside",
                marker_color="#2563EB",
                name="통과율(%)",
            ),
            row=1,
            col=1,
        )

        # 차트 2: 결함 유형별 격리 건수
        defect_agg = df_quar.groupby(["defect_category", "severity"]).size().reset_index(name="cnt")
        colors_sev = ["#DC2626" if s == "P1" else "#F59E0B" for s in defect_agg["severity"]]
        fig.add_trace(
            go.Bar(
                x=defect_agg["cnt"],
                y=defect_agg["defect_category"],
                orientation="h",
                text=defect_agg["cnt"].astype(str) + "건 (" + defect_agg["severity"] + ")",
                textposition="auto",
                marker_color=colors_sev,
                name="격리 건수",
            ),
            row=1,
            col=2,
        )

        # 차트 3: 발전소별 주요 피처 PSI 점수
        plant_drift = df_drift[df_drift["plant_id"] != "ALL"]
        for feat in ["irradiance", "module_temp", "performance_ratio", "generation_kw"]:
            sub = plant_drift[plant_drift["feature_name"] == feat].sort_values("plant_id")
            fig.add_trace(
                go.Bar(
                    x=sub["plant_id"],
                    y=sub["psi_score"],
                    name=f"PSI ({feat})",
                ),
                row=2,
                col=1,
            )
        fig.add_hline(y=0.25, line_dash="dash", line_color="red", annotation_text="재학습 임계치(0.25)", row=2, col=1)

        # 차트 4: 시계열 추이 (PLT-HN-01 최근 7일)
        ts_df = pd.read_sql(
            """
            SELECT observed_at AT TIME ZONE 'Asia/Seoul' AS ts, generation_kw, irradiance
            FROM std_feature_mart
            WHERE plant_id = 'PLT-HN-01'
            ORDER BY observed_at DESC
            LIMIT 168;
            """,
            engine,
        ).sort_values("ts")

        fig.add_trace(
            go.Scatter(
                x=ts_df["ts"],
                y=ts_df["generation_kw"],
                mode="lines",
                name="발전량 (kW)",
                line=dict(color="#059669", width=2),
            ),
            row=2,
            col=2,
        )

        fig.update_yaxes(range=[90, 102], row=1, col=1)
        fig.update_layout(
            height=860,
            title_text=(
                f"<b>에너닷(Enerdot) 태양광 AI·MLOps 데이터 파이프라인 운영 리포트</b>"
                f"<br><sup>Run ID: {run_id} | 생성시각: {datetime.now(KST).strftime('%Y-%m-%d %H:%M:%S KST')}</sup>"
            ),
            template="plotly_white",
            barmode="group",
            legend=dict(orientation="h", yanchor="bottom", y=-0.12, xanchor="center", x=0.5),
        )

        dashboard_path = os.path.join(REPORT_DIR, "enerdot_pipeline_dashboard.html")
        fig.write_html(dashboard_path, include_plotlyjs="cdn")

        log_pipeline_end(
            engine,
            step_run_id,
            status="SUCCESS",
            total_records=len(df_plant),
            passed_records=len(df_plant),
            quarantined_records=0,
        )
        print(f"[Step 4 완료] 대시보드 HTML 및 CSV 3종 생성 완료 -> {REPORT_DIR}/")

    except Exception as e:
        log_pipeline_end(engine, step_run_id, status="FAILED", error_message=str(e))
        raise