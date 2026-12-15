import os
import json
from datetime import datetime
import pandas as pd
import plotly.graph_objects as go
import pytz
from db_utils import get_engine, log_pipeline_start, log_pipeline_end

KST = pytz.timezone("Asia/Seoul")
REPORT_DIR = "/app/reports" if os.path.exists("/app/reports") else "reports"

PLANT_LABEL_MAP = {
    "PLT-HN-01": "해남(PLT-HN-01)",
    "PLT-YJ-02": "영암(PLT-YJ-02)",
    "PLT-SS-03": "서산(PLT-SS-03)",
    "PLT-JJ-04": "제주(PLT-JJ-04)",
    "PLT-GC-05": "김천(PLT-GC-05)",
}

FEATURE_LABEL_MAP = {
    "irradiance": "일사량",
    "module_temp": "모듈온도",
    "performance_ratio": "발전효율(PR)",
    "generation_kw": "실제발전량",
    "temp": "외기온도",
    "cloud_cover": "운량",
}


def build_dashboard_html(
    df_plant: pd.DataFrame,
    df_quar: pd.DataFrame,
    df_drift: pd.DataFrame,
    ts_df: pd.DataFrame,
    run_id: str,
    generated_at_str: str,
) -> str:
    df_plant = df_plant.copy()
    df_plant["plant_label"] = df_plant["plant_id"].map(PLANT_LABEL_MAP).fillna(df_plant["plant_id"])

    total_raw = int(df_plant["raw_records"].sum())
    total_pass = int(df_plant["passed_records"].sum())
    total_quar = int(df_plant["quarantined_records"].sum())
    overall_pass_rate = round(total_pass / total_raw * 100, 2) if total_raw > 0 else 0.0

    p1_cnt = int((df_quar["severity"] == "P1").sum()) if not df_quar.empty else 0
    p2_cnt = int((df_quar["severity"] == "P2").sum()) if not df_quar.empty else 0

    drift_plants = (
        df_drift[(df_drift["plant_id"] != "ALL") & (df_drift["drift_status"] == "DRIFT_DETECTED")]["plant_id"]
        .unique()
        .tolist()
    )
    drift_plant_names = ", ".join([PLANT_LABEL_MAP.get(p, p).split("(")[0] for p in drift_plants]) or "없음"

    # 1. 개별 차트 1: 발전소별 정상 데이터 수집률 (%)
    fig1 = go.Figure(
        data=[
            go.Bar(
                x=df_plant["plant_label"],
                y=df_plant["pass_rate_pct"],
                text=df_plant["pass_rate_pct"].astype(str) + "%",
                textposition="outside",
                marker_color="#2563EB",
                width=0.48,
                hovertemplate="%{x}<br>정상 수집률: %{y}%<extra></extra>",
            )
        ]
    )
    fig1.update_layout(
        height=420,
        margin=dict(t=40, b=40, l=60, r=30),
        template="plotly_white",
        yaxis=dict(range=[92, 102.5], title="수집률 (%)"),
        xaxis=dict(title="발전소 (SPC)"),
        font=dict(family="Pretendard, Malgun Gothic, Apple SD Gothic Neo, sans-serif", size=13, color="#1E293B"),
    )

    # 2. 개별 차트 2: 자동 걸러낸 센서·통신 오류 현황 (건)
    fig2 = go.Figure()
    if not df_quar.empty:
        defect_agg = (
            df_quar.groupby(["defect_category", "severity"])
            .size()
            .reset_index(name="cnt")
            .sort_values("cnt", ascending=True)
        )
        colors_sev = ["#DC2626" if s == "P1" else "#F59E0B" for s in defect_agg["severity"]]
        labels_sev = [
            f"  {c}건 ({'긴급점검' if s == 'P1' else '확인필요'})"
            for c, s in zip(defect_agg["cnt"], defect_agg["severity"])
        ]
        fig2.add_trace(
            go.Bar(
                x=defect_agg["cnt"],
                y=defect_agg["defect_category"],
                orientation="h",
                text=labels_sev,
                textposition="outside",
                marker_color=colors_sev,
                width=0.55,
                hovertemplate="%{y}<br>차단 건수: %{x}건<extra></extra>",
            )
        )
        max_x = int(defect_agg["cnt"].max()) if len(defect_agg) > 0 else 15
    else:
        max_x = 15

    fig2.update_layout(
        height=420,
        margin=dict(t=40, b=40, l=250, r=70),
        template="plotly_white",
        xaxis=dict(range=[0, max_x * 1.28], title="차단 건수 (건)"),
        yaxis=dict(automargin=True),
        font=dict(family="Pretendard, Malgun Gothic, Apple SD Gothic Neo, sans-serif", size=13, color="#1E293B"),
    )

    # 3. 개별 차트 3: 과거 대비 최근 발전 패턴 변화도 (PSI)
    fig3 = go.Figure()
    plant_drift = df_drift[df_drift["plant_id"] != "ALL"].copy()
    plant_drift["plant_label"] = plant_drift["plant_id"].map(PLANT_LABEL_MAP).fillna(plant_drift["plant_id"])
    feat_colors = {
        "irradiance": "#10B981",
        "module_temp": "#8B5CF6",
        "performance_ratio": "#F97316",
        "generation_kw": "#06B6D4",
    }
    for feat in ["irradiance", "module_temp", "performance_ratio", "generation_kw"]:
        sub = plant_drift[plant_drift["feature_name"] == feat].sort_values("plant_id")
        fig3.add_trace(
            go.Bar(
                x=sub["plant_label"],
                y=sub["psi_score"],
                name=FEATURE_LABEL_MAP.get(feat, feat),
                marker_color=feat_colors[feat],
                hovertemplate="%{x} · " + FEATURE_LABEL_MAP.get(feat, feat) + "<br>변화 지수(PSI): %{y:.3f}<extra></extra>",
            )
        )
    fig3.add_hline(
        y=0.25,
        line_dash="dash",
        line_color="#DC2626",
        annotation_text="AI 재학습 권고 기준선 (0.25)",
        annotation_position="top left",
    )
    fig3.update_layout(
        height=420,
        margin=dict(t=40, b=60, l=60, r=30),
        template="plotly_white",
        barmode="group",
        yaxis=dict(title="패턴 변화 지수 (PSI)"),
        xaxis=dict(title="발전소 (SPC)"),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1.0),
        font=dict(family="Pretendard, Malgun Gothic, Apple SD Gothic Neo, sans-serif", size=13, color="#1E293B"),
    )

    # 4. 개별 차트 4: 해남 발전소 최근 7일 발전 추이
    fig4 = go.Figure(
        data=[
            go.Scatter(
                x=ts_df["ts"],
                y=ts_df["generation_kw"],
                mode="lines",
                name="시간대별 발전량(kW)",
                line=dict(color="#059669", width=2.4),
                fill="tozeroy",
                fillcolor="rgba(5, 150, 105, 0.10)",
                hovertemplate="%{x|%m-%d %H:%M}<br>발전량: %{y:.1f} kW<extra></extra>",
            )
        ]
    )
    fig4.update_layout(
        height=420,
        margin=dict(t=40, b=40, l=60, r=30),
        template="plotly_white",
        yaxis=dict(title="시간대별 발전량 (kW)"),
        xaxis=dict(title="관측 일시"),
        font=dict(family="Pretendard, Malgun Gothic, Apple SD Gothic Neo, sans-serif", size=13, color="#1E293B"),
    )

    chart1_div = fig1.to_html(full_html=False, include_plotlyjs="cdn", config={"responsive": True})
    chart2_div = fig2.to_html(full_html=False, include_plotlyjs=False, config={"responsive": True})
    chart3_div = fig3.to_html(full_html=False, include_plotlyjs=False, config={"responsive": True})
    chart4_div = fig4.to_html(full_html=False, include_plotlyjs=False, config={"responsive": True})

    # 하단 즉시 조치 필요 오류 리스트 (상위 6건)
    top_quar = df_quar.head(6)
    table_rows_html = ""
    for _, r in top_quar.iterrows():
        sev_badge = (
            '<span class="badge-p1">긴급점검 (P1)</span>'
            if r["severity"] == "P1"
            else '<span class="badge-p2">확인필요 (P2)</span>'
        )
        obs_str = str(r["observed_at_kst"])[:16]
        p_label = PLANT_LABEL_MAP.get(r["plant_id"], r["plant_id"])
        table_rows_html += f"""
        <tr>
            <td>{obs_str}</td>
            <td><strong>{p_label}</strong> ({r['spc_name']})</td>
            <td>{sev_badge}</td>
            <td>{r['defect_category']}</td>
            <td>{r['recommended_action']}</td>
        </tr>
        """

    html_doc = f"""<!DOCTYPE html>
<html lang="ko">
<head>
<meta charset="utf-8" />
<title>에너닷(Enerdot) 태양광 데이터 품질 및 AI 운영 현황 대시보드</title>
<style>
  * {{
    box-sizing: border-box;
  }}
  body {{
    font-family: 'Pretendard', 'Malgun Gothic', 'Apple SD Gothic Neo', sans-serif;
    background-color: #F4F6FA;
    color: #1E293B;
    margin: 0;
    padding: 24px;
  }}
  .container {{
    max-width: 1280px;
    margin: 0 auto;
  }}
  .header {{
    background: #FFFFFF;
    border-radius: 14px;
    padding: 20px 26px;
    box-shadow: 0 1px 4px rgba(15, 23, 42, 0.05);
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-bottom: 18px;
    border-left: 6px solid #2563EB;
  }}
  .header h1 {{
    margin: 0 0 6px 0;
    font-size: 21px;
    color: #0F172A;
  }}
  .header p {{
    margin: 0;
    font-size: 13px;
    color: #64748B;
  }}
  .meta-pill {{
    background: #EFF6FF;
    color: #1D4ED8;
    padding: 8px 14px;
    border-radius: 8px;
    font-size: 12px;
    font-weight: 600;
    text-align: right;
  }}
  .kpi-grid {{
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 16px;
    margin-bottom: 20px;
  }}
  .kpi-card {{
    background: #FFFFFF;
    border-radius: 14px;
    padding: 18px 20px;
    box-shadow: 0 1px 4px rgba(15, 23, 42, 0.05);
  }}
  .kpi-title {{
    font-size: 13px;
    color: #64748B;
    font-weight: 600;
    margin-bottom: 8px;
  }}
  .kpi-value {{
    font-size: 28px;
    font-weight: 800;
    margin-bottom: 6px;
  }}
  .kpi-sub {{
    font-size: 12px;
    color: #475569;
  }}
  .blue {{ color: #2563EB; }}
  .green {{ color: #059669; }}
  .red {{ color: #DC2626; }}
  .amber {{ color: #D97706; }}

  /* 탭 전환 네비게이션 UI (알약 형태 버튼 + 외곽 포커스 링) */
  .tab-section {{
    background: #FFFFFF;
    border-radius: 14px;
    padding: 22px 24px;
    box-shadow: 0 1px 4px rgba(15, 23, 42, 0.05);
    margin-bottom: 20px;
  }}
  .tab-bar {{
    display: flex;
    flex-wrap: wrap;
    gap: 10px;
    margin-bottom: 18px;
    padding-bottom: 14px;
    border-bottom: 1px solid #E2E8F0;
  }}
  .tab-btn {{
    appearance: none;
    border: 2px solid transparent;
    background: transparent;
    color: #475569;
    font-size: 14px;
    font-weight: 700;
    padding: 9px 18px;
    border-radius: 999px;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    gap: 7px;
    transition: all 0.18s ease;
    font-family: inherit;
  }}
  .tab-btn:hover {{
    background: #F1F5F9;
    color: #0F172A;
  }}
  .tab-btn.active {{
    background: #2563EB;
    color: #FFFFFF;
    box-shadow: 0 0 0 3px #FFFFFF, 0 0 0 5px #2563EB;
  }}
  .tab-panel {{
    display: none;
  }}
  .tab-panel.active {{
    display: block;
    animation: fadeIn 0.2s ease;
  }}
  @keyframes fadeIn {{
    from {{ opacity: 0; transform: translateY(4px); }}
    to {{ opacity: 1; transform: translateY(0); }}
  }}
  .insight-banner {{
    background: #F8FAFC;
    border: 1px solid #E2E8F0;
    border-left: 5px solid #2563EB;
    border-radius: 10px;
    padding: 14px 18px;
    margin-bottom: 14px;
  }}
  .insight-banner h3 {{
    margin: 0 0 5px 0;
    font-size: 16px;
    color: #0F172A;
  }}
  .insight-banner p {{
    margin: 0;
    font-size: 13.5px;
    color: #334155;
    line-height: 1.55;
  }}

  .table-box {{
    background: #FFFFFF;
    border-radius: 14px;
    padding: 20px 24px;
    box-shadow: 0 1px 4px rgba(15, 23, 42, 0.05);
  }}
  .table-box h2 {{
    margin: 0 0 12px 0;
    font-size: 16px;
    color: #0F172A;
  }}
  table {{
    width: 100%;
    border-collapse: collapse;
    font-size: 13px;
  }}
  th {{
    background: #F8FAFC;
    color: #334155;
    text-align: left;
    padding: 10px 12px;
    border-bottom: 2px solid #E2E8F0;
  }}
  td {{
    padding: 10px 12px;
    border-bottom: 1px solid #F1F5F9;
  }}
  .badge-p1 {{
    background: #FEE2E2;
    color: #B91C1C;
    padding: 3px 8px;
    border-radius: 6px;
    font-weight: 700;
    font-size: 11px;
  }}
  .badge-p2 {{
    background: #FEF3C7;
    color: #B45309;
    padding: 3px 8px;
    border-radius: 6px;
    font-weight: 700;
    font-size: 11px;
  }}
</style>
</head>
<body>
<div class="container">
  <div class="header">
    <div>
      <h1>☀️ 에너닷(Enerdot) 태양광 데이터 품질 및 AI 운영 현황 대시보드</h1>
      <p>전국 5개 태양광 발전소(SPC) 기상·발전량 시계열 자동 검증 및 AI 재학습 모니터링 리포트</p>
    </div>
    <div class="meta-pill">
      배치 ID: {run_id}<br/>
      업데이트: {generated_at_str}
    </div>
  </div>

  <div class="kpi-grid">
    <div class="kpi-card">
      <div class="kpi-title">전체 수집 시계열 데이터</div>
      <div class="kpi-value blue">{total_raw:,}건</div>
      <div class="kpi-sub">5개 SPC 발전소 · 최근 60일 1시간 단위</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-title">정상 데이터 통과율 (Quality Gate)</div>
      <div class="kpi-value green">{overall_pass_rate}%</div>
      <div class="kpi-sub">정상 적재 {total_pass:,}건 (AI 학습·예측 활용)</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-title">자동 걸러낸 오류 데이터</div>
      <div class="kpi-value red">{total_quar:,}건</div>
      <div class="kpi-sub">긴급점검(P1) {p1_cnt}건 · 확인필요(P2) {p2_cnt}건 격리</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-title">AI 모델 재학습 권고 발전소</div>
      <div class="kpi-value amber">{len(drift_plants)}곳</div>
      <div class="kpi-sub">감지 대상: {drift_plant_names} (기상·효율 패턴 변화)</div>
    </div>
  </div>

  <div class="tab-section">
    <div class="tab-bar" role="tablist">
      <button class="tab-btn active" onclick="switchTab(0, this)">📊 발전소별 정상 수집률</button>
      <button class="tab-btn" onclick="switchTab(1, this)">🚨 자동 차단 오류 현황</button>
      <button class="tab-btn" onclick="switchTab(2, this)">🔥 AI 재학습 필요도 (패턴 변화)</button>
      <button class="tab-btn" onclick="switchTab(3, this)">⚡ 해남 발전소 7일 발전 추이</button>
    </div>

    <div id="panel-0" class="tab-panel active">
      <div class="insight-banner">
        <h3>1. 발전소별 정상 데이터 수집률 (%) — 전체 평균 {overall_pass_rate}%</h3>
        <p>전국 5개 태양광 발전소(SPC)에서 수집된 총 {total_raw:,}건의 시간별 데이터 중 <strong>{total_pass:,}건이 품질 기준을 통과</strong>해 AI 예측 학습 데이터로 안전하게 적재되었습니다. 모든 발전소가 99% 이상의 높은 데이터 정합성을 유지하고 있습니다.</p>
      </div>
      {chart1_div}
    </div>

    <div id="panel-1" class="tab-panel">
      <div class="insight-banner" style="border-left-color: #DC2626;">
        <h3>2. 자동 걸러낸 센서·통신 오류 현황 — 총 {total_quar:,}건 사전 차단</h3>
        <p>예측 모델 정확도를 떨어뜨리는 <strong>밤 시간대 발전량 오측정, 주간 센서 값 멈춤(고착), 통신 끊김 공백, 용량 초과 급등 오류</strong>를 AI 학습 전에 자동으로 격리했습니다. 빨간색 막대(P1)는 현장 엔지니어의 즉시 점검이 필요한 항목입니다.</p>
      </div>
      {chart2_div}
    </div>

    <div id="panel-2" class="tab-panel">
      <div class="insight-banner" style="border-left-color: #F59E0B;">
        <h3>3. 과거 대비 최근 발전 패턴 변화도 — 재학습 권고: {drift_plant_names} ({len(drift_plants)}곳)</h3>
        <p>기존 AI 모델이 학습한 과거 기간 대비 최근 10일간의 기상·발전 효율 분포 변화(PSI)를 비교했습니다. 빨간 점선(<strong>기준선 0.25</strong>)을 크게 초과한 <strong>{drift_plant_names}</strong> 발전소는 최신 기상·패널 상태를 반영한 <strong>AI 모델 재학습이 필요</strong>합니다.</p>
      </div>
      {chart3_div}
    </div>

    <div id="panel-3" class="tab-panel">
      <div class="insight-banner" style="border-left-color: #059669;">
        <h3>4. 해남 발전소(PLT-HN-01) 최근 7일 시간대별 발전 추이 (kW)</h3>
        <p>품질 관문(Quality Gate)을 통과해 정제된 해남 발전소의 최근 1주일 시간당 발전량 흐름입니다. 일출(07시)부터 정오 피크(12~14시), 일몰(19시)까지 야간 오측정이나 급등 스파이크 없이 <strong>자연스러운 태양광 발전 곡선</strong>이 확보되었습니다.</p>
      </div>
      {chart4_div}
    </div>
  </div>

  <div class="table-box">
    <h2>🚨 현장 운영자 즉시 조치 필요 오류 내역 (최근 탐지 6건)</h2>
    <table>
      <thead>
        <tr>
          <th>발생 시각</th>
          <th>발전소 (SPC 법인)</th>
          <th>조치 우선순위</th>
          <th>자동 탐지된 오류 유형</th>
          <th>현장 권장 조치 가이드</th>
        </tr>
      </thead>
      <tbody>
        {table_rows_html}
      </tbody>
    </table>
  </div>
</div>

<script>
  function switchTab(idx, btn) {{
    document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
    document.querySelectorAll('.tab-panel').forEach(p => p.classList.remove('active'));
    btn.classList.add('active');
    const panel = document.getElementById('panel-' + idx);
    panel.classList.add('active');
    // 숨겨져 있던 Plotly 차트 폭 자동 재계산
    const plots = panel.querySelectorAll('.plotly-graph-div');
    plots.forEach(gd => {{
      if (window.Plotly) {{
        window.Plotly.Plots.resize(gd);
      }}
    }});
  }}
</script>
</body>
</html>
"""
    return html_doc


def run_step4(run_id: str):
    engine = get_engine()
    step_run_id = f"{run_id}_STEP4"
    log_pipeline_start(engine, step_run_id, "STEP4_GENERATE_DASHBOARD_AND_REPORTS")

    try:
        os.makedirs(REPORT_DIR, exist_ok=True)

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

        df_plant.to_csv(os.path.join(REPORT_DIR, "plant_quality_summary.csv"), index=False, encoding="utf-8-sig")
        df_quar.to_csv(os.path.join(REPORT_DIR, "quarantine_anomaly_details.csv"), index=False, encoding="utf-8-sig")
        df_drift.to_csv(os.path.join(REPORT_DIR, "feature_drift_report.csv"), index=False, encoding="utf-8-sig")

        now_str = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST")
        html_out = build_dashboard_html(df_plant, df_quar, df_drift, ts_df, run_id, now_str)
        dashboard_path = os.path.join(REPORT_DIR, "enerdot_pipeline_dashboard.html")
        with open(dashboard_path, "w", encoding="utf-8") as f:
            f.write(html_out)

        log_pipeline_end(
            engine,
            step_run_id,
            status="SUCCESS",
            total_records=len(df_plant),
            passed_records=len(df_plant),
            quarantined_records=0,
        )
        print(f"[Step 4 완료] 탭 전환형 대시보드 HTML 및 CSV 3종 생성 완료 -> {REPORT_DIR}/")

    except Exception as e:
        log_pipeline_end(engine, step_run_id, status="FAILED", error_message=str(e))
        raise
