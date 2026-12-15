import json
import os
from datetime import datetime
import pandas as pd
import pytz
from db_utils import get_engine, log_pipeline_start, log_pipeline_end

KST = pytz.timezone("Asia/Seoul")
REPORT_DIR = "/app/reports" if os.path.exists("/app/reports") else "reports"


def build_dashboard_html(run_id: str, engine) -> str:
    # 1. 발전소별 요약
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
        SELECT plant_id, COUNT(*) AS quarantined_records
        FROM quarantine_anomaly_log
        WHERE resolution_status = 'PENDING'
        GROUP BY plant_id
    )
    SELECT
        r.plant_id,
        r.spc_name,
        r.raw_records,
        COALESCE(p.passed_records, 0) AS passed_records,
        COALESCE(q.quarantined_records, 0) AS quarantined_records,
        ROUND(COALESCE(p.passed_records, 0) * 100.0 / NULLIF(r.raw_records, 0), 2) AS pass_rate_pct,
        COALESCE(p.avg_pr, 0) AS avg_performance_ratio
    FROM raw_cnt r
    LEFT JOIN pass_cnt p ON r.plant_id = p.plant_id
    LEFT JOIN quar_cnt q ON r.plant_id = q.plant_id
    ORDER BY r.plant_id;
    """
    df_plant = pd.read_sql(plant_summary_sql, engine)

    # 2. 격리 상세 내역 (PENDING 우선)
    quarantine_sql = """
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
    df_quar = pd.read_sql(quarantine_sql, engine)

    # 3. 드리프트 내역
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

    # 4. 해남(PLT-HN-01) 최근 7일 추이
    ts_df = pd.read_sql(
        """
        SELECT to_char(observed_at AT TIME ZONE 'Asia/Seoul', 'MM-DD HH24:MI') AS ts,
               generation_kw, irradiance
        FROM std_feature_mart
        WHERE plant_id = 'PLT-HN-01'
        ORDER BY observed_at DESC
        LIMIT 168;
        """,
        engine,
    ).iloc[::-1]

    # 5. 발전소 설정 마스터
    df_cfg = pd.read_sql(
        "SELECT plant_id, spc_name, capacity_kw, psi_threshold, spike_ratio_limit, is_active FROM plant_master_config ORDER BY plant_id;",
        engine,
    )

    total_raw = int(df_plant["raw_records"].sum()) if len(df_plant) else 0
    total_pass = int(df_plant["passed_records"].sum()) if len(df_plant) else 0
    pass_rate = round(total_pass * 100.0 / total_raw, 2) if total_raw > 0 else 0.0
    total_quar = len(df_quar)
    p1_cnt = int((df_quar["severity"] == "P1").sum()) if total_quar else 0
    p2_cnt = int((df_quar["severity"] == "P2").sum()) if total_quar else 0

    drift_plants = sorted(df_drift[(df_drift["plant_id"] != "ALL") & (df_drift["drift_status"] == "DRIFT_DETECTED")]["plant_id"].unique().tolist())
    drift_plant_names = []
    for pid in drift_plants:
        spc = df_plant[df_plant["plant_id"] == pid]["spc_name"].values
        drift_plant_names.append(spc[0][:2] if len(spc) else pid)

    defect_agg = df_quar.groupby(["defect_category", "severity"]).size().reset_index(name="cnt") if total_quar else pd.DataFrame(columns=["defect_category", "severity", "cnt"])

    plant_drift = df_drift[df_drift["plant_id"] != "ALL"]
    psi_irradiance = []
    psi_modtemp = []
    psi_pr = []
    psi_gen = []
    plant_ids = df_plant["plant_id"].tolist()
    plant_labels = [f"{r['spc_name'][:2]}({r['plant_id']})" for _, r in df_plant.iterrows()]

    for pid in plant_ids:
        sub = plant_drift[plant_drift["plant_id"] == pid]
        psi_irradiance.append(float(sub[sub["feature_name"] == "irradiance"]["psi_score"].values[0]) if len(sub[sub["feature_name"] == "irradiance"]) else 0)
        psi_modtemp.append(float(sub[sub["feature_name"] == "module_temp"]["psi_score"].values[0]) if len(sub[sub["feature_name"] == "module_temp"]) else 0)
        psi_pr.append(float(sub[sub["feature_name"] == "performance_ratio"]["psi_score"].values[0]) if len(sub[sub["feature_name"] == "performance_ratio"]) else 0)
        psi_gen.append(float(sub[sub["feature_name"] == "generation_kw"]["psi_score"].values[0]) if len(sub[sub["feature_name"] == "generation_kw"]) else 0)

    payload = {
        "plant_labels": plant_labels,
        "pass_rates": df_plant["pass_rate_pct"].astype(float).tolist(),
        "defect_labels": defect_agg["defect_category"].tolist(),
        "defect_counts": defect_agg["cnt"].astype(int).tolist(),
        "defect_severities": defect_agg["severity"].tolist(),
        "psi_irradiance": psi_irradiance,
        "psi_modtemp": psi_modtemp,
        "psi_pr": psi_pr,
        "psi_gen": psi_gen,
        "ts_labels": ts_df["ts"].tolist(),
        "ts_gen": ts_df["generation_kw"].astype(float).tolist(),
        "quarantine_rows": df_quar.to_dict(orient="records"),
        "plant_configs": df_cfg.to_dict(orient="records"),
    }

    now_str = datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST")

    html = f"""<!DOCTYPE html>
<html lang="ko">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>에너닷(Enerdot) 태양광 데이터 품질 및 AI 운영 현황 대시보드</title>
  <script src="https://cdn.plot.ly/plotly-2.32.0.min.js"></script>
  <style>
    :root {{
      --bg: #f4f7fb;
      --card: #ffffff;
      --text: #0f172a;
      --muted: #64748b;
      --primary: #2563eb;
      --primary-dark: #1d4ed8;
      --border: #e2e8f0;
      --danger: #dc2626;
      --warn: #d97706;
      --success: #059669;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      padding: 24px;
      font-family: -apple-system, BlinkMacSystemFont, "Pretendard", "Malgun Gothic", sans-serif;
      background: var(--bg);
      color: var(--text);
    }}
    .container {{ max-width: 1380px; margin: 0 auto; }}
    .header {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
      margin-bottom: 20px;
    }}
    .title-area h1 {{ margin: 0; font-size: 22px; font-weight: 800; }}
    .title-area p {{ margin: 4px 0 0; color: var(--muted); font-size: 13px; }}
    .header-actions {{ display: flex; align-items: center; gap: 10px; }}
    .batch-badge {{
      background: #eff6ff;
      border: 1px solid #bfdbfe;
      color: #1e40af;
      padding: 8px 14px;
      border-radius: 10px;
      font-size: 12px;
      line-height: 1.4;
      text-align: right;
    }}
    .btn-manage {{
      background: #0f172a;
      color: #ffffff;
      border: none;
      padding: 11px 16px;
      border-radius: 10px;
      font-size: 13px;
      font-weight: 700;
      cursor: pointer;
      display: flex;
      align-items: center;
      gap: 6px;
      box-shadow: 0 2px 6px rgba(15, 23, 42, 0.15);
      transition: background 0.15s;
    }}
    .btn-manage:hover {{ background: #1e293b; }}
    .kpi-grid {{
      display: grid;
      grid-template-columns: repeat(4, 1fr);
      gap: 16px;
      margin-bottom: 20px;
    }}
    .kpi-card {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 18px 20px;
      box-shadow: 0 1px 3px rgba(0,0,0,0.03);
    }}
    .kpi-label {{ font-size: 13px; color: var(--muted); font-weight: 600; }}
    .kpi-val {{ font-size: 30px; font-weight: 800; margin: 6px 0; }}
    .kpi-sub {{ font-size: 12px; color: var(--muted); }}
    .tabs {{ display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 16px; }}
    .tab-btn {{
      background: var(--card);
      border: 1px solid var(--border);
      padding: 9px 16px;
      border-radius: 999px;
      font-size: 13px;
      font-weight: 700;
      cursor: pointer;
      color: #334155;
    }}
    .tab-btn.active {{
      background: var(--primary);
      color: #fff;
      border-color: var(--primary);
    }}
    .panel {{
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 20px;
      margin-bottom: 20px;
    }}
    .info-banner {{
      background: #eff6ff;
      border-left: 4px solid var(--primary);
      padding: 12px 16px;
      border-radius: 8px;
      font-size: 13px;
      margin-bottom: 14px;
      line-height: 1.5;
    }}
    table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
    th, td {{ padding: 11px 12px; border-bottom: 1px solid var(--border); text-align: left; }}
    th {{ background: #f8fafc; color: #475569; font-weight: 700; }}
    .badge-p1 {{ background: #fee2e2; color: #b91c1c; padding: 3px 8px; border-radius: 999px; font-weight: 700; font-size: 11px; }}
    .badge-p2 {{ background: #fef3c7; color: #b45309; padding: 3px 8px; border-radius: 999px; font-weight: 700; font-size: 11px; }}

    /* 데이터 관리 설정 모달 (Admin Drawer / Modal) */
    .modal-backdrop {{
      display: none;
      position: fixed;
      inset: 0;
      background: rgba(15, 23, 42, 0.55);
      z-index: 1000;
      justify-content: center;
      align-items: center;
      padding: 20px;
    }}
    .modal-backdrop.open {{ display: flex; }}
    .modal-box {{
      background: #ffffff;
      width: 100%;
      max-width: 1120px;
      max-height: 90vh;
      border-radius: 16px;
      overflow: hidden;
      display: flex;
      flex-direction: column;
      box-shadow: 0 20px 45px rgba(0,0,0,0.25);
    }}
    .modal-header {{
      padding: 18px 24px;
      background: #0f172a;
      color: #fff;
      display: flex;
      justify-content: space-between;
      align-items: center;
    }}
    .modal-header h2 {{ margin: 0; font-size: 18px; }}
    .modal-close {{
      background: transparent;
      border: none;
      color: #cbd5e1;
      font-size: 22px;
      cursor: pointer;
    }}
    .modal-tabs {{
      display: flex;
      background: #f1f5f9;
      padding: 0 24px;
      border-bottom: 1px solid var(--border);
      gap: 16px;
    }}
    .m-tab {{
      padding: 12px 4px;
      font-size: 13px;
      font-weight: 700;
      border: none;
      background: transparent;
      cursor: pointer;
      color: #64748b;
      border-bottom: 3px solid transparent;
    }}
    .m-tab.active {{ color: var(--primary); border-bottom-color: var(--primary); }}
    .modal-body {{ padding: 20px 24px; overflow-y: auto; flex: 1; }}
    .btn-sm {{
      padding: 6px 10px;
      border-radius: 6px;
      border: none;
      font-size: 12px;
      font-weight: 700;
      cursor: pointer;
    }}
    .btn-approve {{ background: #dcfce7; color: #166534; }}
    .btn-approve:hover {{ background: #bbf7d0; }}
    .btn-delete {{ background: #fee2e2; color: #991b1b; }}
    .btn-delete:hover {{ background: #fecaca; }}
    .btn-primary {{ background: var(--primary); color: #fff; padding: 8px 14px; border-radius: 8px; border: none; font-weight: 700; cursor: pointer; }}
    input[type="number"], input[type="text"] {{
      padding: 5px 8px;
      border: 1px solid #cbd5e1;
      border-radius: 6px;
      font-size: 12px;
      width: 90px;
    }}
    .api-status {{
      font-size: 12px;
      padding: 8px 12px;
      border-radius: 8px;
      margin-bottom: 12px;
      background: #f0fdf4;
      color: #166534;
      border: 1px solid #bbf7d0;
    }}
  </style>
</head>
<body>
<div class="container">
  <div class="header">
    <div class="title-area">
      <h1>☀️ 에너닷(Enerdot) 태양광 데이터 품질 및 AI 운영 현황 대시보드</h1>
      <p>전국 5개 태양광 발전소(SPC) 기상·발전량 시계열 자동 검증 및 AI 재학습 모니터링 리포트</p>
    </div>
    <div class="header-actions">
      <div class="batch-badge">
        <strong>배치 ID:</strong> {run_id}<br/>
        <strong>업데이트:</strong> {now_str}
      </div>
      <button class="btn-manage" onclick="openAdminModal()">⚙️ 데이터 관리 설정</button>
    </div>
  </div>

  <div class="kpi-grid">
    <div class="kpi-card">
      <div class="kpi-label">전체 수집 시계열 데이터</div>
      <div class="kpi-val" style="color:#2563eb;">{total_raw:,}건</div>
      <div class="kpi-sub">5개 SPC 발전소 · 최근 60일 1시간 단위</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">정상 데이터 통과율 (Quality Gate)</div>
      <div class="kpi-val" style="color:#059669;">{pass_rate:.2f}%</div>
      <div class="kpi-sub">정상 적재 {total_pass:,}건 (AI 학습·예측 활용)</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">자동 걸러낸 오류 데이터 (미처리)</div>
      <div class="kpi-val" style="color:#dc2626;" id="kpi-quar-cnt">{total_quar}건</div>
      <div class="kpi-sub">긴급점검(P1) {p1_cnt}건 · 확인필요(P2) {p2_cnt}건 격리</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">AI 모델 재학습 권고 발전소</div>
      <div class="kpi-val" style="color:#d97706;">{len(drift_plants)}곳</div>
      <div class="kpi-sub">감지 대상: {", ".join(drift_plant_names) if drift_plant_names else "없음"} (기상·효율 패턴 변화)</div>
    </div>
  </div>

  <div class="tabs">
    <button class="tab-btn active" onclick="switchChart(0, this)">📊 발전소별 정상 수집률</button>
    <button class="tab-btn" onclick="switchChart(1, this)">🚨 자동 차단 오류 현황</button>
    <button class="tab-btn" onclick="switchChart(2, this)">🔥 AI 재학습 필요도 (패턴 변화)</button>
    <button class="tab-btn" onclick="switchChart(3, this)">⚡ 해남 발전소 7일 발전 추이</button>
  </div>

  <div class="panel">
    <div class="info-banner" id="chart-desc">
      <strong>1. 발전소별 정상 데이터 수집률 (%) — 전체 평균 {pass_rate:.2f}%</strong><br/>
      전국 5개 태양광 발전소(SPC)에서 수집된 총 {total_raw:,}건의 시간별 데이터 중 <strong>{total_pass:,}건</strong>이 품질 기준을 통과해 AI 예측 학습 데이터로 안전하게 적재되었습니다.
    </div>
    <div id="main-chart" style="height:400px;"></div>
  </div>

  <div class="panel">
    <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:12px;">
      <h3 style="margin:0; font-size:16px;">🚨 현장 운영자 즉시 조치 필요 오류 내역 (최근 탐지 6건)</h3>
      <button class="btn-sm btn-approve" onclick="openAdminModal()">전체 격리 데이터 수정/폐기 관리 →</button>
    </div>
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
      <tbody id="summary-quar-body"></tbody>
    </table>
  </div>
</div>

<!-- ⚙️ 데이터 관리 설정 모달 (PostgreSQL FastAPI 실시간 연동) -->
<div class="modal-backdrop" id="admin-modal">
  <div class="modal-box">
    <div class="modal-header">
      <h2>⚙️ 에너닷 데이터 거버넌스 & 운영 관리 콘솔 (PostgreSQL 실시간 연동)</h2>
      <button class="modal-close" onclick="closeAdminModal()">✕</button>
    </div>
    <div class="modal-tabs">
      <button class="m-tab active" onclick="switchModalTab(0, this)">1. 격리 데이터 보정(승인) 및 폐기(삭제)</button>
      <button class="m-tab" onclick="switchModalTab(1, this)">2. 발전소 용량 및 품질/드리프트 임계치 설정</button>
      <button class="m-tab" onclick="switchModalTab(2, this)">3. 운영자 변경 감사 이력 (Audit Log)</button>
    </div>
    <div class="modal-body">
      <div class="api-status" id="api-banner">
        🔌 API 서버 연결 상태 확인 중... (<code>http://localhost:8000</code>)
      </div>

      <!-- 탭 0: 격리 데이터 보정/삭제 -->
      <div id="m-panel-0">
        <p style="font-size:13px; color:#475569; margin-top:0;">
          Quality Gate에서 차단된 이상 데이터를 <strong>보정 후 마트(std_feature_mart)로 복구 승인</strong>하거나, 센서 노이즈인 경우 <strong>영구 폐기(삭제)</strong>합니다. 모든 처리는 감사 로그에 기록됩니다.
        </p>
        <table>
          <thead>
            <tr>
              <th>발생시각</th>
              <th>발전소</th>
              <th>오류유형</th>
              <th>원본 스냅샷 (일사량 / 발전량)</th>
              <th>보정 일사량(W/m²)</th>
              <th>보정 발전량(kW)</th>
              <th>처리 액션</th>
            </tr>
          </thead>
          <tbody id="admin-quar-body"></tbody>
        </table>
      </div>

      <!-- 탭 1: 발전소 임계치 설정 -->
      <div id="m-panel-1" style="display:none;">
        <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:12px;">
          <p style="font-size:13px; color:#475569; margin:0;">
            발전소별 정격용량, 스파이크 허용 배수, AI 드리프트 경보 임계치(PSI)를 수정하고 파이프라인을 재실행합니다.
          </p>
          <button class="btn-primary" onclick="triggerPipelineRerun()">🔄 변경 설정으로 파이프라인 즉시 재실행</button>
        </div>
        <table>
          <thead>
            <tr>
              <th>발전소 ID</th>
              <th>SPC 법인명</th>
              <th>정격용량 (kW)</th>
              <th>드리프트 임계치 (PSI)</th>
              <th>스파이크 허용비율</th>
              <th>저장</th>
            </tr>
          </thead>
          <tbody id="admin-cfg-body"></tbody>
        </table>
      </div>

      <!-- 탭 2: 감사 로그 -->
      <div id="m-panel-2" style="display:none;">
        <p style="font-size:13px; color:#475569; margin-top:0;">
          운영자가 웹 콘솔에서 수행한 데이터 보정 승인, 폐기, 임계치 변경 이력이 PostgreSQL <code>data_governance_audit_log</code> 테이블에 영구 기록됩니다.
        </p>
        <table>
          <thead>
            <tr>
              <th>처리 시각</th>
              <th>작업 유형</th>
              <th>대상 발전소</th>
              <th>관측 시각</th>
              <th>처리 사유 및 내역</th>
            </tr>
          </thead>
          <tbody id="admin-audit-body"></tbody>
        </table>
      </div>
    </div>
  </div>
</div>

<script>
  const DATA = {json.dumps(payload, ensure_ascii=False)};
  const API_BASE = "http://localhost:8000";

  const DESCS = [
    "<strong>1. 발전소별 정상 데이터 수집률 (%)</strong><br/>전국 5개 태양광 발전소(SPC)에서 수집된 시간별 데이터 중 품질 기준을 통과해 AI 예측 학습 데이터로 안전하게 적재된 비율입니다.",
    "<strong>2. 결함 유형별 자동 차단 오류 건수</strong><br/>SQL 윈도우 함수(LAG)와 물리 규칙 검증을 통해 격리소(quarantine_anomaly_log)로 분리된 이상 데이터 유형별 분포입니다.",
    "<strong>3. 발전소×피처별 데이터 드리프트 PSI 점수 (빨간 점선: 재학습 임계치)</strong><br/>과거 학습 구간(BASELINE) 대비 최근 추론 구간(CURRENT)의 분포 변화량입니다. 임계치 초과 시 모델 재학습이 권고됩니다.",
    "<strong>4. 해남(PLT-HN-01) 최근 7일 발전량 추이</strong><br/>야간 오측정 스파이크가 Quality Gate에서 제거된 후 정제된 주간 태양광 발전 곡선입니다."
  ];

  function renderChart(idx) {{
    document.getElementById("chart-desc").innerHTML = DESCS[idx];
    const layout = {{
      margin: {{ t: 25, r: 25, b: 50, l: 55 }},
      paper_bgcolor: "#ffffff",
      plot_bgcolor: "#ffffff",
      font: {{ family: "Pretendard, Malgun Gothic, sans-serif" }}
    }};

    if (idx === 0) {{
      Plotly.newPlot("main-chart", [{{
        x: DATA.plant_labels,
        y: DATA.pass_rates,
        type: "bar",
        text: DATA.pass_rates.map(v => v + "%"),
        textposition: "outside",
        marker: {{ color: "#2563eb" }}
      }}], {{ ...layout, yaxis: {{ range: [90, 102], title: "수집률 (%)" }}, xaxis: {{ title: "발전소 (SPC)" }} }});
    }} else if (idx === 1) {{
      const colors = DATA.defect_severities.map(s => s === "P1" ? "#dc2626" : "#f59e0b");
      Plotly.newPlot("main-chart", [{{
        x: DATA.defect_counts,
        y: DATA.defect_labels,
        type: "bar",
        orientation: "h",
        text: DATA.defect_counts.map((c, i) => c + "건 (" + DATA.defect_severities[i] + ")"),
        textposition: "auto",
        marker: {{ color: colors }}
      }}], {{ ...layout, margin: {{ ...layout.margin, l: 230 }}, xaxis: {{ title: "격리 건수" }} }});
    }} else if (idx === 2) {{
      Plotly.newPlot("main-chart", [
        {{ x: DATA.plant_labels, y: DATA.psi_irradiance, name: "일사량 PSI", type: "bar" }},
        {{ x: DATA.plant_labels, y: DATA.psi_modtemp, name: "모듈온도 PSI", type: "bar" }},
        {{ x: DATA.plant_labels, y: DATA.psi_pr, name: "발전효율(PR) PSI", type: "bar" }},
        {{ x: DATA.plant_labels, y: DATA.psi_gen, name: "발전량 PSI", type: "bar" }}
      ], {{
        ...layout,
        barmode: "group",
        yaxis: {{ title: "PSI 점수" }},
        shapes: [{{ type: "line", x0: -0.5, x1: 4.5, y0: 0.25, y1: 0.25, line: {{ color: "red", width: 2, dash: "dash" }} }}]
      }});
    }} else {{
      Plotly.newPlot("main-chart", [{{
        x: DATA.ts_labels,
        y: DATA.ts_gen,
        type: "scatter",
        mode: "lines",
        line: {{ color: "#059669", width: 2 }},
        name: "발전량 (kW)"
      }}], {{ ...layout, yaxis: {{ title: "발전량 (kW)" }} }});
    }}
  }}

  function switchChart(idx, btn) {{
    document.querySelectorAll(".tab-btn").forEach(b => b.classList.remove("active"));
    btn.classList.add("active");
    renderChart(idx);
  }}

  function renderSummaryTable() {{
    const tbody = document.getElementById("summary-quar-body");
    const top6 = DATA.quarantine_rows.slice(0, 6);
    tbody.innerHTML = top6.map(r => `
      <tr>
        <td>${{r.observed_at_kst}}</td>
        <td><strong>${{r.plant_id}}</strong> (${{r.spc_name}})</td>
        <td><span class="${{r.severity === 'P1' ? 'badge-p1' : 'badge-p2'}}">${{r.severity === 'P1' ? '긴급점검 (P1)' : '확인필요 (P2)'}}</span></td>
        <td>${{r.defect_category}}</td>
        <td>${{r.recommended_action}}</td>
      </tr>
    `).join("");
  }}

  async function openAdminModal() {{
    document.getElementById("admin-modal").classList.add("open");
    await checkApiHealth();
    await loadQuarantineList();
    await loadPlantConfigs();
    await loadAuditLogs();
  }}

  function closeAdminModal() {{
    document.getElementById("admin-modal").classList.remove("open");
  }}

  function switchModalTab(idx, btn) {{
    document.querySelectorAll(".m-tab").forEach(b => b.classList.remove("active"));
    btn.classList.add("active");
    [0, 1, 2].forEach(i => {{
      document.getElementById("m-panel-" + i).style.display = (i === idx) ? "block" : "none";
    }});
  }}

  async function checkApiHealth() {{
    const banner = document.getElementById("api-banner");
    try {{
      const res = await fetch(API_BASE + "/api/health");
      if (res.ok) {{
        banner.style.background = "#f0fdf4";
        banner.style.color = "#166534";
        banner.innerHTML = "✅ <strong>PostgreSQL + FastAPI 백엔드 서버 실시간 연결됨</strong> (수정·삭제 실행 시 실제 DB 테이블에 즉시 반영됩니다)";
      }} else {{ throw new Error(); }}
    }} catch (e) {{
      banner.style.background = "#fef2f2";
      banner.style.color = "#991b1b";
      banner.innerHTML = "⚠️ <strong>FastAPI 서버(localhost:8000)에 연결할 수 없습니다.</strong> 터미널에서 <code>docker compose up -d</code>가 실행 중인지 확인해 주세요.";
    }}
  }}

  async function loadQuarantineList() {{
    let rows = DATA.quarantine_rows;
    try {{
      const res = await fetch(API_BASE + "/api/quarantine");
      if (res.ok) rows = await res.json();
    }} catch (e) {{}}

    document.getElementById("kpi-quar-cnt").innerText = rows.length + "건";
    const tbody = document.getElementById("admin-quar-body");
    if (rows.length === 0) {{
      tbody.innerHTML = `<tr><td colspan="7" style="text-align:center; color:#64748b;">현재 미처리된 격리 데이터가 없습니다.</td></tr>`;
      return;
    }}
    tbody.innerHTML = rows.map(r => {{
      let snap = {{}};
      try {{ snap = typeof r.raw_snapshot === "string" ? JSON.parse(r.raw_snapshot) : r.raw_snapshot; }} catch(e) {{}}
      const defIrr = (snap.irradiance !== null && snap.irradiance !== undefined && snap.irradiance >= 0) ? snap.irradiance : 0;
      const defGen = (snap.generation_kw !== null && snap.generation_kw !== undefined && snap.generation_kw >= 0) ? snap.generation_kw : 0;
      return `
        <tr>
          <td>${{r.observed_at_kst}}</td>
          <td><strong>${{r.plant_id}}</strong></td>
          <td><span class="${{r.severity === 'P1' ? 'badge-p1' : 'badge-p2'}}">${{r.severity}}</span> ${{r.defect_category}}</td>
          <td style="font-size:12px; color:#64748b;">일사: ${{snap.irradiance ?? 'NULL'}} / 발전: ${{snap.generation_kw ?? 'NULL'}}</td>
          <td><input type="number" step="0.1" id="irr-${{r.quarantine_id}}" value="${{defIrr}}" /></td>
          <td><input type="number" step="0.1" id="gen-${{r.quarantine_id}}" value="${{defGen}}" /></td>
          <td>
            <button class="btn-sm btn-approve" onclick="approveRow(${{r.quarantine_id}})">보정 승인</button>
            <button class="btn-sm btn-delete" onclick="discardRow(${{r.quarantine_id}})">폐기(삭제)</button>
          </td>
        </tr>
      `;
    }}).join("");
  }}

  async function approveRow(qid) {{
    const irr = parseFloat(document.getElementById("irr-" + qid).value || "0");
    const gen = parseFloat(document.getElementById("gen-" + qid).value || "0");
    const note = prompt("데이터 보정 승인 사유를 입력하세요:", "현장 계측기 대조 후 정상값 보정 승인");
    if (!note) return;

    const res = await fetch(`${{API_BASE}}/api/quarantine/${{qid}}/approve`, {{
      method: "POST",
      headers: {{ "Content-Type": "application/json" }},
      body: JSON.stringify({{ irradiance: irr, generation_kw: gen, operator_note: note }})
    }});
    if (res.ok) {{
      alert("✅ 보정된 값이 std_feature_mart에 반영되고 감사 로그에 기록되었습니다.");
      await loadQuarantineList();
      await loadAuditLogs();
    }} else {{
      alert("❌ 처리 중 오류가 발생했습니다.");
    }}
  }}

  async function discardRow(qid) {{
    const note = prompt("데이터 영구 폐기(삭제) 사유를 입력하세요:", "센서 통신 노이즈로 인한 복구 불가 데이터 폐기");
    if (!note) return;

    const res = await fetch(`${{API_BASE}}/api/quarantine/${{qid}}`, {{
      method: "DELETE",
      headers: {{ "Content-Type": "application/json" }},
      body: JSON.stringify({{ operator_note: note }})
    }});
    if (res.ok) {{
      alert("🗑️ 격리 데이터가 폐기 처리되고 감사 로그에 기록되었습니다.");
      await loadQuarantineList();
      await loadAuditLogs();
    }} else {{
      alert("❌ 삭제 처리 중 오류가 발생했습니다.");
    }}
  }}

  async function loadPlantConfigs() {{
    let cfgs = DATA.plant_configs;
    try {{
      const res = await fetch(API_BASE + "/api/plants");
      if (res.ok) cfgs = await res.json();
    }} catch (e) {{}}

    const tbody = document.getElementById("admin-cfg-body");
    tbody.innerHTML = cfgs.map(c => `
      <tr>
        <td><strong>${{c.plant_id}}</strong></td>
        <td>${{c.spc_name}}</td>
        <td><input type="number" step="10" id="cap-${{c.plant_id}}" value="${{c.capacity_kw}}" /></td>
        <td><input type="number" step="0.01" id="psi-${{c.plant_id}}" value="${{c.psi_threshold}}" /></td>
        <td><input type="number" step="0.05" id="spk-${{c.plant_id}}" value="${{c.spike_ratio_limit}}" /></td>
        <td><button class="btn-sm btn-approve" onclick="savePlantConfig('${{c.plant_id}}')">설정 저장</button></td>
      </tr>
    `).join("");
  }}

  async function savePlantConfig(pid) {{
    const cap = parseFloat(document.getElementById("cap-" + pid).value);
    const psi = parseFloat(document.getElementById("psi-" + pid).value);
    const spk = parseFloat(document.getElementById("spk-" + pid).value);

    const res = await fetch(`${{API_BASE}}/api/plants/${{pid}}`, {{
      method: "PUT",
      headers: {{ "Content-Type": "application/json" }},
      body: JSON.stringify({{ capacity_kw: cap, psi_threshold: psi, spike_ratio_limit: spk }})
    }});
    if (res.ok) {{
      alert(`✅ ${{pid}} 발전소 운영 기준이 PostgreSQL DB에 저장되었습니다.`);
      await loadAuditLogs();
    }} else {{
      alert("❌ 설정 저장 실패");
    }}
  }}

  async function triggerPipelineRerun() {{
    if (!confirm("변경된 발전소 용량 및 임계치 설정으로 전체 ETL·드리프트 파이프라인을 다시 실행할까요?")) return;
    const res = await fetch(API_BASE + "/api/pipeline/rerun", {{ method: "POST" }});
    if (res.ok) {{
      alert("🚀 파이프라인 재실행이 완료되었습니다! 페이지를 새로고침하면 최신 지표가 반영됩니다.");
      location.reload();
    }} else {{
      alert("❌ 파이프라인 재실행 실패");
    }}
  }}

  async function loadAuditLogs() {{
    try {{
      const res = await fetch(API_BASE + "/api/audit-logs");
      if (!res.ok) return;
      const logs = await res.json();
      const tbody = document.getElementById("admin-audit-body");
      if (logs.length === 0) {{
        tbody.innerHTML = `<tr><td colspan="5" style="text-align:center; color:#64748b;">아직 기록된 운영자 변경 이력이 없습니다.</td></tr>`;
        return;
      }}
      tbody.innerHTML = logs.map(l => `
        <tr>
          <td>${{l.created_at_kst}}</td>
          <td><strong>${{l.action_type}}</strong></td>
          <td>${{l.plant_id}}</td>
          <td>${{l.observed_at_kst || '-'}}</td>
          <td>${{l.operator_note}}</td>
        </tr>
      `).join("");
    }} catch (e) {{}}
  }}

  renderChart(0);
  renderSummaryTable();
</script>
</body>
</html>
"""
    return html


def run_step4(run_id: str):
    engine = get_engine()
    step_run_id = f"{run_id}_STEP4"
    log_pipeline_start(engine, step_run_id, "STEP4_GENERATE_DASHBOARD_AND_REPORTS")

    try:
        os.makedirs(REPORT_DIR, exist_ok=True)

        df_plant = pd.read_sql("SELECT * FROM plant_master_config ORDER BY plant_id;", engine)
        df_quar = pd.read_sql("SELECT * FROM quarantine_anomaly_log ORDER BY detected_at DESC;", engine)
        df_drift = pd.read_sql("SELECT * FROM data_drift_log WHERE run_id = %(run_id)s ORDER BY psi_score DESC;", engine, params={"run_id": run_id})

        df_plant.to_csv(os.path.join(REPORT_DIR, "plant_quality_summary.csv"), index=False, encoding="utf-8-sig")
        df_quar.to_csv(os.path.join(REPORT_DIR, "quarantine_anomaly_details.csv"), index=False, encoding="utf-8-sig")
        df_drift.to_csv(os.path.join(REPORT_DIR, "feature_drift_report.csv"), index=False, encoding="utf-8-sig")

        html_content = build_dashboard_html(run_id, engine)
        dashboard_path = os.path.join(REPORT_DIR, "enerdot_pipeline_dashboard.html")
        with open(dashboard_path, "w", encoding="utf-8") as f:
            f.write(html_content)

        log_pipeline_end(
            engine,
            step_run_id,
            status="SUCCESS",
            total_records=len(df_plant),
            passed_records=len(df_plant),
            quarantined_records=0,
        )
        print(f"[Step 4 완료] 관리 콘솔 연동형 HTML 대시보드 및 CSV 3종 생성 완료 -> {REPORT_DIR}/")

    except Exception as e:
        log_pipeline_end(engine, step_run_id, status="FAILED", error_message=str(e))
        raise
