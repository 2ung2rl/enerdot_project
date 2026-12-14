# ☀️ 태양광 AI·MLOps 시계열 데이터 파이프라인 & 품질·드리프트 감시 시스템

> **에너닷(Enerdot) 데이터 엔지니어(AI·MLOps 데이터 파이프라인) 포지션 맞춤형 포트폴리오**  
> 기상·태양광 발전 시계열 데이터의 수집(ETL)부터 SQL 윈도우 함수 기반 품질 관문(Quality Gate), 이상 데이터 격리(Quarantine), MLOps 데이터 드리프트(PSI / KS-Test) 탐지 및 운영 리포트 자동화까지 단일 `docker compose` 명령으로 재현 가능한 데이터 엔지니어링 파이프라인입니다.

---

## 1. 프로젝트 아키텍처 (System Architecture)

```text
[기상·태양광 시계열 수집 (Step 1)]
   │  - 5개 SPC 태양광 발전소, 60일 1시간 단위 시계열 (7,194건)
   │  - ON CONFLICT (plant_id, observed_at) 기반 멱등성(Idempotency) Upsert 적재
   ▼
[PostgreSQL 16 DW: raw_weather_solar]
   │
   ▼
[시계열 품질 관문 & 표준화 (Step 2: Quality Gate)]
   ├──► [PASS: 7,154건 (99.44%)] ──► [std_feature_mart] (파생피처 PR, 3h 이동평균, Lag 생성)
   └──► [QUARANTINE: 40건]      ──► [quarantine_anomaly_log] (P1/P2 심각도, JSONB 스냅샷, 조치 가이드)
   │
   ▼
[MLOps 데이터 드리프트 감시 (Step 3: Drift Monitor)]
   │  - 학습 기준(BASELINE) vs 최근 추론(CURRENT) 분포 비교 (PSI & KS-Test)
   │  - 임계치(PSI >= 0.25) 초과 피처 15건 탐지 ──► [data_drift_log] (재학습 트리거 권고)
   ▼
[운영 시각화 대시보드 & 감사 리포트 (Step 4)]
      - HTML 인터랙티브 대시보드 (enerdot_pipeline_dashboard.html)
      - CSV 운영 리포트 3종 & 배치 감사 로그 (pipeline_run_log)