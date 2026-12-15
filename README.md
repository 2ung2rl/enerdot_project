# ☀️ 태양광 AI·MLOps 시계열 데이터 파이프라인 & 데이터 거버넌스 관리 시스템

> **에너닷(Enerdot) 데이터 엔지니어(AI·MLOps 데이터 파이프라인) 포지션 맞춤형 포트폴리오**  
> 기상·태양광 발전 시계열 데이터의 수집(ETL), SQL 윈도우 함수 기반 품질 관문(Quality Gate), 이상 데이터 격리(Quarantine), **FastAPI 기반 운영자 데이터 보정 승인/폐기 및 임계치 관리 콘솔**, MLOps 데이터 드리프트(PSI / KS-Test) 탐지까지 단일 `docker compose` 명령으로 재현 가능한 풀스택 데이터 엔지니어링 파이프라인입니다.

---

## 1. 시스템 아키텍처 (Closed-Loop DataOps Architecture)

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
   └──► [QUARANTINE: 40건]      ──► [quarantine_anomaly_log] (P1/P2 심각도, JSONB 스냅샷)
                                          │
                    ┌─────────────────────┴─────────────────────┐
                    ▼ (Human-in-the-Loop: FastAPI Admin 콘솔)    ▼
          [보정 후 승인 (Approve)]                    [오측정 폐기 (Discard)]
          - 정상값 보정 후 std_feature_mart 이관       - 노이즈 데이터 영구 격리 폐기
          - data_governance_audit_log 감사 추적        - data_governance_audit_log 감사 추적
   │
   ▼
[MLOps 데이터 드리프트 감시 (Step 3: Drift Monitor)]
   │  - 학습 기준(BASELINE) vs 최근 추론(CURRENT) 분포 비교 (PSI & KS-Test)
   │  - 발전소별 동적 임계치(plant_master_config) 초과 피처 탐지 ──► [data_drift_log]
   ▼
[운영 시각화 대시보드 & 실시간 관리 콘솔 (Step 4 + FastAPI :8000)]
      - 대시보드 우측 상단 [⚙️ 데이터 관리 설정]에서 실제 PostgreSQL 데이터 수정/삭제/재실행 지원
```

---

## 2. 데이터베이스 모델 설계 (PostgreSQL 7개 테이블)

| 계층 (Layer) | 테이블명 | 주요 역할 및 설계 포인트 |
| :--- | :--- | :--- |
| **Config Master** | `plant_master_config` | 발전소별 정격용량(`capacity_kw`), 스파이크 허용배수, 드리프트 임계치(`psi_threshold`) 동적 관리 |
| **Raw Layer** | `raw_weather_solar` | SPC별 기상·발전 원천 시계열 적재 (`(plant_id, observed_at)` 복합 유니크 제약) |
| **Curated Mart** | `std_feature_mart` | Quality Gate 통과 및 운영자 보정 승인 데이터, 파생피처(`performance_ratio`, `irradiance_ma3h`, `generation_lag1h`) 저장 |
| **Governance** | `quarantine_anomaly_log` | 차단된 이상 레코드 격리 (`JSONB` 원본 스냅샷, 심각도 `P1~P2`, 처리 상태 `PENDING/APPROVED/DISCARDED`) |
| **Audit Trail** | `data_governance_audit_log` | 운영자의 데이터 보정 승인, 폐기, 임계치 변경 전/후(`before_payload`, `after_payload`) 영구 감사 로그 |
| **MLOps Monitor** | `data_drift_log` | `BASELINE` 대비 `CURRENT` 피처별 `PSI`, `KS-Test` 통계량 및 모델 재학습 권고 기록 |
| **Batch Log** | `pipeline_run_log` | 단계별 실행 시간(`duration_sec`), 처리 건수, 통과율(`pass_rate_pct`), 장애 상태 기록 |

---

## 3. 빠른 실행 및 데이터 관리 콘솔 사용법 (Quick Start)

```bash
# 1. 저장소 클론 및 디렉토리 이동
git clone https://github.com/2ung2rl/enerdot_project.git
cd enerdot_project

# 2. PostgreSQL DB + ETL 파이프라인 + FastAPI 관리 서버 빌드·실행
docker compose up --build -d

# 3. 웹 브라우저에서 대시보드 및 실시간 데이터 관리 콘솔 접속
# -> http://localhost:8000 (우측 상단 [⚙️ 데이터 관리 설정] 버튼 클릭)
```

---

## 4. 기술 스택 (Tech Stack)

* **Backend & API**: Python 3.11, FastAPI, Uvicorn, Pydantic
* **Data Analytics**: Pandas, NumPy, SciPy (KS-Test, PSI)
* **Database & SQL**: PostgreSQL 16 (`TIMESTAMPTZ`, `JSONB`, Window Functions `LAG`, `ON CONFLICT` Upsert, `FOR UPDATE` Transaction), SQLAlchemy
* **Frontend & Visualization**: Plotly, Vanilla JS (REST API 연동 모달 콘솔)
* **Infrastructure**: Docker, Docker Compose

---

## 5. 실행화면
<img width="1284" height="1270" alt="스크린샷 2026-12-15 230452" src="https://github.com/user-attachments/assets/01e3a2ae-d1b1-4195-b611-4617cdcc8b2e" />

<img width="1298" height="1270" alt="스크린샷 2026-12-15 230505" src="https://github.com/user-attachments/assets/750a8a60-eb2b-4f30-ae60-2fa60456f486" />

- 데이터 관리 설정
<img width="1008" height="1147" alt="스크린샷 2026-12-15 230512" src="https://github.com/user-attachments/assets/20e63115-d37f-4bef-8574-88ec005c7f61" />

- 삭제 데이터
<img width="1009" height="282" alt="스크린샷 2026-12-15 230534" src="https://github.com/user-attachments/assets/a48d48f0-5873-40f1-9634-47e829e2f6f3" />


