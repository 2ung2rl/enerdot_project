from datetime import datetime
import pytz
from db_utils import get_engine, init_schema
from step1_ingest_etl import run_step1
from step2_quality_gate import run_step2
from step3_drift_monitor import run_step3
from step4_generate_report import run_step4

KST = pytz.timezone("Asia/Seoul")


def main():
    run_id = datetime.now(KST).strftime("RUN_%Y%m%d_%H%M%S")
    print("=" * 72)
    print(f" 에너닷(Enerdot) 태양광 AI·MLOps 데이터 파이프라인 시작 | {run_id}")
    print("=" * 72)

    # DB 테이블 자동 초기화
    engine = get_engine()
    init_schema(engine)

    raw_cnt = run_step1(run_id)
    passed_cnt, quarantined_cnt = run_step2(run_id)
    drift_cnt = run_step3(run_id)
    run_step4(run_id)

    print("=" * 72)
    print(" 전체 파이프라인 정상 완료 요약")
    print(f" - 원천 적재 건수     : {raw_cnt:,} 건")
    print(f" - 피처 마트 통과 건수 : {passed_cnt:,} 건 ({passed_cnt/raw_cnt*100:.2f}%)")
    print(f" - 품질 관문 격리 건수 : {quarantined_cnt:,} 건")
    print(f" - 드리프트 경보 건수  : {drift_cnt:,} 건 (재학습 권고 대상)")
    print(" - 산출물 저장 위치    : ./reports/enerdot_pipeline_dashboard.html 외 CSV 3종")
    print("=" * 72)


if __name__ == "__main__":
    main()