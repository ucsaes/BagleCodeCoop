import os
import json
import pandas as pd
from pymongo import MongoClient
from boto3 import client ## aws s3 클라이언트를 컨트롤하는 라이브러리
from io import BytesIO
from datetime import datetime

# 1. 설정 정보
MONGO_URI = "mongodb://de-mongo:27017"
DB_NAME = "delivery_db"

MINIO_CONFIG = {
    "endpoint_url": "http://minio:9000", ## MinIO 서버 주소
    "access_key": "minioadmin",
    "secret_key": "minioadmin",
    "bucket_name": "raw"
}

# 증분 수집 상태 저장 파일
STATE_FILE = "last_run.json"

# 2. 클라이언트 초기화
mongo_client = MongoClient(MONGO_URI)
db = mongo_client[DB_NAME] ## 저번에 했던 거와 동일

s3_client = client(
    "s3",
    endpoint_url=MINIO_CONFIG["endpoint_url"],
    aws_access_key_id=MINIO_CONFIG["access_key"],
    aws_secret_access_key=MINIO_CONFIG["secret_key"]
)

# 3. 도움 함수들
def ensure_bucket():
    """MinIO에 버킷이 없으면 생성"""
    try:
        buckets = [b['Name'] for b in s3_client.list_buckets()['Buckets']] ## list_buckets()는 'Buckets'라는 키를 포함한 딕셔너리를 반환
        if MINIO_CONFIG["bucket_name"] not in buckets:
            s3_client.create_bucket(Bucket=MINIO_CONFIG["bucket_name"])
            print(f"Bucket '{MINIO_CONFIG['bucket_name']}' 생성 완료.")
    except Exception as e:
        print(f"MinIO 연결 확인 필요: {e}")
        exit(1)

def load_state():
    """지난번 수집 시점을 파일에서 로드"""
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, 'r') as f:
            return json.load(f)
    # 초기 실행 시 아주 오래된 날짜로 설정
    return {"orders": "1900-01-01 00:00:00", "app_events": "1900-01-01 00:00:00"}

def save_state(state):
    """수집 완료 후 마지막 시점을 파일에 저장"""
    with open(STATE_FILE, 'w') as f:
        json.dump(state, f, indent=4)

# 4. 핵심 수집 함수
def ingest_data(collection_name, time_column):
    state = load_state()
    last_time_str = state.get(collection_name, "1900-01-01 00:00:00")
    last_time = datetime.strptime(last_time_str, "%Y-%m-%d %H:%M:%S")
    
    print(f"\n>>> [{collection_name}] 수집 시작 (이후 데이터: {last_time})")

    # [증분 수집] 마지막 기록 시점 이후의 데이터만 쿼리
    cursor = db[collection_name].find({time_column: {"$gt": last_time}})
    ## SELECT * FROM table WHERE time > last_time 랑 같음
    data = list(cursor)

    if not data:
        print(f"--- {collection_name}: 새로 수집할 데이터가 없습니다.")
        return

    # Pandas 데이터프레임 변환
    df = pd.DataFrame(data)
    
    # MongoDB의 ObjectId(_id)는 Parquet 변환 시 에러가 나므로 문자열로 변환
    if '_id' in df.columns:
        df['_id'] = df['_id'].astype(str)

    # [날짜 파티션] 수집 시점 기준이 아닌, 데이터 발생 시간 기준으로 날짜 컬럼 생성
    df['partition_date'] = df[time_column].dt.strftime('%Y-%m-%d') ## 새로운 컬럼 생성 그런데 이제 날 단위

    # [Idempotency] 파일명에 실행 시각을 포함하여 중복 실행 시에도 데이터 유실 방지
    # 실무에서는 데이터 중복 제거(Deduplication)를 위해 고유 ID를 파일명에 쓰기도 함
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S") ## 파일명에 들어갈 실행 시각

    # 날짜별(partition_date)로 그룹화하여 각각 별도의 폴더(경로)에 저장
    for date, group in df.groupby('partition_date'): # 날 단위로 그룹화
        # 메모리 상에서 Parquet로 변환
        parquet_buffer = BytesIO() ## 램 공간을 잠시 파일처럼 사용하기 위한 객체
        group.to_parquet(parquet_buffer, index=False, engine='pyarrow', coerce_timestamps='us', allow_truncated_timestamps=True)
        
        # MinIO 저장 경로: 테이블명/dt=날짜/파일명.parquet (Hive 스타일 파티션)
        file_path = f"{collection_name}/dt={date}/{collection_name}_{run_id}.parquet"
        
        s3_client.put_object(
            Bucket=MINIO_CONFIG["bucket_name"],
            Key=file_path,
            Body=parquet_buffer.getvalue()
        ) ## 실제 적제 단계!!
        print(f"--- 적재 완료: {file_path} ({len(group)} 건)")

    # [상태 업데이트] 수집한 데이터 중 가장 최신 시간을 저장
    new_last_time = df[time_column].max().strftime("%Y-%m-%d %H:%M:%S")
    state[collection_name] = new_last_time
    save_state(state)

# 5. 실행부
if __name__ == "__main__":
    # 버킷 확인 및 생성
    ensure_bucket()
    
    # orders: 변경이 잦으므로 updated_at 기준 수집
    ingest_data("orders", "updated_at")
    
    # app_events: 로그성이므로 timestamp 기준 수집
    ingest_data("app_events", "timestamp")
    
    print("\n>>> 모든 수집 작업이 완료되었습니다.")