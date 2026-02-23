import random
from datetime import datetime, timedelta
from pymongo import MongoClient
from faker import Faker
import argparse
import sys

# 1. 아규먼트 파서 설정 (mode 제거, count만 남김)
parser = argparse.ArgumentParser(description='배달 앱 가짜 데이터 생성기 (2020~2024)')
parser.add_argument('count', type=int, help='생성할 주문 건수 (예: 1000)')
args = parser.parse_args()

fake = Faker('ko_KR')
# 본인의 환경에 맞게 URI 확인
uri = "mongodb://de-mongo:27017"
client = MongoClient(uri)
db = client.delivery_db

# 메뉴판 마스터 데이터
menu_master = {
    "한식": {"김치찌개": 9000, "비빔밥": 8500, "제육볶음": 10000, "불고기": 12000, "떡볶이": 5000, "된장찌개": 8500},
    "중식": {"짜장면": 7000, "짬뽕": 8000, "탕수육": 18000, "마파두부": 12000, "양장피": 25000, "볶음밥": 7500},
    "일식": {"초밥": 15000, "돈카츠": 11000, "라멘": 9500, "규동": 9000, "사케동": 13000, "우동": 7000},
    "양식": {"파스타": 13000, "피자": 19000, "스테이크": 28000, "리조또": 14000, "샐러드": 8000, "감바스": 16000},
    "치킨": {"후라이드": 17000, "양념치킨": 18000, "간장치킨": 18000, "순살세트": 20000, "치즈볼": 5000}
}

# [수정] 1. 기존 데이터 초기화 (깔끔하게 새로 시작)
print(">>> 기존 데이터를 삭제하고 2020~2024년 데이터를 생성합니다.")
db.orders.drop()
db.app_events.drop()
db.users.drop()

# [수정] 2. 유저 생성 (항상 실행)
user_pool = []
for i in range(1, 51): # 유저 50명 생성
    user_info = {
        "user_id": f"user_{i}",
        "name": fake.name(),
        "age": random.randint(20, 50),
        "gender": random.choice(["M", "F"]),
        "region": fake.city()
    }
    user_pool.append(user_info)
db.users.insert_many(user_pool)

# 3. 날짜 범위 고정 (2023.01.01 ~ 2024.12.31)
start_datetime = datetime(2023, 1, 1)
end_datetime = datetime(2024, 12, 31, 23, 59, 59)

print(f"생성 기간 설정: {start_datetime} ~ {end_datetime}")

def create_delivery_data(order_count):
    status_intervals = {
        "결제완료": (1, 3),
        "조리중": (10, 25),
        "배달중": (20, 40),
        "배달완료": (15, 45)
    }

    # 대량 데이터 생성을 위한 리스트
    orders_buffer = []
    events_buffer = []

    for i in range(order_count):
        # 진행 상황 출력 (100건마다)
        if (i + 1) % 100 == 0:
            print(f"... {i + 1}건 생성 중")

        # 지정된 기간(2020~2024) 내 랜덤 시간 생성
        current_order_time = fake.date_time_between(start_date=start_datetime, end_date=end_datetime)
        
        user = random.choice(user_pool)
        order_id = f"ORD-{fake.uuid4()[:8].upper()}"
        
        # 메뉴 선정 로직
        category = random.choice(list(menu_master.keys()))
        available_menus = list(menu_master[category].keys())
        selected_menu_names = random.sample(available_menus, k=random.randint(1, 3))
        
        items = []
        for menu_name in selected_menu_names:
            quantity = random.choices([1, 2, 3], weights=[66, 28, 6])[0]
            price = menu_master[category][menu_name]
            
            items.append({
                "item_name": menu_name,
                "qty": quantity,
                "unit_price": price,
                "total_price": price * quantity,
            })

        order_doc = {
            "order_id": order_id,
            "user_id": user["user_id"],
            "user_name": user["name"],
            "user_age": user["age"],
            "user_gender": user["gender"],
            "user_region": user["region"],
            "category": category,
            "items": items,
            "status": "주문생성",
            "created_at": current_order_time,
            "updated_at": current_order_time
        }
        
        # 바로 insert하지 않고 리스트에 담음 (속도 향상 및 로직 단순화)
        # 단, 상태 업데이트 로직 때문에 여기서는 orders는 바로 넣거나 update를 해야 함.
        # 시뮬레이션을 위해 insert_one 사용
        db.orders.insert_one(order_doc)
        
        # 로그 데이터
        events_buffer.append({
            "event_type": "ORDER_CREATED",
            "order_id": order_id, "user_id": user["user_id"],
            "timestamp": current_order_time, "recorded_at": datetime.now()
        })

        # 상태 변경 시뮬레이션
        temp_time = current_order_time
        for status, (min_m, max_m) in status_intervals.items():
            temp_time += timedelta(minutes=random.randint(min_m, max_m), 
                                   seconds=random.randint(0, 59))
            
            if status == "결제완료" and random.random() < 0.03:
                db.orders.update_one({"order_id": order_id}, {"$set": {"status": "결제실패", "updated_at": temp_time}})
                events_buffer.append({
                    "event_type": "PAYMENT_FAILED", "order_id": order_id, 
                    "user_id": user["user_id"], "timestamp": temp_time, "recorded_at": datetime.now()
                })
                break

            db.orders.update_one({"order_id": order_id}, {"$set": {"status": status, "updated_at": temp_time}})
            events_buffer.append({
                "event_type": f"STATUS_CHANGED_{status}",
                "order_id": order_id, "user_id": user["user_id"],
                "timestamp": temp_time, "recorded_at": datetime.now()
            })
            
        # 이벤트 버퍼가 너무 커지면 중간 저장 (메모리 관리)
        if len(events_buffer) >= 1000:
            db.app_events.insert_many(events_buffer)
            events_buffer = []

    # 남은 이벤트 저장
    if events_buffer:
        db.app_events.insert_many(events_buffer)

    print(f"완료: 총 {order_count}건의 데이터가 생성되었습니다.")

if __name__ == "__main__":
    create_delivery_data(args.count)