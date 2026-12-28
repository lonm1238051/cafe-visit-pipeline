import os
from datetime import datetime
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
import gspread
from dotenv import load_dotenv
from google.oauth2.service_account import Credentials

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

EXPECTED_HEADER = ['cafe_name', 'city', 'district', 'visit_date', 'visit_seq',
                   'interior_score', 'seat_comfort', 'menu_variety', 'value_score',
                   'unique_experience', 'revisit_score', 'outlet', 'wifi',
                   'menu_name', 'menu_type', 'drink_sweetness', 'drink_note']

# ---------- Extract ----------
scopes = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
creds = Credentials.from_service_account_file(
    os.path.join(BASE_DIR, "cafe-pipeline.json"), scopes=scopes
)
gc = gspread.authorize(creds)
worksheet = gc.open_by_url(os.getenv("VISIT_SHEET_URL")).worksheet("시트1")
rows = worksheet.get_all_values()

if not rows:
    raise SystemExit("시트가 완전히 비어 있습니다.")

if rows[0] != EXPECTED_HEADER:
    raise ValueError(f"제목 줄이 예상과 다릅니다: {rows[0]}")

data_rows = rows[1:]

print(f"[Extract] 제목 줄 확인 완료, 데이터 {len(data_rows)}줄 읽음")
if not data_rows:
    raise SystemExit("제목 줄만 있고 데이터가 없습니다.")

# ---------- Transform ----------
def to_flag(value, name):
    if value is None:
        return None
    if value == 'TRUE':
        return 1
    if value == 'FALSE':
        return 0
    raise ValueError(f"{name}에 이상한 값이 왔어요: {value}")
fixed_rows = []
for row in data_rows:
    row = row + [''] * (17 - len(row))   # 규칙 1
    if row[4] == '':                     # 규칙 2
        row[4] = '1'
    for i in [0, 1, 3, 5, 6, 7, 8, 10, 13]: # 규칙 3 (city 추가)
        if row[i] == '':
            raise ValueError(f"{EXPECTED_HEADER[i]}가 비었어요: {row[0]} {row[3]}")
    for i in range(17):                  # 규칙 4
        if row[i] == '':
            row[i] = None
    try:                                 # 이름표 칸 변환 (규칙 5 앞)
        row[3] = datetime.strptime(row[3], '%Y-%m-%d').date()
    except ValueError:
        raise ValueError(f"visit_date 형식이 틀려요 (YYYY-MM-DD): {row[0]} {row[3]}")
    row[4] = int(row[4])
    fixed_rows.append(row)

# 규칙 5: 이름표로 묶기 / 규칙 6: 같은 통인데 방문값이 다르면 멈춤
bins = {}
for row in fixed_rows:
    key = (row[0], row[3], row[4])
    if key not in bins:
        bins[key] = {'방문값': row[:13], '메뉴들': []}
    else:
        if row[:13] != bins[key]['방문값']:
            raise ValueError(
                f"같은 방문인데 방문값이 달라요: {key}\n"
                f"  저장된 값: {bins[key]['방문값']}\n"
                f"  새 줄 값:  {row[:13]}"
            )
    bins[key]['메뉴들'].append(row[13:])

for key, b in bins.items():              # 나머지 타입 변환
    v = b['방문값']
    v[11] = to_flag(v[11], 'outlet')
    v[12] = to_flag(v[12], 'wifi')
    for i in [5, 6, 7, 8, 10]:
        v[i] = int(v[i])

for key, b in bins.items():              # 확인용
    print(key, b['방문값'][5:], '메뉴', len(b['메뉴들']), '개')

# ---------- Load ----------
DRY_RUN = False   # True면 DB에 넣지 않고 출력만

url = URL.create(
    "mysql+pymysql",
    username=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    host=os.getenv("DB_HOST"),
    port=int(os.getenv("DB_PORT")),
    database="cafe_db",
)
engine = create_engine(url)

find_sql = text("""
    SELECT visit_id FROM cafe_db

    WHERE cafe_name = :cafe_name AND visit_date = :visit_date AND visit_seq = :visit_seq
""")
visit_sql = text("""
    INSERT INTO cafe_db (cafe_name, city, district, visit_date, visit_seq,
        interior_score, seat_comfort, menu_variety, value_score,
        unique_experience, revisit_score, outlet, wifi)
    VALUES (:cafe_name, :city, :district, :visit_date, :visit_seq,
        :interior_score, :seat_comfort, :menu_variety, :value_score,
        :unique_experience, :revisit_score, :outlet, :wifi)
""")
menu_sql = text("""
    INSERT INTO cafe_menu (visit_id, menu_name, menu_type, drink_sweetness, drink_note)
    VALUES (:visit_id, :menu_name, :menu_type, :drink_sweetness, :drink_note)
""")

for key, b in bins.items():
    visit = dict(zip(EXPECTED_HEADER[:13], b['방문값']))
    try:
        with engine.begin() as conn:   # 방문 1개 = 트랜잭션 1개
            if conn.execute(find_sql, visit).first():
                print(f"건너뜀 (이미 있음): {key[0]} {key[1]}")
                continue
            if DRY_RUN:
                print(f"[DRY RUN] 적재 예정: {key[0]} {key[1]} 메뉴 {len(b['메뉴들'])}개")
                continue
            result = conn.execute(visit_sql, visit)
            visit_id = result.lastrowid  	#후보 1
            visit_id = result.lastrowid
            for m in b['메뉴들']:
                menu = dict(zip(EXPECTED_HEADER[13:], m))
                menu['visit_id'] = visit_id
                conn.execute(menu_sql, menu)
        print(f"적재 완료: {key[0]} {key[1]}")
    except Exception:
        print(f"적재 실패: {key[0]} {key[1]} (seq {key[2]})")
        raise
