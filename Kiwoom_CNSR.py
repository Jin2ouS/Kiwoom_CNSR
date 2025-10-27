from datetime import datetime
import os
import asyncio
import websockets
import json
import re

# 설정파일 읽어오기
from config import socket_url
from config import CNSR_SEQ, CNSR_TYPE

# 접속 및 토큰 발급
from login import fn_au10001 as get_token
SOCKET_URL = socket_url + '/api/dostk/websocket'
ACCESS_TOKEN = get_token()

# 실행 파일 기준 디렉토리로 저장 경로 지정
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
SCRIPT_NAME = os.path.splitext(os.path.basename(__file__))[0]

# TODAY = datetime.now().strftime("%Y%m%d")
TODAY = datetime.now().strftime("%Y%m")
LOGFILE_NAME = f"{SCRIPT_NAME}_{TODAY}.txt"
LOGFILE_PATH_NAME = os.path.join(SCRIPT_DIR, LOGFILE_NAME)



# -------------------------------
# 안전 변환 함수
# -------------------------------
def safe_int(value):
    """빈 문자열/None/잡문자 포함 문자열을 안전하게 정수로 변환"""
    try:
        s = str(value)
        s = re.sub(r'[^0-9\-]', '', s)
        if s in ('', '-', None):
            return 0
        return int(s)
    except Exception:
        return 0

def safe_float(value):
    """빈 문자열/None/콤마 포함 문자열을 안전하게 실수로 변환"""
    try:
        s = str(value).replace(',', '')
        if s.strip() == '':
            return 0.0
        return float(s)
    except Exception:
        return 0.0

# -------------------------------
# 종목코드 / 종목명 파싱 함수
# -------------------------------
def parse_code_name(item):
    raw_code = (item.get('9001') or '').strip()
    raw_name = (item.get('302') or '').strip()

    digits_9001 = re.sub(r'[^0-9]', '', raw_code)
    code = digits_9001[-6:] if len(digits_9001) >= 5 else ''

    if not code:
        m = re.match(r'\s*([0-9]+)', raw_name)
        if m:
            code = m.group(1)

    if code:
        if len(code) == 5:
            code = code.zfill(6)
        elif len(code) > 6:
            code = code[-6:]
        elif len(code) < 6:
            code = code.zfill(6)
    else:
        code = '(N/A)'

    if ' ' in raw_name:
        name = raw_name.split()[-1]
    else:
        name = raw_name or '(N/A)'

    return code, name

# -------------------------------
# 등락률 계산 함수
# -------------------------------
def calc_rate_pct(current_price, change):
    prev_close = current_price - change
    if prev_close > 0:
        return (change / prev_close) * 100.0
    return 0.0

# -------------------------------
# 웹소켓 클라이언트
# -------------------------------
class WebSocketClient:
    def __init__(self, uri, CNSR_SEQ=0, CNSR_TYPE=0):
        self.uri = uri
        self.websocket = None
        self.connected = False
        self.keep_running = True
        self.seq = CNSR_SEQ
        self.search_type = CNSR_TYPE
        self.search_results = []  # 누적 저장소
        self.condition_map = {}  # 조건번호-이름 매핑 저장용 딕셔너리

    async def connect(self):
        try:
            self.websocket = await websockets.connect(self.uri)
            self.connected = True
            print("서버와 연결을 시도 중입니다.")

            param = {'trnm': 'LOGIN', 'token': ACCESS_TOKEN}
            print('실시간 시세 서버로 로그인 패킷을 전송합니다.')
            await self.send_message(message=param)
        except Exception as e:
            print(f'Connection error: {e}')
            self.connected = False

    async def send_message(self, message):
        if not self.connected:
            await self.connect()
        if not isinstance(message, str):
            message = json.dumps(message)
        await self.websocket.send(message)
        print(f'Message sent: {message}')

    async def receive_messages(self):
        while self.keep_running:
            try:
                response = json.loads(await self.websocket.recv())

                # 로그인 응답 처리
                if response.get('trnm') == 'LOGIN':
                    if response.get('return_code') != 0:
                        print('로그인 실패:', response.get('return_msg'))
                        await self.disconnect()
                    else:
                        print('로그인 성공하였습니다.')
                        print('조건검색 목록조회 패킷을 전송합니다.')
                        await self.send_message({'trnm': 'CNSRLST'})

                # 핑은 무시
                elif response.get('trnm') == 'PING':
                    continue

                # 조건검색식 목록 수신 → 검색 실행
                elif response.get('trnm') == 'CNSRLST':
                    print(f'조건검색 목록조회 결과 수신: {response}')

                    # ✅ 조건검색식 목록 저장
                    for seq, name in response.get('data', []):
                        self.condition_map[str(seq)] = name

                    # ✅ 조건검색식 실행 요청
                    await self.send_message({
                        'trnm': 'CNSRREQ',
                        'seq': str(self.seq),          # 실행할 조건식 번호
                        'search_type': str(self.search_type),   # 0: 일회성 / 1: 실시간
                        'stex_tp': 'K'        # 거래소: KRX
                    })

                # ✅ 조건검색 결과 수신 (여러 패킷 가능)
                elif response.get('trnm') == 'CNSRREQ':
                    cont_yn = response.get('cont_yn', 'N')
                    data_chunk = response.get('data', [])
                    self.search_results.extend(data_chunk)

                    if cont_yn == 'Y':
                        print(f"📩 조건검색 결과 추가 수신 중... (누적 {len(self.search_results)}건)")
                        continue  # 다음 패킷 대기
    
                    # ✅ 출력 문자열 누적
                    output = ""

                    # ✅ 실행 결과 출력 (모든 데이터 수신 완료 시)
                    # print('\n📊 조건검색 결과:')
                    cond_name = self.condition_map.get(str(self.seq), '(이름없음)')
                    run_time = datetime.now().strftime("%Y-%m-%d %a %H:%M")
                    # print(
                    #     f"\n"
                    #     f"📊  조건검색 결과 ({run_time})\n"
                    #     f"[ {cond_name} (SEQ {self.seq}) ]\n"
                    # )
                    output += (
                        f"\n"
                        f"📊  조건검색 결과 ({run_time})\n"
                        f"[ {cond_name} (SEQ {self.seq}) ]\n"
                    )
                    
                    header = (
                        f"{'종목코드':<8} "
                        f"{'종목명':<16}"
                        f"{'시가':>10}"
                        f"{'현재가':>10}"
                        f"{'고가':>10}"
                        f"{'저가':>10}"
                        f"{'등락률(%)':>12}"
                        f"{'거래대금(백만원)':>12}"
                    )
                    # print(header)
                    # print('-' * len(header))
                    output += (f"\n {header}")
                    output += (f"\n")
                    output += ('-' * len(header))
                    output += (f"\n")

                    for item in self.search_results:
                        # code, name = parse_code_name(item)
    
                        stock_code_raw   = str(item.get('9001') or '').strip()
                        stock_name_raw = str(item.get('302') or '').strip()

                        # ① 종목코드: 숫자 6자리 추출 (A포함)
                        match = re.search(r'A?\d{6}', stock_code_raw)
                        stock_code = match.group(0) if match else '(NO_CODE)'

                        # ② 종목명: 앞의 숫자 제거 후 공백정리
                        merged = (stock_code_raw + " " + stock_name_raw).replace(" ", "")
                        m = re.search(r"A(\d{6})", merged)  # A 뒤 6자리 추출
                        if m:
                            # stock_code = "A" + m.group(1)
                            stock_code = m.group(1)
                        else:
                            # A가 없을 경우 숫자 6자리만 추출
                            m2 = re.search(r"(\d{6})", merged)
                            stock_code = "A" + m2.group(1) if m2 else "(NO_CODE)"

                        # ✅ 종목명: 숫자 제거 + 공백 정리
                        stock_name = re.sub(r'^\d+\s*', '', stock_name_raw).strip() or '(NO_NAME)'

                        # 시가, 현재가(종가), 고가, 저가, 등락폭, 등락율, 거래량, 거래대금
                        open_price   = safe_int(item.get('16'))
                        current_price= safe_int(item.get('10'))
                        high_price   = safe_int(item.get('17'))
                        low_price    = safe_int(item.get('18'))
                        change       = safe_int(item.get('11'))
                        # rate_pct = calc_rate_pct(current_price, change)
                        rate_pct     = safe_int(item.get('12')) / 1000
                        volume       = safe_int(item.get('13'))
                        trading_value = (current_price * volume) / 1_000_000  # 백만원 단위

                        # 데이터 이상 시 경고
                        if current_price == 0 or (open_price == 0 and high_price == 0 and low_price == 0):
                            # print(f"⚠️ {stock_code} {stock_name} 데이터 이상 주의")
                            output += (f"⚠️ {stock_code} {stock_name} 데이터 이상 주의")
                            # continue

                        # print(
                        #     f"{stock_code:<8} "
                        #     f"{stock_name:<16}"
                        #     f"{open_price:>10,}"
                        #     f"{current_price:>10,}"
                        #     f"{high_price:>10,}"
                        #     f"{low_price:>10,}"
                        #     f"{rate_pct:>10.2f}"
                        #     f"{trading_value:>12,.0f}"
                        # )
                        
                        output += (
                            f"{stock_code:<8} "
                            f"{stock_name:<16}"
                            f"{open_price:>10,}"
                            f"{current_price:>10,}"
                            f"{high_price:>10,}"
                            f"{low_price:>10,}"
                            f"{rate_pct:>10.2f}"
                            f"{trading_value:>12,.0f}\n"
                        )                        


                    # ✅ 화면 출력
                    print(output)

                    # ✅ 결과 파일 저장
                    with open(LOGFILE_PATH_NAME, "a", encoding="utf-8") as f:
                        f.write(output)
                        f.write("\n" + "=" * 80 + "\n")

                    print(f"\n💾 결과가 '{LOGFILE_PATH_NAME}' 파일로 저장되었습니다.")



                    await self.disconnect()


                else:
                    print(f'실시간 시세 서버 응답 수신: {response}')

            except websockets.ConnectionClosed:
                print('서버 연결이 종료되었습니다.')
                self.connected = False
                break

    async def run(self):
        await self.connect()
        await self.receive_messages()

    async def disconnect(self):
        self.keep_running = False
        if self.connected and self.websocket:
            await self.websocket.close()
            self.connected = False
            print('\n✅ 프로그램이 종료되었습니다.')

# -------------------------------
# 메인 실행부
# -------------------------------
async def main():
    client = WebSocketClient(SOCKET_URL, CNSR_SEQ, CNSR_TYPE)
    await client.run()

if __name__ == '__main__':
    asyncio.run(main())
