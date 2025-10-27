# 실제투자로 진행할 시 True를 False로 변경
# is_paper_trading = True
is_paper_trading = False

# 따옴표 안에 작성할 것
# real_app_key = "(실제투자용 앱 키)"
# real_app_secret = "(실제투자용 앱 키)"
real_app_key = ""
real_app_secret = "-rMgO8fb4RWX8"


paper_app_key = "(모의투자용 앱 키)"
paper_app_secret = "(모의투자용 앱 키)"

real_host_url = "https://api.kiwoom.com"
paper_host_url = "https://mockapi.kiwoom.com"

real_socket_url = "wss://api.kiwoom.com:10000"
paper_socket_url = "wss://mockapi.kiwoom.com:10000"

app_key = paper_app_key if is_paper_trading else real_app_key
app_secret = paper_app_secret if is_paper_trading else real_app_secret
host_url = paper_host_url if is_paper_trading else real_host_url
socket_url = paper_socket_url if is_paper_trading else real_socket_url

# 조건검색식 설정
CNSR_SEQ=23     # 개인 조건검색식 번호 (* 23 : 60일기준봉거래대금,  24 : 거래대금5천억양봉)
CNSR_TYPE=0     # 0: 조건검색,   1: 조건검색+실시간조건검색