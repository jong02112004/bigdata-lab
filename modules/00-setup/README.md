# 00. 환경 준비

## 목표
- 내 PC(Windows)에서 Hadoop·Hive·Spark·Trino 클러스터를 Docker로 띄우고 끌 수 있다.
- 각 웹 UI가 무엇을 보여 주는지 안다.

## 1. 설치 (Windows 기준, 처음 한 번)

1. **WSL2 + Ubuntu**: PowerShell(관리자)에서 `wsl --install` 후 재부팅. Ubuntu 사용자 이름·비밀번호 설정.
2. **Docker Desktop**: https://www.docker.com/products/docker-desktop/ 설치 → Settings → General에서 "Use the WSL 2 based engine" 켜기 → Resources → WSL Integration에서 Ubuntu 켜기.
3. **WSL 메모리 한도**: `C:\Users\<사용자>\.wslconfig` 파일을 만들고 아래처럼 적은 뒤 PowerShell에서 `wsl --shutdown`.
   ```ini
   [wsl2]
   memory=10GB      # PC 램 16GB 기준. 32GB면 16GB 권장
   processors=4
   ```
4. **레포 클론은 WSL 안에서**: Ubuntu 터미널을 열고
   ```bash
   cd ~ && git clone https://github.com/jong02112004/bigdata-lab.git && cd bigdata-lab
   ```
   Windows 폴더(`/mnt/c/...`)에 두면 파일 읽기가 매우 느려집니다. 꼭 WSL 홈(`~`)에 두세요.
   VS Code는 Ubuntu 터미널에서 `code .` 로 열면 됩니다.

> PC 램이 8GB라면: 한 번에 `spark` 와 `trino` 프로필을 같이 켜지 말고 번갈아 켜세요. 데이터는 200만~500만 행으로 줄이세요.

## 2. 띄우기 · 끄기

모든 명령은 `infra/` 폴더에서 실행합니다.

```bash
cd ~/bigdata-lab/infra

# 처음 한 번: 이미지 빌드 (Hive, Spark 이미지에 드라이버·Iceberg jar 추가)
docker compose --profile spark build

# 기본(HDFS + 메타스토어)만
docker compose up -d

# 필요한 엔진을 프로필로 추가
docker compose --profile spark up -d                 # Spark
docker compose --profile spark --profile trino up -d # Spark + Trino
docker compose --profile yarn --profile hive up -d   # YARN + HiveServer2
docker compose --profile spark --profile cdc up -d   # Spark + CDC(Postgres, Kafka, Debezium)

# 상태 확인
docker compose --profile yarn --profile hive --profile spark --profile trino ps

# 끄기 (데이터는 볼륨에 남음)
docker compose --profile yarn --profile hive --profile spark --profile trino --profile multi --profile cdc stop

# 완전히 지우고 처음부터 (HDFS 데이터, 메타스토어까지 삭제)
docker compose --profile yarn --profile hive --profile spark --profile trino --profile multi --profile cdc down -v
```

자주 쓰니 `~/.bashrc` 에 별칭을 걸어 두면 편합니다.
```bash
alias lab='docker compose -f ~/bigdata-lab/infra/docker-compose.yml --profile yarn --profile hive --profile spark --profile trino'
# 사용: lab up -d / lab ps / lab stop / lab exec spark-master bash
```

## 3. 컨테이너 안에서 명령 실행

| 하고 싶은 것 | 명령 |
|---|---|
| HDFS 명령 | `docker compose exec namenode hdfs dfs -ls /` |
| Spark 잡 실행 | `docker compose exec spark-master spark-submit /modules/...py` |
| Spark SQL 셸 | `docker compose exec spark-master spark-sql` |
| PySpark 셸 | `docker compose exec spark-master pyspark` |
| Hive SQL (beeline) | `docker compose exec hiveserver2 beeline -u jdbc:hive2://localhost:10000` |
| Trino SQL | `docker compose exec trino trino` |

레포의 `modules/`, `project/` 폴더는 Spark·Trino·Hive 컨테이너 안에 `/modules`, `/project` 로 연결돼 있습니다. 내 PC에서 코드를 고치면 바로 컨테이너 안에서 실행할 수 있어요.

## 4. 실습 데이터 만들기

```bash
docker compose --profile spark up -d
# 200만 행 (약 260MB CSV). 처음엔 이걸로 충분합니다.
docker compose exec spark-master spark-submit /project/jobs/generate_events.py --rows 2000000 --out hdfs:///raw/events
docker compose exec namenode hdfs dfs -du -h /raw/events
```

## 5. 웹 UI 둘러보기 (체크)

- [ ] NameNode http://localhost:9870 → Utilities → Browse the file system 에서 `/raw/events` 찾기
- [ ] Spark Master http://localhost:8080 → Worker 2개, 각 2코어·2GB 확인
- [ ] Spark History http://localhost:18080 → 방금 돈 `generate_events` 앱 클릭
- [ ] Trino http://localhost:8081 (아무 사용자 이름으로 로그인)

## 문제 해결

| 증상 | 원인·해결 |
|---|---|
| `spark-history` 가 계속 재시작 | HDFS 폴더 준비 전. `docker compose logs hdfs-init` 에 "준비 완료"가 찍히면 정상화됨 |
| HiveServer2 접속 거부 | 시작에 1~2분 걸림. `docker compose logs -f hiveserver2` 로 확인 후 재시도 |
| 컨테이너가 `Exited (137)` | 메모리 부족. `.wslconfig` 메모리를 늘리거나 프로필을 줄여서 띄우기 |
| 포트 충돌 (8080 등) | 다른 프로그램이 사용 중. `docker-compose.yml` 의 `ports` 왼쪽 숫자를 바꾸기 |
| 처음부터 다시 하고 싶음 | 위 `down -v` 후 다시 `up -d` |
