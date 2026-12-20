# 01. 실습: HDFS 블록·복제, YARN에서 MapReduce 돌리기

준비: `docker compose --profile yarn --profile spark up -d`, 00에서 만든 `/raw/events` 가 있어야 합니다.

## 1. HDFS 둘러보기

```bash
docker compose exec namenode bash      # 이후 명령은 컨테이너 안에서
hdfs dfs -ls /                         # 최상위 폴더
hdfs dfs -ls -h /raw/events            # 생성기가 만든 CSV 파일들
hdfs dfs -du -s -h /raw/events         # 전체 크기
hdfs dfs -cat /raw/events/part-00000-*.csv | head -5
```

## 2. 블록 눈으로 보기

파일 하나를 **블록 크기 16MB** 로 다시 올려서 몇 조각으로 나뉘는지 봅니다.

```bash
f=$(hdfs dfs -ls /raw/events | grep csv | head -1 | awk '{print $8}')
hdfs dfs -get $f /tmp/sample.csv && ls -lh /tmp/sample.csv
hdfs dfs -mkdir -p /lab01
hdfs dfs -D dfs.blocksize=16m -put -f /tmp/sample.csv /lab01/sample_16m.csv
hdfs fsck /lab01/sample_16m.csv -files -blocks -locations
```

- [ ] 파일 크기 ___MB, 블록 수 ___개 (예상: 크기 ÷ 16MB 올림)
- [ ] 각 블록이 어느 DataNode(IP)에 있는지 확인
- [ ] NameNode UI(http://localhost:9870) → Utilities → Browse 에서 이 파일 클릭 → 블록 정보 보기

## 3. 복제와 자동 복구

지금은 DataNode가 1대라 복제 수를 2로 올려도 채울 곳이 없습니다.

```bash
hdfs dfs -setrep 2 /lab01/sample_16m.csv
hdfs fsck /lab01 | grep -iE "under.replicated|data-nodes"
```
- [ ] Under-replicated blocks 가 100% 인 것 확인

다른 터미널(내 PC)에서 두 번째 DataNode를 켭니다.
```bash
cd ~/bigdata-lab/infra && docker compose --profile multi up -d datanode-2
```
30초쯤 뒤 다시:
```bash
hdfs fsck /lab01 | grep -iE "under.replicated|data-nodes"
```
- [ ] DataNode 2대, Under-replicated 0% 로 바뀐 것 확인. **누가 시키지 않아도 NameNode가 복제본을 새로 만들었습니다.**
- [ ] (선택) `docker compose stop datanode-2` 후 NameNode UI의 Datanodes 탭에서 상태 변화 관찰 (Dead로 바뀌는 데 10분 정도 걸림)

## 4. YARN 위에서 MapReduce 돌리기

Hadoop에 들어 있는 WordCount 예제를 16MB 블록 파일에 돌립니다.

```bash
yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar \
  wordcount /lab01/sample_16m.csv /lab01/wc_out
hdfs dfs -cat /lab01/wc_out/part-r-00000 | head
```

- [ ] 로그에서 `Launched map tasks=` 숫자 확인 → **2번에서 본 블록 수와 같은가요?** (블록 1개 = Map 작업 1개)
- [ ] YARN UI(http://localhost:8088)에서 방금 앱 클릭 → 사용한 메모리·vCore, 실행 시간 확인
- [ ] 로그의 `Map output records`, `Reduce input groups`, `Reduce shuffle bytes` 를 찾아 셔플로 이동한 양 확인

## 기록

| 항목 | 값 |
|---|---|
| 파일 크기 / 블록 수 (16MB) | |
| Map 작업 수 | |
| Reduce shuffle bytes | |
| 실행 시간 | |

한 줄 정리 (내 말로): 블록 수가 병렬도를 정하고, ________ 이 가장 비싸다.

## 정리
```bash
hdfs dfs -rm -r /lab01
exit
```
