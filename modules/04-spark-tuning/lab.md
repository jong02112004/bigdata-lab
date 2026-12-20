# 04. 실습: 튜닝 전후 숫자로 비교하기

준비: `docker compose --profile spark up -d`

## 0. 데이터 키우기
200만 행으로는 차이가 작게 보입니다. PC 사양에 맞게 늘리세요.

| PC 램 (WSL 할당) | 추천 행 수 | CSV 크기 |
|---|---|---|
| 8GB | 500만 | 약 0.7GB |
| 10~12GB | 2,000만 | 약 2.6GB |
| 16GB 이상 | 5,000만 | 약 6.5GB |

```bash
docker compose exec spark-master spark-submit /project/jobs/generate_events.py --rows 20000000 --out hdfs:///raw/events
```

## 1. 실험 돌리기

```bash
docker compose exec spark-master spark-submit /modules/04-spark-tuning/lab04_tuning.py        # 전부
docker compose exec spark-master spark-submit /modules/04-spark-tuning/lab04_tuning.py 3      # 실험 3만
```
[lab04_tuning.py](lab04_tuning.py) 는 같은 쿼리를 설정만 바꿔 돌리고 시간을 표로 찍습니다. 각 실험은 Spark History(http://localhost:18080) 에서 Job Description으로 찾을 수 있습니다.

## 2. 실험별로 볼 것

**실험 1 셔플 파티션**
- [ ] 1a(2000)와 1b(2)의 Task 수를 Stages 탭에서 비교
- [ ] 1c의 SQL 탭 쿼리 그림에서 `AQEShuffleRead` 노드 → "number of partitions" 가 200보다 훨씬 작게 합쳐진 것 확인

**실험 2 Join 전략**
- [ ] 2a의 SQL 그림에 `SortMergeJoin` + 양쪽 `Exchange`, 2b에는 `BroadcastHashJoin` + `BroadcastExchange`
- [ ] 2a와 2b의 Shuffle Write 총량 비교

**실험 3 Skew**
- [ ] 3a의 join Stage → Summary Metrics에서 Task Duration **Max / Median** 비율, Shuffle Read **Max / Median**
- [ ] 3b의 SQL 그림 `SortMergeJoin` 노드에 `skew=true` 또는 "number of skewed partitions" 표시
- [ ] 3c(salting)는 Task 분포가 고르게 바뀌었지만 반대편 데이터가 16배 커진 비용도 있음. 어느 쪽이 나은지 판단해 보기

**실험 4 작은 파일**
- [ ] NameNode UI에서 `/lab04/small_files` 파일 수와 각 파일 크기 확인
- [ ] 4a / 4b 시간 차이와 Task 수 차이

## 3. 기록 (캡스톤·면접에 그대로 씀)

데이터: ______ 행 / CSV ______ GB / Executor 2개 × 2코어 × 1GB

| 실험 | 설정 | 시간 | 관찰 (Task 수, Shuffle, Max/Median) |
|---|---|---|---|
| 1a | shuffle.partitions=2000, AQE off | | |
| 1b | shuffle.partitions=2, AQE off | | |
| 1c | 200 + AQE on | | |
| 2a | Sort-Merge Join | | |
| 2b | Broadcast Join | | |
| 3a | Skew 그대로 | | |
| 3b | AQE skew join | | |
| 3c | Salting 16 | | |
| 4a | 파일 2000개 | | |
| 4b | 파일 8개 | | |

## 4. 도전 과제
1. 실험 1에서 `1b` 가 빠르게 나왔다면, 데이터를 더 키웠을 때도 그럴까요? 5,000만 행에서 다시 재 보고 이유를 써 보세요. (힌트: Task 하나의 메모리, Spill)
2. Executor 메모리를 `--conf spark.executor.memory=512m` 로 줄여 실험 1을 다시 돌리고 Spill이 생기는지 확인
3. `generate_events.py` 의 skew 강도(`F.pow(..., 6)` 의 6)를 2로 바꿔 데이터를 만들고 실험 3 결과 비교
