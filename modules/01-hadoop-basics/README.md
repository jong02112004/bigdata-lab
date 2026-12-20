# 01. Hadoop 기본: HDFS · YARN · MapReduce

## 왜 Hadoop이 생겼나 (5분 요약)
2000년대 중반, 웹 로그가 서버 한 대 디스크와 CPU로는 감당이 안 될 만큼 커졌습니다. 해법은 두 가지였어요.

1. **나눠 저장한다**: 큰 파일을 128MB **블록**으로 쪼개 여러 서버에 흩어 저장하고, 서버가 죽어도 괜찮게 **복제본**(기본 3개)을 둔다. → **HDFS**
2. **데이터가 있는 곳에서 계산한다**: 데이터를 한 곳으로 모으지 않고, 각 서버가 자기 블록을 처리한 뒤 결과만 모은다. → **MapReduce**

그리고 여러 팀의 작업이 한 클러스터의 CPU·메모리를 나눠 쓰도록 관리하는 것이 **YARN** 입니다.

## 이미 아는 것과 연결하기

| Hadoop | 하는 일 | GCP에서 비슷한 것 |
|---|---|---|
| HDFS | 분산 파일 저장 | GCS |
| NameNode | 파일 → 블록 위치 목록(메타데이터) 관리 | GCS 내부 (보이지 않음) |
| DataNode | 실제 블록 저장 | GCS 내부 |
| YARN | 작업마다 CPU·메모리 할당 | BigQuery 슬롯, Cloud Run 인스턴스 할당 |
| MapReduce | Map(각자 처리) → Shuffle(같은 키끼리 모음) → Reduce(합침) | BigQuery 가 내부에서 자동으로 하는 일 |

**핵심 차이**: BigQuery·GCS는 이 모든 걸 구글이 대신 운영합니다. Hadoop 회사에서는 이걸 **직접 운영**하거나, 적어도 이 구조를 알고 쿼리·잡을 짭니다. 그래서 "블록, 셔플, 데이터 지역성" 같은 단어가 면접에 나옵니다.

## 핵심 개념

- **블록(block)**: HDFS 저장 단위, 기본 128MB. 1GB 파일 = 블록 8개. 블록 수가 곧 기본 병렬도(작업 수)가 됩니다.
- **복제(replication)**: 블록마다 복사본 N개를 다른 서버에. 서버 한 대가 죽으면 NameNode가 부족한 복제본을 자동으로 다시 만듭니다.
- **NameNode의 약점**: 모든 파일·블록 정보를 메모리에 들고 있어서, **작은 파일이 수백만 개면 NameNode가 버거워집니다** (작은 파일 문제, 모듈 04에서 다시 나옴).
- **데이터 지역성(data locality)**: 계산을 데이터가 있는 서버로 보낸다. 네트워크로 데이터를 옮기는 게 가장 비싸기 때문.
- **셔플(shuffle)**: 같은 키(예: user_id)를 가진 데이터를 한 곳으로 모으기 위해 서버 간에 데이터를 주고받는 단계. **분산 처리에서 가장 비싼 구간**이고, 이후 모든 튜닝 이야기의 중심입니다.
- **MapReduce의 한계**: 단계마다 중간 결과를 디스크에 씀 → 느림. 그래서 메모리를 쓰는 **Spark**, SQL 전용 **Hive/Trino** 가 나왔습니다. 지금 MapReduce 코드를 직접 짤 일은 거의 없지만, **Map → Shuffle → Reduce 흐름은 Spark에서도 똑같이** 일어납니다.

## 읽을 자료 (공식 문서)
- HDFS Architecture: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html (Introduction ~ Data Replication까지만)
- YARN Architecture: https://hadoop.apache.org/docs/stable/hadoop-yarn/hadoop-yarn-site/YARN.html (그림 한 장 + 첫 두 문단)
- MapReduce Tutorial의 WordCount 예제 흐름: https://hadoop.apache.org/docs/stable/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html

## 자기점검 질문 (소리 내어 답해 보기)
1. 1GB 파일을 HDFS에 올리면 무슨 일이 일어나나요? (블록, 복제, NameNode·DataNode 역할)
2. DataNode 한 대가 죽으면? NameNode가 죽으면?
3. 왜 HDFS에 작은 파일이 많으면 안 되나요?
4. MapReduce의 셔플 단계에서는 무슨 일이 일어나고, 왜 비싼가요?
5. BigQuery만 써 본 사람이 Hadoop 클러스터에서 가장 먼저 신경 써야 할 차이는?

→ 실습: [lab.md](lab.md)
