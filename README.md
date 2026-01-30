# Custom SMT - Insert UUID

이 프로젝트는 Kafka Connect에서 사용할 수 있는 커스텀 Single Message Transform(SMT)입니다.
각 레코드에 UUID를 삽입하는 기능을 제공합니다.

## 빌드 방법

### 1. Maven을 사용한 빌드

```bash
cd cp-all-in-one/custom_smt
mvn clean package
```

빌드가 완료되면 `target/custom-smt-1.0.0.jar` 파일이 생성됩니다.

### 2. Docker Compose에 플러그인 추가

생성된 JAR 파일을 Kafka Connect 컨테이너에서 접근 가능한 위치에 배치해야 합니다.

#### 방법 1: 볼륨 마운트 사용 (권장)

1. `docker-compose.yml`의 `connect` 서비스에 볼륨 추가:

```yaml
connect:
  # ... 기존 설정 ...
  volumes:
    - ./plugins/confluentinc-kafka-connect-jdbc:/usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc
    - ./plugins/confluentinc-kafka-connect-elasticsearch:/usr/share/confluent-hub-components/confluentinc-kafka-connect-elasticsearch
    - ./custom_smt/target:/usr/share/java/custom-smt  # 추가
```

2. `CONNECT_PLUGIN_PATH`에 경로 추가:

```yaml
environment:
  # ... 기존 설정 ...
  CONNECT_PLUGIN_PATH: "/usr/share/java,/usr/share/confluent-hub-components,/usr/share/java/custom-smt"
```

3. Docker Compose 재시작:

```bash
docker-compose restart connect
```

#### 방법 2: 컨테이너에 직접 복사

```bash
docker cp target/custom-smt-1.0.0.jar connect:/usr/share/java/custom-smt/
docker restart connect
```

## 사용 방법

### 커넥터 설정 예제

#### Value에 UUID 삽입

```json
{
  "name": "my-connector",
  "config": {
    "connector.class": "...",
    "transforms": "insertUuid",
    "transforms.insertUuid.type": "com.example.transforms.InsertUuid$Value",
    "transforms.insertUuid.field.name": "uuid"
  }
}
```

#### Key에 UUID 삽입

```json
{
  "name": "my-connector",
  "config": {
    "connector.class": "...",
    "transforms": "insertUuid",
    "transforms.insertUuid.type": "com.example.transforms.InsertUuid$Key",
    "transforms.insertUuid.field.name": "uuid"
  }
}
```

### 설정 파라미터

- `field.name`: UUID가 삽입될 필드 이름 (기본값: "uuid")

## 확인 방법

1. Kafka Connect 플러그인 목록 확인:

```bash
curl http://localhost:8083/connector-plugins
```

2. 커넥터 로그 확인:

```bash
docker logs connect
```

## 문제 해결

### 플러그인이 인식되지 않는 경우

1. JAR 파일이 올바른 위치에 있는지 확인
2. `CONNECT_PLUGIN_PATH`에 경로가 포함되어 있는지 확인
3. Connect 컨테이너를 재시작
4. 로그에서 클래스 로딩 오류 확인

### 빌드 오류가 발생하는 경우

1. Java 11 이상이 설치되어 있는지 확인
2. Maven이 올바르게 설치되어 있는지 확인
3. 네트워크 연결 확인 (의존성 다운로드)
