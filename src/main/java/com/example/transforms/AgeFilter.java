package com.example.transforms;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.transforms.Transformation;
import org.apache.kafka.connect.transforms.util.SimpleConfig;

import java.util.Map;

import static org.apache.kafka.connect.transforms.util.Requirements.requireMap;
import static org.apache.kafka.connect.transforms.util.Requirements.requireStruct;

/**
 * AgeFilter - age 기반 데이터 필터링 SMT (Single Message Transform)
 * 
 * 이 클래스는 Kafka Connect에서 사용되는 커스텀 SMT입니다.
 * 메시지의 age 필드 값을 기준으로 데이터를 필터링하여 특정 임계값 미만의 데이터만 통과시킵니다.
 * 
 * 주요 기능:
 * - age 필드 값이 설정된 임계값(threshold) 미만인 레코드만 통과
 * - age 필드 값이 임계값 이상인 레코드는 필터링(제거)
 * - 스키마가 있는 데이터와 스키마가 없는 데이터 모두 지원
 * - Key 또는 Value 부분에 대해 각각 적용 가능
 * 
 * 사용 예시:
 * - 나이가 30세 미만인 사용자 데이터만 Elasticsearch로 전송
 * - 젊은 연령대의 고객 정보만 마케팅 시스템으로 전송
 */
public abstract class AgeFilter<R extends ConnectRecord<R>> implements Transformation<R> {

    // =========================== 설정 상수 정의 ===========================
    
    /** 
     * 필터링에 사용할 필드명을 지정하는 설정 키
     * 커넥터 설정에서 "transforms.myfilter.age.field" 형태로 사용
     */
    public static final String AGE_FIELD_NAME_CONFIG = "age.field";
    
    /** 
     * 필터링 필드명의 기본값 - "age" 필드를 사용
     * 설정에서 따로 지정하지 않으면 "age" 필드의 값으로 필터링 수행
     */
    public static final String AGE_FIELD_NAME_DEFAULT = "age";
    
    /** 
     * 필터링 임계값을 지정하는 설정 키
     * 커넥터 설정에서 "transforms.myfilter.age.threshold" 형태로 사용
     */
    public static final String AGE_THRESHOLD_CONFIG = "age.threshold";
    
    /** 
     * 필터링 임계값의 기본값 - 30
     * 설정에서 따로 지정하지 않으면 나이가 30 미만인 레코드만 통과
     */
    public static final int AGE_THRESHOLD_DEFAULT = 30;
    
    /** 
     * Kafka Connect 설정 정의 객체
     * 이 SMT에서 사용할 수 있는 설정 옵션들을 정의하고 타입 및 기본값을 지정
     */
    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(AGE_FIELD_NAME_CONFIG, ConfigDef.Type.STRING, AGE_FIELD_NAME_DEFAULT,
                    ConfigDef.Importance.MEDIUM, "필터링에 사용할 필드명 (예: id, age, user_id)")
            .define(AGE_THRESHOLD_CONFIG, ConfigDef.Type.INT, AGE_THRESHOLD_DEFAULT,
                    ConfigDef.Importance.MEDIUM, "필터링 임계값 (이 값 이하인 레코드만 통과)");

    /** SMT의 목적을 나타내는 문자열 - 에러 메시지에 사용 */
    private static final String PURPOSE = "filter by age";

    // =========================== 인스턴스 변수 ===========================
    
    /** 설정에서 읽어온 필터링 필드명을 저장 */
    private String ageFieldName;
    
    /** 설정에서 읽어온 필터링 임계값을 저장 */
    private int ageThreshold;

    // =========================== 메인 메서드들 ===========================
    
    /**
     * SMT 초기화 메서드
     * 
     * Kafka Connect가 이 SMT를 사용하기 전에 호출하는 메서드입니다.
     * 커넥터 설정 파일에서 정의된 속성들을 읽어와서 인스턴스 변수에 저장합니다.
     * 
     * @param props 커넥터 설정에서 전달된 속성 맵
     *              예: {"age.field": "id", "age.threshold": "5"}
     */
    @Override
    public void configure(Map<String, ?> props) {
        // SimpleConfig를 사용하여 설정 값들을 안전하게 읽어옴
        final SimpleConfig config = new SimpleConfig(CONFIG_DEF, props);
        
        // 필터링에 사용할 필드명을 설정에서 읽어옴 (기본값: "id")
        ageFieldName = config.getString(AGE_FIELD_NAME_CONFIG);
        
        // 필터링 임계값을 설정에서 읽어옴 (기본값: 5)
        ageThreshold = config.getInt(AGE_THRESHOLD_CONFIG);
    }

    /**
     * 메시지 변환(필터링) 메서드
     * 
     * 각 Kafka 메시지가 이 SMT를 통과할 때 호출되는 핵심 메서드입니다.
     * 메시지에 스키마가 있는지 없는지에 따라 다른 처리 방식을 사용합니다.
     * 
     * @param record 변환할 Kafka 레코드 (메시지)
     * @return 필터링 조건을 만족하면 원본 레코드, 그렇지 않으면 null (레코드 제거)
     */
    @Override
    public R apply(R record) {
        // 레코드에 스키마가 정의되어 있는지 확인
        if (operatingSchema(record) == null) {
            // 스키마가 없는 경우: JSON 맵 형태의 데이터 처리
            return applySchemaless(record);
        } else {
            // 스키마가 있는 경우: Avro Struct 형태의 데이터 처리
            return applyWithSchema(record);
        }
    }

    // =========================== 스키마 없는 데이터 처리 ===========================
    
    /**
     * 스키마가 없는 데이터 필터링 메서드
     * 
     * JSON 형태로 전송된 메시지를 처리합니다. 데이터는 Map<String, Object> 형태로 접근됩니다.
     * 예: {"id": 3, "name": "홍길동", "email": "hong@example.com"}
     * 
     * 동작 과정:
     * 1. 메시지에서 설정된 필드명(예: "id")의 값을 추출
     * 2. 해당 값이 숫자인지 확인하고 정수로 변환
     * 3. 임계값과 비교하여 필터링 결정
     * 
     * @param record 처리할 Kafka 레코드
     * @return 조건을 만족하면 원본 레코드, 아니면 null (제거됨)
     */
    private R applySchemaless(R record) {
        // 레코드의 값을 Map으로 변환 (JSON 데이터는 Map으로 표현됨)
        final Map<String, Object> value = requireMap(operatingValue(record), PURPOSE);
        
        // 설정된 필드명(예: "age")에 해당하는 값을 Map에서 추출
        Object ageValue = value.get(ageFieldName);
        if (ageValue == null) {
            // age 필드가 존재하지 않으면 레코드를 그대로 통과시킴
            // 예: {"name": "홍길동"} - age 필드가 없는 경우
            return record;
        }
        
        // age 값을 정수로 변환 시도
        int age;
        try {
            if (ageValue instanceof Number) {
                // 이미 숫자 타입인 경우 (예: JSON에서 숫자로 파싱된 경우)
                age = ((Number) ageValue).intValue();
            } else {
                // 문자열이나 다른 타입인 경우 문자열로 변환 후 정수 파싱
                // 예: "25" → 25
                age = Integer.parseInt(ageValue.toString());
            }
        } catch (NumberFormatException e) {
            // age 값이 숫자가 아닌 경우 레코드를 그대로 통과시킴
            // 예: {"age": "young"} - 숫자로 변환할 수 없는 경우
            return record;
        }
        
        // 필터링 조건 확인: age가 임계값 미만인 경우만 통과
        if (age < ageThreshold) {
            // 조건을 만족하므로 레코드 통과
            // 예: age=25, ageThreshold=30 → 통과
            return record;
        } else {
            // 조건을 만족하지 않으므로 레코드 제거
            // 예: age=35, ageThreshold=30 → 제거
            // null을 반환하면 Kafka Connect가 해당 레코드를 버림
            return null;
        }
    }

    // =========================== 스키마 있는 데이터 처리 ===========================
    
    /**
     * 스키마가 있는 데이터 필터링 메서드
     * 
     * Avro나 다른 스키마 기반 형태로 전송된 메시지를 처리합니다.
     * 데이터는 Struct 객체로 접근되며, 각 필드의 타입이 미리 정의되어 있습니다.
     * 
     * 스키마 있는 데이터의 장점:
     * - 타입 안정성: 필드 타입이 미리 정의됨
     * - 성능: 직렬화/역직렬화가 효율적
     * - 호환성: 스키마 진화 지원
     * 
     * 동작 과정:
     * 1. Struct에서 설정된 필드명의 값을 추출
     * 2. 해당 값이 숫자인지 확인하고 정수로 변환
     * 3. 임계값과 비교하여 필터링 결정
     * 
     * @param record 처리할 Kafka 레코드 (스키마 포함)
     * @return 조건을 만족하면 원본 레코드, 아니면 null (제거됨)
     */
    private R applyWithSchema(R record) {
        // 레코드의 값을 Struct로 변환 (스키마 기반 데이터는 Struct로 표현됨)
        final Struct value = requireStruct(operatingValue(record), PURPOSE);
        
        // 설정된 필드명(예: "age")에 해당하는 값을 Struct에서 추출
        // Struct.get()은 스키마에 정의된 필드에 안전하게 접근
        Object ageValue = value.get(ageFieldName);
        if (ageValue == null) {
            // age 필드가 존재하지 않거나 null인 경우 레코드를 그대로 통과시킴
            // 스키마에는 필드가 정의되어 있지만 실제 값이 null일 수 있음
            return record;
        }
        
        // age 값을 정수로 변환 시도
        int age;
        try {
            if (ageValue instanceof Number) {
                // 스키마에서 숫자 타입으로 정의된 경우 (대부분의 경우)
                // Integer, Long, Float, Double 등이 모두 Number를 상속함
                age = ((Number) ageValue).intValue();
            } else {
                // 스키마에서 문자열 타입으로 정의된 경우
                // 예: 스키마에서 age가 STRING 타입으로 정의됨
                age = Integer.parseInt(ageValue.toString());
            }
        } catch (NumberFormatException e) {
            // age 값이 숫자로 변환할 수 없는 경우 레코드를 그대로 통과시킴
            // 스키마 기반에서는 이런 경우가 드물지만 방어적 프로그래밍
            return record;
        }
        
        // 필터링 조건 확인: age가 임계값 미만인 경우만 통과
        if (age < ageThreshold) {
            // 조건을 만족하므로 레코드 통과
            // 예: age=25, ageThreshold=30 → 통과
            return record;
        } else {
            // 조건을 만족하지 않으므로 레코드 제거
            // 예: age=35, ageThreshold=30 → 제거
            // null을 반환하면 Kafka Connect가 해당 레코드를 버림
            return null;
        }
    }

    // =========================== 라이프사이클 메서드들 ===========================
    
    /**
     * SMT 종료 메서드
     * 
     * Kafka Connect가 이 SMT를 더 이상 사용하지 않을 때 호출됩니다.
     * 리소스 정리나 연결 해제 등의 작업을 수행할 수 있습니다.
     * 이 SMT는 특별히 정리할 리소스가 없으므로 빈 구현입니다.
     */
    @Override
    public void close() {
        // 정리할 리소스가 없음 (메모리의 간단한 변수들만 사용)
    }

    /**
     * 설정 정의 반환 메서드
     * 
     * Kafka Connect가 이 SMT에서 사용할 수 있는 설정 옵션들을 
     * 확인할 때 호출하는 메서드입니다.
     * 
     * @return 이 SMT에서 지원하는 설정 옵션들의 정의
     */
    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    // =========================== 추상 메서드들 ===========================
    
    /**
     * 레코드에서 처리할 부분의 스키마를 반환하는 추상 메서드
     * Key 클래스에서는 키 스키마를, Value 클래스에서는 값 스키마를 반환
     */
    protected abstract Schema operatingSchema(R record);

    /**
     * 레코드에서 처리할 부분의 실제 데이터를 반환하는 추상 메서드
     * Key 클래스에서는 키 데이터를, Value 클래스에서는 값 데이터를 반환
     */
    protected abstract Object operatingValue(R record);

    // =========================== 내부 클래스들 ===========================
    
    /**
     * 키(Key) 필터링 클래스
     * 
     * Kafka 메시지의 키 부분에 대해 필터링을 수행합니다.
     * 
     * 사용 사례:
     * - 키에 사용자 ID가 포함되어 있고, 특정 사용자 ID 범위만 처리하고 싶을 때
     * - 키 기반 파티셔닝에서 특정 파티션의 데이터만 필터링할 때
     * 
     * 설정 예시:
     * "transforms.filter.type": "com.example.transforms.AgeFilter$Key"
     */
    public static class Key<R extends ConnectRecord<R>> extends AgeFilter<R> {
        /**
         * 키의 스키마 정보를 반환
         * @param record Kafka 레코드
         * @return 키의 스키마 (스키마가 없으면 null)
         */
        @Override
        protected Schema operatingSchema(R record) {
            return record.keySchema();
        }

        /**
         * 키의 실제 데이터를 반환
         * @param record Kafka 레코드  
         * @return 키 데이터 (Map 또는 Struct 형태)
         */
        @Override
        protected Object operatingValue(R record) {
            return record.key();
        }
    }

    /**
     * 값(Value) 필터링 클래스
     * 
     * Kafka 메시지의 값 부분에 대해 필터링을 수행합니다. 
     * 가장 일반적으로 사용되는 형태입니다.
     * 
     * 사용 사례:
     * - 메시지 본문에 포함된 사용자 정보를 기준으로 필터링
     * - JSON 페이로드의 특정 필드값으로 데이터 필터링
     * - 센서 데이터에서 특정 범위의 값만 전송
     * 
     * 설정 예시:
     * "transforms.filter.type": "com.example.transforms.AgeFilter$Value"
     */
    public static class Value<R extends ConnectRecord<R>> extends AgeFilter<R> {
        /**
         * 값의 스키마 정보를 반환
         * @param record Kafka 레코드
         * @return 값의 스키마 (스키마가 없으면 null)
         */
        @Override
        protected Schema operatingSchema(R record) {
            return record.valueSchema();
        }

        /**
         * 값의 실제 데이터를 반환
         * @param record Kafka 레코드
         * @return 값 데이터 (Map 또는 Struct 형태)
         */
        @Override
        protected Object operatingValue(R record) {
            return record.value();
        }
    }
}