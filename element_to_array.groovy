import org.apache.nifi.serialization.record.Record

// 전제: RouteOnAttribute에서 has_array로 라우팅된 FlowFile만 처리
//       array는 최상위 컬럼, 원소는 원시 타입
//       optional group xxx (LIST) { repeated group list { optional <TYPE> element; } }
// 동작: 기본 ParquetReader가 만든 array<record{element}>를 array<TYPE>으로 평탄화

record.schema.fieldNames.each { String field_name ->
    def value = record.getValue(field_name)
    if (value instanceof Object[]) {
        record.setValue(field_name, ((Object[]) value).collect { elem ->
            if (elem instanceof Record) {
                def elem_schema = ((Record) elem).schema
                // 래퍼 판별: 필드가 정확히 1개이고 이름이 'element'인 경우만 허용
                if (elem_schema.fieldCount != 1 || elem_schema.fieldNames[0] != 'element') {
                    throw new IllegalStateException("예상하지 못한 array 원소 구조: 컬럼=${field_name}, 스키마=${elem_schema}")
                }
                return ((Record) elem).getValue('element')
            }
            // 원시값 또는 null은 그대로 유지
            return elem
        } as Object[])
    }
}
record