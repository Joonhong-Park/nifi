import org.apache.nifi.serialization.SimpleRecordSchema
import org.apache.nifi.serialization.record.MapRecord
import org.apache.nifi.serialization.record.Record
import org.apache.nifi.serialization.record.RecordField
import org.apache.nifi.serialization.record.RecordFieldType
import org.apache.nifi.serialization.record.type.ArrayDataType
import org.apache.nifi.serialization.record.type.RecordDataType

// 목적: 기본 ParquetReader가 만든 array<record{element}>를 array<TYPE>으로 평탄화
//       값뿐 아니라 레코드 스키마도 함께 변경 (스키마가 array<record>로 남으면
//       ScriptedTransformRecord 내부 처리에서 String → Record ClassCastException 발생)
// 전제: array는 최상위 컬럼, 원소는 원시 타입

List<RecordField> new_fields = []
Map<String, Object> new_values = new LinkedHashMap<>()

record.schema.fields.each { RecordField field ->
    String field_name = field.fieldName
    Object value = record.getValue(field_name)
    RecordField out_field = field

    if (field.dataType instanceof ArrayDataType && ((ArrayDataType) field.dataType).elementType instanceof RecordDataType) {
        def child_schema = ((RecordDataType) ((ArrayDataType) field.dataType).elementType).childSchema

        // 래퍼 판별: 필드가 정확히 1개이고 이름이 'element'인 경우만 허용
        if (child_schema.fieldCount != 1 || child_schema.fieldNames[0] != 'element') {
            throw new IllegalStateException("예상하지 못한 array 원소 구조: 컬럼=${field_name}, 스키마=${child_schema}")
        }

        // 스키마 변경: array<record{element: TYPE}> → array<TYPE>
        def element_type = child_schema.getField(0).dataType
        out_field = new RecordField(field_name, RecordFieldType.ARRAY.getArrayDataType(element_type),
                                    field.defaultValue, field.aliases, field.nullable)

        // 값 변경: {element=값} → 값 (null 원소/배열은 그대로 유지)
        if (value instanceof Object[]) {
            value = ((Object[]) value).collect { elem ->
                (elem instanceof Record) ? ((Record) elem).getValue('element') : elem
            } as Object[]
        }
    }

    new_fields << out_field
    new_values.put(field_name, value)
}

return new MapRecord(new SimpleRecordSchema(new_fields), new_values)