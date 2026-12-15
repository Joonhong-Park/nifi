import groovy.transform.CompileStatic
import org.apache.nifi.serialization.SimpleRecordSchema
import org.apache.nifi.serialization.record.*
import org.apache.nifi.serialization.record.type.ArrayDataType
import org.apache.nifi.serialization.record.type.RecordDataType

@CompileStatic
class ListUnwrapper {
    private static final ThreadLocal<Object[]> SCHEMA_CACHE = new ThreadLocal<Object[]>()

    static Record transform(Record record) {
        RecordSchema in_schema = record.getSchema()
        Object[] cached = SCHEMA_CACHE.get()
        RecordSchema out_schema
        String[] wrapper_fields

        if (cached != null && cached[0].is(in_schema)) {
            out_schema = (RecordSchema) cached[1]
            wrapper_fields = (String[]) cached[2]
        } else {
            List<RecordField> out_fields = new ArrayList<RecordField>(in_schema.getFieldCount())
            List<String> wrapper_list = new ArrayList<String>()
            for (RecordField field : in_schema.getFields()) {
                DataType data_type = field.getDataType()
                if (data_type instanceof ArrayDataType && ((ArrayDataType) data_type).getElementType() instanceof RecordDataType) {
                    RecordSchema child_schema = ((RecordDataType) ((ArrayDataType) data_type).getElementType()).getChildSchema()
                    if (child_schema.getFieldCount() != 1 || child_schema.getFieldNames().get(0) != 'element') {
                        throw new IllegalStateException("예상하지 못한 array 원소 구조: 컬럼=" + field.getFieldName() + ", 스키마=" + child_schema)
                    }
                    out_fields.add(new RecordField(field.getFieldName(), RecordFieldType.ARRAY.getArrayDataType(child_schema.getField(0).getDataType()),
                                                   field.getDefaultValue(), field.getAliases(), field.isNullable()))
                    wrapper_list.add(field.getFieldName())
                } else {
                    out_fields.add(field)
                }
            }
            wrapper_fields = wrapper_list.toArray(new String[0])
            out_schema = wrapper_fields.length == 0 ? in_schema : new SimpleRecordSchema(out_fields)
            SCHEMA_CACHE.set([in_schema, out_schema, wrapper_fields] as Object[])
        }

        if (wrapper_fields.length == 0) {
            return record
        }

        Map<String, Object> values = new LinkedHashMap<String, Object>(record.toMap())
        for (String field_name : wrapper_fields) {
            Object value = values.get(field_name)
            if (value instanceof Object[]) {
                Object[] src = (Object[]) value
                Object[] dst = new Object[src.length]
                for (int i = 0; i < src.length; i++) {
                    dst[i] = (src[i] instanceof Record) ? ((Record) src[i]).getValue('element') : src[i]
                }
                values.put(field_name, dst)
            }
        }
        return new MapRecord(out_schema, values)
    }
}

return ListUnwrapper.transform(record)