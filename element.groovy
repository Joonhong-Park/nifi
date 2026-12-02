// "MapRecord[{element=xxx}]" → "xxx"
def pattern = ~/(?s)^MapRecord\[\{element=(.*)\}\]$/

def fix = { v ->
    if (!(v instanceof String)) return v
    if (v == 'MapRecord[{element=null}]') return null   // null 원소 복원
    def m = pattern.matcher(v)
    m.matches() ? m.group(1) : v
}

// 컬럼명 지정 없이 모든 string / array 값 검사
record.schema.fieldNames.each { name ->
    def value = record.getValue(name)
    if (value instanceof Object[]) {
        record.setValue(name, value.collect { fix(it) } as Object[])
    } else if (value instanceof String) {
        record.setValue(name, fix(value))
    }
}
record