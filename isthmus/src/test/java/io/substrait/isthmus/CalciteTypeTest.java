package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.function.TypeExpression;
import io.substrait.isthmus.utils.UserTypeFactory;
import io.substrait.type.NamedFieldCountingTypeVisitor;
import io.substrait.type.NamedStruct;
import io.substrait.type.Type;
import io.substrait.type.TypeCreator;
import java.util.Arrays;
import java.util.List;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.type.SqlTypeName;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class CalciteTypeTest extends CalciteObjs {

  // Setup for user-defined type test
  static final String uTypeURI = "/functions_custom";
  static final String uTypeName = "u_type";
  UserTypeFactory uTypeFactory = new UserTypeFactory(uTypeURI, uTypeName);

  public TypeConverter typeConverter =
      new TypeConverter(
          new UserTypeMapper() {
            @Nullable
            @Override
            public Type toSubstrait(RelDataType relDataType) {
              if (uTypeFactory.isTypeFromFactory(relDataType)) {
                return uTypeFactory.createSubstrait(relDataType.isNullable());
              }
              return null;
            }

            @Nullable
            @Override
            public RelDataType toCalcite(Type.UserDefined type) {
              if (type.urn().equals(uTypeURI) && type.name().equals(uTypeName)) {
                return uTypeFactory.createCalcite(type.nullable());
              }
              return null;
            }
          });

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void bool(boolean nullable) {
    testType(Type.withNullability(nullable).BOOLEAN, SqlTypeName.BOOLEAN, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void i8(boolean nullable) {
    testType(Type.withNullability(nullable).I8, SqlTypeName.TINYINT, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void i16(boolean nullable) {
    testType(Type.withNullability(nullable).I16, SqlTypeName.SMALLINT, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void i32(boolean nullable) {
    testType(Type.withNullability(nullable).I32, SqlTypeName.INTEGER, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void i64(boolean nullable) {
    testType(Type.withNullability(nullable).I64, SqlTypeName.BIGINT, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void fp32(boolean nullable) {
    testType(Type.withNullability(nullable).FP32, SqlTypeName.REAL, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void fp64(boolean nullable) {
    testType(Type.withNullability(nullable).FP64, SqlTypeName.DOUBLE, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void calciteFloatToFp64(boolean nullable) {
    assertEquals(
        Type.withNullability(nullable).FP64,
        TypeConverter.DEFAULT.toSubstrait(
            type.createTypeWithNullability(type.createSqlType(SqlTypeName.FLOAT), nullable)));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void date(boolean nullable) {
    testType(Type.withNullability(nullable).DATE, SqlTypeName.DATE, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void time(boolean nullable) {
    testType(Type.withNullability(nullable).precisionTime(6), SqlTypeName.TIME, nullable, 6);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void precisionTimeStamp(boolean nullable) {
    for (int precision : new int[] {0, 3, 6, 9}) {
      testType(
          Type.withNullability(nullable).precisionTimestamp(precision),
          SqlTypeName.TIMESTAMP,
          nullable,
          precision);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void precisionTimestamptz(boolean nullable) {
    for (int precision : new int[] {0, 3, 6, 9}) {
      testType(
          Type.withNullability(nullable).precisionTimestampTZ(precision),
          SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
          nullable,
          precision);
    }
  }

  /**
   * Substrait allows 0 to 12; Calcite carries nanoseconds, and builds a type at 12 as one at 9
   * rather than reporting that it cannot. A precision past what it can hold is refused, naming the
   * bound, instead of being narrowed in silence.
   */
  @ParameterizedTest
  @ValueSource(ints = {10, 12})
  void aPrecisionFinerThanNanosecondsIsRefused(int precision) {
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                TypeConverter.DEFAULT.toCalcite(
                    type, TypeCreator.REQUIRED.precisionTimestamp(precision), null));
    assertTrue(error.getMessage().contains("max precision in Calcite type system is set to 9"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void intervalYear(boolean nullable) {
    testType(
        Type.withNullability(nullable).INTERVAL_YEAR,
        type.createSqlIntervalType(SubstraitTypeSystem.YEAR_MONTH_INTERVAL),
        nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void intervalDay(boolean nullable) {
    // Up to 9: for intervals the fractional-second ceiling is getMaxScale, which neither
    // SubstraitTypeSystem nor Calcite lowers, unlike the datetime types capped at 6.
    for (int precision : new int[] {0, 3, 6, 9}) {
      testType(
          Type.withNullability(nullable).intervalDay(precision),
          type.createSqlIntervalType(SubstraitTypeSystem.daySecondInterval(precision)),
          nullable);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 10, 12})
  void intervalDayRejectsPrecisionOutsideTheTypeSystemRange(int precision) {
    // Reported rather than silently narrowed to the maximum, as the precision_* conversions
    // already do. -1 is Calcite's PRECISION_NOT_SPECIFIED, which a qualifier would otherwise
    // turn back into the default of 6.
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                TypeConverter.DEFAULT.toCalcite(type, TypeCreator.REQUIRED.intervalDay(precision)));
    assertTrue(
        e.getMessage()
            .contains("unsupported interval_day precision " + precision + ", Calcite type system"),
        e.getMessage());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void string(boolean nullable) {
    testType(Type.withNullability(nullable).STRING, SqlTypeName.VARCHAR, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void binary(boolean nullable) {
    testType(Type.withNullability(nullable).BINARY, SqlTypeName.VARBINARY, nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void uuid(boolean nullable) {
    testType(Type.withNullability(nullable).UUID, SqlTypeName.UUID, nullable);
  }

  @Test
  void uuidInsideAStructAListAndAMap() {
    RelDataType uuid = type.createSqlType(SqlTypeName.UUID);
    RelDataType nullableUuid = type.createTypeWithNullability(uuid, true);
    testType(
        TypeCreator.REQUIRED.struct(
            TypeCreator.REQUIRED.UUID,
            TypeCreator.REQUIRED.list(TypeCreator.NULLABLE.UUID),
            TypeCreator.REQUIRED.map(TypeCreator.REQUIRED.STRING, TypeCreator.REQUIRED.UUID)),
        type.createStructType(
            Arrays.asList(
                uuid,
                type.createArrayType(nullableUuid, -1),
                type.createMapType(type.createSqlType(SqlTypeName.VARCHAR), uuid)),
            Arrays.asList("id", "ids", "byName")),
        Arrays.asList("id", "ids", "byName"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void fixedBinary(boolean nullable) {
    testType(Type.withNullability(nullable).fixedBinary(74), SqlTypeName.BINARY, nullable, 74);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void fixedChar(boolean nullable) {
    testType(Type.withNullability(nullable).fixedChar(74), SqlTypeName.CHAR, nullable, 74);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void varchar(boolean nullable) {
    testType(Type.withNullability(nullable).varChar(74), SqlTypeName.VARCHAR, nullable, 74);
  }

  /**
   * A char or Character column of a reflective schema carries no width of its own, which Calcite
   * reads as its default of 1. A fixedchar of the unspecified width would be a {@code
   * fixedchar<-1>}, outside the [1..2147483647] the spec allows.
   */
  @Test
  void aJavaCharColumnTakesCalcitesDefaultWidth() {
    org.apache.calcite.adapter.java.JavaTypeFactory javaTypeFactory =
        (org.apache.calcite.adapter.java.JavaTypeFactory) type;

    assertEquals(
        TypeCreator.REQUIRED.fixedChar(1),
        TypeConverter.DEFAULT.toSubstrait(javaTypeFactory.createJavaType(char.class)));
    assertEquals(
        TypeCreator.NULLABLE.fixedChar(1),
        TypeConverter.DEFAULT.toSubstrait(javaTypeFactory.createJavaType(Character.class)));
  }

  /**
   * A width above Calcite's default 65536 cap, for each type whose length crosses the Substrait
   * boundary. The expected precision is asserted directly rather than through {@link #testType},
   * whose expectation is built with the same type factory and would be narrowed alongside the value
   * under test.
   */
  @ParameterizedTest
  @CsvSource({
    "CHAR, 65537",
    "CHAR, 2147483647",
    "VARCHAR, 65537",
    "VARCHAR, 2147483647",
    "BINARY, 65537",
    "BINARY, 2147483647"
  })
  void wideLengthCarryingTypesKeepTheirLength(SqlTypeName typeName, int length) {
    TypeExpression substrait;
    switch (typeName) {
      case CHAR:
        substrait = TypeCreator.REQUIRED.fixedChar(length);
        break;
      case VARCHAR:
        substrait = TypeCreator.REQUIRED.varChar(length);
        break;
      case BINARY:
        substrait = TypeCreator.REQUIRED.fixedBinary(length);
        break;
      default:
        throw new IllegalArgumentException("no Substrait type mapped for " + typeName);
    }

    RelDataType calcite = TypeConverter.DEFAULT.toCalcite(type, substrait, null);

    assertEquals(typeName, calcite.getSqlTypeName());
    assertEquals(length, calcite.getPrecision());
    assertEquals(substrait, TypeConverter.DEFAULT.toSubstrait(calcite));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void decimal(boolean nullable) {
    testType(Type.withNullability(nullable).decimal(38, 13), SqlTypeName.DECIMAL, nullable, 38, 13);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void list(boolean nullable) {
    testType(
        Type.withNullability(nullable).list(TypeCreator.REQUIRED.I16),
        type.createArrayType(type.createSqlType(SqlTypeName.SMALLINT), -1),
        nullable);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void map(boolean nullable) {
    testType(
        Type.withNullability(nullable).map(TypeCreator.REQUIRED.STRING, TypeCreator.REQUIRED.I8),
        type.createMapType(
            type.createSqlType(SqlTypeName.VARCHAR), type.createSqlType(SqlTypeName.TINYINT)),
        nullable);
  }

  @Test
  void func() {
    testType(
        TypeCreator.NULLABLE.func(
            List.of(TypeCreator.REQUIRED.I32, TypeCreator.NULLABLE.STRING),
            TypeCreator.NULLABLE.BOOLEAN),
        type.createFunctionSqlType(
            type.createStructType(
                List.of(type.createSqlType(SqlTypeName.INTEGER), tN(SqlTypeName.VARCHAR)),
                List.of("p0", "p1")),
            tN(SqlTypeName.BOOLEAN)));
  }

  /** Calcite's function type is always nullable, so a required one converts to a nullable one. */
  @Test
  void aRequiredFuncBecomesNullable() {
    Type.Func required =
        TypeCreator.REQUIRED.func(List.of(TypeCreator.REQUIRED.I32), TypeCreator.REQUIRED.I64);

    RelDataType calcite = TypeConverter.DEFAULT.toCalcite(type, required);

    assertEquals(SqlTypeName.FUNCTION, calcite.getSqlTypeName());
    assertTrue(calcite.isNullable());
    assertEquals(
        TypeCreator.NULLABLE.func(List.of(TypeCreator.REQUIRED.I32), TypeCreator.REQUIRED.I64),
        TypeConverter.DEFAULT.toSubstrait(calcite));
  }

  /**
   * Struct field names inside a function's signature are not schema names, so they neither take nor
   * add to the enclosing schema's names.
   */
  @Test
  void funcWithStructsInItsSignatureKeepsTheSchemaNames() {
    Type.Struct inner = TypeCreator.REQUIRED.struct(TypeCreator.REQUIRED.I32);
    Type.Struct schema =
        TypeCreator.REQUIRED.struct(
            TypeCreator.NULLABLE.func(List.of(inner), TypeCreator.NULLABLE.BOOLEAN),
            TypeCreator.NULLABLE.func(List.of(TypeCreator.REQUIRED.I32), inner),
            TypeCreator.REQUIRED.I64);
    List<String> names = List.of("predicate", "transform", "x");
    assertEquals(names.size(), NamedFieldCountingTypeVisitor.countNames(schema));

    RelDataType calcite = TypeConverter.DEFAULT.toCalcite(type, schema, names);
    assertEquals(names, calcite.getFieldNames());

    NamedStruct back = TypeConverter.DEFAULT.toNamedStruct(calcite);
    assertEquals(names, back.names());
    assertEquals(schema, back.struct());
  }

  @Test
  void struct() {
    testType(
        TypeCreator.REQUIRED.struct(TypeCreator.REQUIRED.STRING, TypeCreator.REQUIRED.I8),
        type.createStructType(
            Arrays.asList(
                type.createSqlType(SqlTypeName.VARCHAR), type.createSqlType(SqlTypeName.TINYINT)),
            Arrays.asList("foo", "bar")),
        Arrays.asList("foo", "bar"));
  }

  @Test
  void nestedStruct() {
    testType(
        TypeCreator.REQUIRED.struct(
            TypeCreator.REQUIRED.struct(TypeCreator.REQUIRED.STRING, TypeCreator.REQUIRED.I8),
            TypeCreator.REQUIRED.struct(TypeCreator.REQUIRED.STRING, TypeCreator.REQUIRED.I8),
            TypeCreator.REQUIRED.STRING),
        type.createStructType(
            Arrays.asList(
                type.createStructType(
                    Arrays.asList(
                        type.createSqlType(SqlTypeName.VARCHAR),
                        type.createSqlType(SqlTypeName.TINYINT)),
                    Arrays.asList("inner1", "inner2")),
                type.createStructType(
                    Arrays.asList(
                        type.createSqlType(SqlTypeName.VARCHAR),
                        type.createSqlType(SqlTypeName.TINYINT)),
                    Arrays.asList("inner3", "inner4")),
                type.createSqlType(SqlTypeName.VARCHAR)),
            Arrays.asList("topStruct1", "topStruct2", "topVarChar")),
        Arrays.asList(
            "topStruct1", "inner1", "inner2", "topStruct2", "inner3", "inner4", "topVarChar"));
  }

  /**
   * A struct declares its own nullability and its fields' separately, and a trip through Calcite
   * keeps both: {@code createTypeWithNullability} widens a record's fields along with the record,
   * which dropped what the schema said about them.
   */
  @Test
  void aNullableStructKeepsWhatItsFieldsDeclare() {
    Type.Struct substrait =
        TypeCreator.NULLABLE.struct(TypeCreator.REQUIRED.I32, TypeCreator.NULLABLE.FP64);

    RelDataType calcite = TypeConverter.DEFAULT.toCalcite(type, substrait, List.of("a", "b"));

    assertTrue(calcite.isNullable());
    assertFalse(calcite.getFieldList().get(0).getType().isNullable());
    assertTrue(calcite.getFieldList().get(1).getType().isNullable());
    assertEquals(substrait, TypeConverter.DEFAULT.toSubstrait(calcite));
  }

  /**
   * The widening this replaces was recursive, so a struct below the outermost one is pinned too: a
   * nullable struct holding a required struct keeps the inner struct's own nullability as well as
   * its fields'.
   */
  @Test
  void aNestedStructKeepsWhatItsFieldsDeclare() {
    Type.Struct substrait =
        TypeCreator.NULLABLE.struct(
            TypeCreator.REQUIRED.struct(TypeCreator.REQUIRED.I32, TypeCreator.NULLABLE.FP64));

    RelDataType calcite =
        TypeConverter.DEFAULT.toCalcite(type, substrait, List.of("inner", "a", "b"));

    assertEquals(
        "RecordType(RecordType(INTEGER NOT NULL a, DOUBLE b) NOT NULL inner)",
        calcite.getFullTypeString());
    assertEquals(substrait, TypeConverter.DEFAULT.toSubstrait(calcite));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void userDefinedType(boolean nullable) {
    Type type = uTypeFactory.createSubstrait(nullable);
    testType(typeConverter, type, uTypeFactory.createCalcite(nullable), null);
  }

  /**
   * The unsupported-type arm reports the type it was handed, and a type renders whatever a field
   * name says. Passing that message to {@code String.format} as its format string made the name
   * decide the outcome: {@code %s} and {@code %d} arrived as conversion specifiers and changed the
   * exception class, while {@code %n} and {@code %%} changed the message instead and threw nothing.
   *
   * <p>Both fixture choices are forced. {@code MULTISET} is the only {@link SqlTypeName} reaching
   * that arm whose rendering carries a field name -- {@code ROW}, {@code ARRAY} and {@code MAP}
   * recurse past it and every other name renders a fixed string -- and {@code -1} is the only
   * maximum cardinality {@code createMultisetType} accepts.
   */
  @ParameterizedTest
  @ValueSource(strings = {"%s", "%d", "100%", "%n", "%%"})
  void anUnsupportedTypeIsReportedWhateverItsFieldsAreCalled(String fieldName) {
    RelDataType struct =
        type.createStructType(
            Arrays.asList(type.createSqlType(SqlTypeName.INTEGER)), Arrays.asList(fieldName));
    RelDataType multiset = type.createMultisetType(struct, -1);

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class, () -> TypeConverter.DEFAULT.toSubstrait(multiset));
    assertEquals("Unable to convert the type " + multiset, e.getMessage());
  }

  private void testType(TypeExpression expression, SqlTypeName typeName, boolean nullable) {
    testType(expression, type.createTypeWithNullability(type.createSqlType(typeName), nullable));
  }

  private void testType(
      TypeExpression expression, SqlTypeName typeName, boolean nullable, int prec) {
    testType(
        expression, type.createTypeWithNullability(type.createSqlType(typeName, prec), nullable));
  }

  private void testType(
      TypeExpression expression, SqlTypeName typeName, boolean nullable, int prec, int scale) {
    testType(
        expression,
        type.createTypeWithNullability(type.createSqlType(typeName, prec, scale), nullable));
  }

  private void testType(TypeExpression expression, RelDataType calciteType) {
    testType(expression, calciteType, null);
  }

  private void testType(TypeExpression expression, RelDataType calciteType, boolean nullable) {
    testType(expression, type.createTypeWithNullability(calciteType, nullable));
  }

  private void testType(
      TypeExpression expression, RelDataType calciteType, List<String> dfsFieldNames) {
    testType(TypeConverter.DEFAULT, expression, calciteType, dfsFieldNames);
  }

  private void testType(
      TypeConverter converter,
      TypeExpression expression,
      RelDataType calciteType,
      List<String> dfsFieldNames) {
    assertEquals(expression, converter.toSubstrait(calciteType));
    assertEquals(calciteType, converter.toCalcite(type, expression, dfsFieldNames));
  }
}
