package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.CallConverters;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.isthmus.sql.SubstraitCreateStatementParser;
import io.substrait.relation.NamedScan;
import io.substrait.relation.Project;
import io.substrait.type.Type;
import io.substrait.type.TypeCreator;
import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelRunners;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * The {@code unsigned_integers} extension's types {@code u8}..{@code u64} convert to and from
 * Calcite's {@code UTINYINT}..{@code UBIGINT}, their literals to and from Calcite's representation
 * of an unsigned constant, and its arithmetic binds to Calcite's arithmetic operators.
 */
class UnsignedIntegerRoundtripTest extends PlanTestBase {

  private static final String URN = DefaultExtensionCatalog.UNSIGNED_INTEGERS;

  private static final String CREATES =
      "CREATE TABLE numbers (a TINYINT UNSIGNED, b TINYINT UNSIGNED, c SMALLINT UNSIGNED,"
          + " d INTEGER UNSIGNED, e BIGINT UNSIGNED NOT NULL)";

  private final ExpressionRexConverter toRex =
      new ExpressionRexConverter(
          typeFactory,
          new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory),
          new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
          TypeConverter.DEFAULT);

  private static Type unsignedType(String name, boolean nullable) {
    return TypeCreator.of(nullable).userDefined(URN, name);
  }

  private static Expression.UserDefinedStructLiteral unsigned(
      String name, String value, boolean nullable) {
    return ExpressionCreator.userDefinedLiteralStruct(
        nullable, URN, name, List.of(), List.of(ExpressionCreator.string(false, value)));
  }

  private static Expression.UserDefinedStructLiteral unsigned(String name, String value) {
    return unsigned(name, value, false);
  }

  private static FunctionOption option(String name, String value) {
    return FunctionOption.builder().name(name).addValues(value).build();
  }

  private Expression.ScalarFunctionInvocation invocation(
      String function, String name, String a, String b, FunctionOption... options) {
    return sb.scalarFn(
        URN,
        function + ":u!" + name + "_u!" + name,
        unsignedType(name, false),
        List.of(unsigned(name, a), unsigned(name, b)),
        List.of(options));
  }

  private RexNode toCalcite(Expression expression) {
    return expression.accept(toRex, Context.newContext());
  }

  private Expression toSubstrait(RexNode rex) {
    ScalarFunctionConverter scalar =
        new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory);
    RexExpressionConverter converter =
        new RexExpressionConverter(
            null,
            Stream.concat(
                    CallConverters.defaults(TypeConverter.DEFAULT).stream(), Stream.of(scalar))
                .collect(Collectors.toList()),
            new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
            TypeConverter.DEFAULT);
    return rex.accept(converter);
  }

  /**
   * Runs a constant expression in Calcite, returning its value or the root cause's type. The value
   * is cast to a string within Calcite, as Calcite's JDBC result reads a BIGINT UNSIGNED above
   * BIGINT's maximum as a negative number.
   */
  private String execute(RexNode expression) {
    RelBuilder runtime = converterProvider.getRelBuilder(CalciteSchema.createRootSchema(false));
    RexNode text =
        runtime
            .getRexBuilder()
            .makeCast(
                typeFactory.createTypeWithNullability(
                    typeFactory.createSqlType(SqlTypeName.VARCHAR),
                    expression.getType().isNullable()),
                expression);
    RelNode project = runtime.values(new String[] {"x"}, 1).project(text).build();
    try (PreparedStatement statement = RelRunners.run(project);
        ResultSet result = statement.executeQuery()) {
      if (!result.next()) {
        throw new IllegalStateException("No result row");
      }
      return "VALUE=" + result.getObject(1);
    } catch (Exception failure) {
      Throwable root = failure;
      while (root.getCause() != null) {
        root = root.getCause();
      }
      return "ERROR=" + root.getClass().getSimpleName();
    }
  }

  @ParameterizedTest
  @CsvSource({"u8, UTINYINT", "u16, USMALLINT", "u32, UINTEGER", "u64, UBIGINT"})
  void typesConvertToCalciteUnsignedTypesAndBack(String name, SqlTypeName calciteName) {
    for (boolean nullable : List.of(false, true)) {
      RelDataType expected =
          typeFactory.createTypeWithNullability(typeFactory.createSqlType(calciteName), nullable);
      Type type = unsignedType(name, nullable);

      RelDataType converted = TypeConverter.DEFAULT.toCalcite(typeFactory, type);
      assertEquals(expected, converted);
      assertEquals(nullable, converted.isNullable());
      assertEquals(type, TypeConverter.DEFAULT.toSubstrait(expected));

      Type list = TypeCreator.of(nullable).list(type);
      assertEquals(
          typeFactory.createTypeWithNullability(
              typeFactory.createArrayType(expected, -1), nullable),
          TypeConverter.DEFAULT.toCalcite(typeFactory, list));
    }
  }

  @Test
  void anotherExtensionsTypeNamedU8IsStillRejected() {
    Type other = R.userDefined("extension:test:other", "u8");
    assertThrows(
        UnsupportedOperationException.class,
        () -> TypeConverter.DEFAULT.toCalcite(typeFactory, other));
  }

  /** A caller's own mapping for these types keeps taking precedence, in both directions. */
  @Test
  void aUserTypeMapperTakesPrecedence() {
    Type mine = R.userDefined("extension:test:mine", "byte");
    TypeConverter converter =
        new TypeConverter(
            new UserTypeMapper() {
              @Override
              public @Nullable Type toSubstrait(RelDataType relDataType) {
                return relDataType.getSqlTypeName() == SqlTypeName.UTINYINT ? mine : null;
              }

              @Override
              public @Nullable RelDataType toCalcite(Type.UserDefined type) {
                return type.name().equals("u8")
                    ? typeFactory.createSqlType(SqlTypeName.SMALLINT)
                    : null;
              }
            });

    assertEquals(
        typeFactory.createSqlType(SqlTypeName.SMALLINT),
        converter.toCalcite(typeFactory, unsignedType("u8", false)));
    assertEquals(mine, converter.toSubstrait(typeFactory.createSqlType(SqlTypeName.UTINYINT)));
    assertEquals(
        typeFactory.createSqlType(SqlTypeName.UINTEGER),
        converter.toCalcite(typeFactory, unsignedType("u32", false)));

    // A literal of a type mapped to something other than an unsigned Calcite type keeps its
    // user-defined encoding.
    ExpressionRexConverter mapped =
        new ExpressionRexConverter(
            typeFactory,
            new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory),
            new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
            converter);
    RexNode literal = unsigned("u8", "25").accept(mapped, Context.newContext());
    assertEquals(SqlStdOperatorTable.REINTERPRET, ((RexCall) literal).getOperator());
  }

  @ParameterizedTest
  @CsvSource({
    "u8, 0",
    "u8, 255",
    "u16, 65535",
    "u32, 4294967295",
    "u64, 1",
    "u64, 18446744073709551615"
  })
  void literalsConvertToUnsignedConstantsAndBack(String name, String value) {
    for (boolean nullable : List.of(false, true)) {
      Expression.UserDefinedStructLiteral literal = unsigned(name, value, nullable);

      RexNode rex = toCalcite(literal);
      assertEquals(SqlStdOperatorTable.CAST, ((RexCall) rex).getOperator());
      assertEquals(TypeConverter.DEFAULT.toCalcite(typeFactory, literal.getType()), rex.getType());
      assertEquals("VALUE=" + value, execute(rex));
      assertEquals(literal, toSubstrait(rex));
    }
  }

  @ParameterizedTest
  @CsvSource({"u8, 256", "u8, -1", "u16, 65536", "u32, 4294967296", "u64, 18446744073709551616"})
  void literalsOutsideTheirTypesRangeAreRejected(String name, String value) {
    assertThrows(IllegalArgumentException.class, () -> toCalcite(unsigned(name, value)));
  }

  /** A type converter whose mapper maps one Calcite type to, and one u8 from, another width. */
  private TypeConverter remapping(SqlTypeName toU8, SqlTypeName fromU8) {
    return remapping(Set.of(toU8), fromU8);
  }

  /** A type converter whose mapper maps the given Calcite types to u8, and u8 to another type. */
  private TypeConverter remapping(Set<SqlTypeName> toU8, SqlTypeName fromU8) {
    return new TypeConverter(
        new UserTypeMapper() {
          @Override
          public @Nullable Type toSubstrait(RelDataType relDataType) {
            return toU8.contains(relDataType.getSqlTypeName())
                ? unsignedType("u8", relDataType.isNullable())
                : null;
          }

          @Override
          public @Nullable RelDataType toCalcite(Type.UserDefined type) {
            return type.name().equals("u8") ? typeFactory.createSqlType(fromU8) : null;
          }
        });
  }

  private Expression toSubstrait(RexNode rex, TypeConverter typeConverter) {
    RexExpressionConverter converter =
        new RexExpressionConverter(
            null,
            CallConverters.defaults(typeConverter),
            new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
            typeConverter);
    return rex.accept(converter);
  }

  /** A literal must fit its Substrait type's range, even if its Calcite type is wider. */
  @Test
  void aLiteralMustFitItsSubstraitTypeWhenMappedToAWiderCalciteType() {
    ExpressionRexConverter mapped =
        new ExpressionRexConverter(
            typeFactory,
            new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory),
            new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
            remapping(SqlTypeName.UBIGINT, SqlTypeName.USMALLINT));
    RexNode inRange = unsigned("u8", "255").accept(mapped, Context.newContext());
    assertEquals(SqlStdOperatorTable.CAST, ((RexCall) inRange).getOperator());
    assertThrows(
        IllegalArgumentException.class,
        () -> unsigned("u8", "256").accept(mapped, Context.newContext()));
  }

  /**
   * A cast to a Calcite type that a mapper maps to u8 folds into a literal only if the value fits
   * both the Calcite type and u8, and only if the Calcite type is unsigned.
   */
  @ParameterizedTest
  @CsvSource({"UBIGINT, 256", "SMALLINT, 0"})
  void aCastThatCannotBeAU8LiteralStaysACast(SqlTypeName calciteType, int value) {
    TypeConverter converter = remapping(calciteType, SqlTypeName.UTINYINT);
    RexBuilder rex = new RexBuilder(typeFactory);
    RexNode cast =
        rex.makeAbstractCast(
            typeFactory.createSqlType(calciteType),
            rex.makeExactLiteral(BigDecimal.valueOf(value)),
            false);
    Expression.Cast converted =
        assertInstanceOf(Expression.Cast.class, toSubstrait(cast, converter));
    assertEquals(unsignedType("u8", false), converted.getType());
  }

  /**
   * A nullable cast whose literal a mapper maps to the same u8, so that the two types differ only
   * in nullability, folds into a literal only if the value fits u8, and otherwise stays a cast.
   */
  @Test
  void aNullableCastToU8IsRangeCheckedWhenItsLiteralIsMappedToU8() {
    TypeConverter converter =
        remapping(Set.of(SqlTypeName.INTEGER, SqlTypeName.UBIGINT), SqlTypeName.UTINYINT);
    RexBuilder rex = new RexBuilder(typeFactory);
    RelDataType nullableUbigint =
        typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.UBIGINT), true);

    RexNode inRange =
        rex.makeAbstractCast(nullableUbigint, rex.makeExactLiteral(BigDecimal.valueOf(255)), false);
    Expression.UserDefinedStructLiteral literal =
        assertInstanceOf(
            Expression.UserDefinedStructLiteral.class, toSubstrait(inRange, converter));
    assertEquals(unsignedType("u8", true), literal.getType());

    RexNode outOfRange =
        rex.makeAbstractCast(nullableUbigint, rex.makeExactLiteral(BigDecimal.valueOf(256)), false);
    Expression.Cast cast =
        assertInstanceOf(Expression.Cast.class, toSubstrait(outOfRange, converter));
    assertEquals(unsignedType("u8", true), cast.getType());
  }

  @Test
  void aTypedNullRoundTrips() {
    Expression literal = ExpressionCreator.typedNull(unsignedType("u16", true));
    assertEquals(literal, toSubstrait(toCalcite(literal)));
  }

  @ParameterizedTest
  @CsvSource({
    "add, u8, 200, 50, 250",
    "add, u64, 18446744073709551614, 1, 18446744073709551615",
    "subtract, u16, 65535, 65535, 0",
    "subtract, u32, 4294967295, 1, 4294967294",
    "multiply, u8, 25, 5, 125",
    "divide, u32, 7, 2, 3",
    "divide, u64, 10000000000000000000, 5000, 2000000000000000"
  })
  void arithmeticBindsToCalciteExecutesAndRoundTrips(
      String function, String name, String a, String b, String expected) {
    Expression.ScalarFunctionInvocation invocation = invocation(function, name, a, b);

    RexNode rex = toCalcite(invocation);
    assertEquals(
        List.of(
                SqlStdOperatorTable.PLUS,
                SqlStdOperatorTable.MINUS,
                SqlStdOperatorTable.MULTIPLY,
                SqlStdOperatorTable.DIVIDE)
            .get(List.of("add", "subtract", "multiply", "divide").indexOf(function)),
        ((RexCall) rex).getOperator());
    assertEquals("VALUE=" + expected, execute(rex));

    Expression.ScalarFunctionInvocation back =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, toSubstrait(rex));
    assertEquals(invocation.declaration(), back.declaration());
    assertEquals(invocation.arguments(), back.arguments());
    assertEquals(invocation.outputType(), back.outputType());
  }

  /**
   * Calcite's unsigned arithmetic raises on overflow whether or not the operator is checked, so
   * only an {@code overflow} of ERROR has a Calcite equivalent.
   */
  @ParameterizedTest
  @CsvSource({
    "add, u8, 200, 100",
    "add, u64, 18446744073709551615, 1",
    "subtract, u32, 0, 1",
    "multiply, u16, 40000, 2"
  })
  void overflowErrorBindsTheCheckedOperatorAndOtherBehavioursAreRejected(
      String function, String name, String a, String b) {
    RexNode rex = toCalcite(invocation(function, name, a, b, option("overflow", "ERROR")));
    assertEquals(
        List.of(
                SqlStdOperatorTable.CHECKED_PLUS,
                SqlStdOperatorTable.CHECKED_MINUS,
                SqlStdOperatorTable.CHECKED_MULTIPLY)
            .get(List.of("add", "subtract", "multiply").indexOf(function)),
        ((RexCall) rex).getOperator());
    assertEquals("ERROR=NumberFormatException", execute(rex));
    Expression.ScalarFunctionInvocation back =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, toSubstrait(rex));
    assertEquals(List.of(option("overflow", "ERROR")), back.options());

    for (String behaviour : List.of("SILENT", "SATURATE")) {
      assertThrows(
          UnsupportedOperationException.class,
          () -> toCalcite(invocation(function, name, a, b, option("overflow", behaviour))));
    }
  }

  @Test
  void divisionByZeroErrorIsAcceptedAndNullRejected() {
    RexNode rex =
        toCalcite(invocation("divide", "u8", "5", "0", option("on_division_by_zero", "ERROR")));
    assertEquals(SqlStdOperatorTable.DIVIDE, ((RexCall) rex).getOperator());
    assertEquals("ERROR=ArithmeticException", execute(rex));
    Expression.ScalarFunctionInvocation back =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, toSubstrait(rex));
    assertEquals(
        List.of(option("on_domain_error", "ERROR"), option("on_division_by_zero", "ERROR")),
        back.options());

    assertThrows(
        UnsupportedOperationException.class,
        () ->
            toCalcite(invocation("divide", "u8", "5", "0", option("on_division_by_zero", "NULL"))));
  }

  @Test
  void planOverUnsignedColumnsRoundTripsThroughProtobufAndCalcite() {
    NamedScan table =
        sb.namedScan(
            List.of("numbers"),
            List.of("a", "b"),
            List.of(unsignedType("u8", true), unsignedType("u64", false)));
    Project project =
        sb.project(
            input ->
                List.of(
                    sb.scalarFn(
                        URN,
                        "add:u!u8_u!u8",
                        unsignedType("u8", true),
                        sb.fieldReference(input, 0),
                        unsigned("u8", "255")),
                    sb.scalarFn(
                        URN,
                        "subtract:u!u64_u!u64",
                        unsignedType("u64", false),
                        sb.fieldReference(input, 1),
                        unsigned("u64", "18446744073709551615"))),
            sb.remap(2, 3),
            table);
    assertFullRoundTrip(project);
  }

  @Test
  void sqlOverUnsignedColumnsRoundTrips() throws Exception {
    String query =
        "SELECT a + b, a - b, a * b, a / b, c + c, d - d, e + CAST(18446744073709551615 AS BIGINT"
            + " UNSIGNED), CAST(25 AS TINYINT UNSIGNED) FROM numbers";
    Project project =
        assertInstanceOf(
            Project.class,
            new SqlToSubstrait()
                .convert(
                    query, SubstraitCreateStatementParser.processCreateStatementsToCatalog(CREATES))
                .getRoots()
                .get(0)
                .getInput());
    List<Expression> expressions = project.getExpressions();
    List<String> keys =
        expressions.subList(expressions.size() - 8, expressions.size() - 1).stream()
            .map(e -> ((Expression.ScalarFunctionInvocation) e).declaration().key())
            .collect(Collectors.toList());
    assertEquals(
        List.of(
            "add:u!u8_u!u8",
            "subtract:u!u8_u!u8",
            "multiply:u!u8_u!u8",
            "divide:u!u8_u!u8",
            "add:u!u16_u!u16",
            "subtract:u!u32_u!u32",
            "add:u!u64_u!u64"),
        keys);
    assertEquals(unsigned("u8", "25"), expressions.get(expressions.size() - 1));
    assertFullRoundTrip(query, CREATES);
  }
}
