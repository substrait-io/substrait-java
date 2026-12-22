package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.substrait.expression.EnumArg;
import io.substrait.expression.Expression;
import io.substrait.expression.Expression.ScalarFunctionInvocation;
import io.substrait.expression.ExpressionCreator;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.CallConverters;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.FunctionMappings;
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.TypeObservation;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.type.Type;
import io.substrait.type.TypeCreator;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlInternalOperators;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verify that "problematic" Substrait functions can be converted to Calcite and back successfully
 */
class FunctionConversionTest extends PlanTestBase {
  final ScalarFunctionConverter scalarFnConverter =
      new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory);

  final WindowFunctionConverter windowFnConverter =
      new WindowFunctionConverter(extensions.windowFunctions(), typeFactory);

  final ExpressionRexConverter expressionRexConverter =
      new ExpressionRexConverter(
          typeFactory, scalarFnConverter, windowFnConverter, TypeConverter.DEFAULT);

  final RexExpressionConverter rexExpressionConverter =
      new RexExpressionConverter(
          // a SubstraitRelVisitor is not needed for these tests
          null,
          Stream.concat(
                  CallConverters.defaults(TypeConverter.DEFAULT).stream(),
                  Stream.of(scalarFnConverter))
              .toList(),
          windowFnConverter,
          TypeConverter.DEFAULT);

  private static final String EXTRACT_CREATES = "CREATE TABLE t (d DATE, ts TIMESTAMP(6))";

  @ParameterizedTest
  @MethodSource("subtractDateIDayTypes")
  void subtractDateIDay(Type outputType, int intervalPrecision, Type expectedInferredType) {
    AtomicReference<TypeObservation> observed = new AtomicReference<>();
    ExpressionRexConverter observingConverter =
        new ExpressionRexConverter(
            typeFactory,
            scalarFnConverter,
            windowFnConverter,
            TypeConverter.DEFAULT,
            observed::set);
    Expression.ScalarFunctionInvocation expr =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "subtract:date_iday",
            outputType,
            ExpressionCreator.date(false, 10561),
            ExpressionCreator.intervalDay(false, 120, 0, 0, intervalPrecision));

    RexNode calciteExpr = expr.accept(observingConverter, Context.newContext());
    assertEquals(TypeConverter.DEFAULT.toCalcite(typeFactory, outputType), calciteExpr.getType());
    assertSame(
        FunctionMappings.DATETIME_SUBTRACT,
        assertInstanceOf(RexCall.class, calciteExpr).getOperator());
    TypeObservation observation = observed.get();
    assertNotNull(observation, "no type observation was recorded");
    observation
        .inferenceFailure()
        .ifPresent(failure -> fail("Calcite return-type inference failed", failure));
    RelDataType inferredType = observation.inferredType().orElseThrow();
    assertEquals(TypeConverter.DEFAULT.toCalcite(typeFactory, expectedInferredType), inferredType);

    // The way back writes the type the declaration derives, which is the inferred one here, and
    // casts to the supplied type where the two differ.
    Expression reverse = calciteExpr.accept(rexExpressionConverter);
    Expression.ScalarFunctionInvocation declared =
        Expression.ScalarFunctionInvocation.builder()
            .from(expr)
            .outputType(expectedInferredType)
            .build();
    assertEquals(
        outputType.equals(expectedInferredType)
            ? declared
            : ExpressionCreator.cast(
                outputType, declared, Expression.FailureBehavior.THROW_EXCEPTION),
        reverse);
  }

  static Stream<Arguments> subtractDateIDayTypes() {
    Type maxPrecisionTimestamp = TypeCreator.REQUIRED.precisionTimestamp(6);
    return Stream.of(
        Arguments.of(
            Named.of("legacy DATE output", TypeCreator.REQUIRED.DATE), 6, maxPrecisionTimestamp),
        Arguments.of(
            Named.of("spec max-precision output", maxPrecisionTimestamp), 6, maxPrecisionTimestamp),
        // subtract(date, interval_day<P>) -> precision_timestamp<P>: the inferred precision follows
        // the argument, so this case varies both rather than only the declared output.
        Arguments.of(
            Named.of("spec non-max precision", TypeCreator.REQUIRED.precisionTimestamp(3)),
            3,
            TypeCreator.REQUIRED.precisionTimestamp(3)),
        // Declared and inferred deliberately disagree, so the supplied Substrait type is still
        // asserted to win over Calcite's inference.
        Arguments.of(
            Named.of(
                "declared output narrower than the argument",
                TypeCreator.REQUIRED.precisionTimestamp(3)),
            6,
            maxPrecisionTimestamp));
  }

  @Test
  void datetimeSubtractOperatorHasIndependentIdentity() {
    assertNotEquals(SqlStdOperatorTable.MINUS_DATE, FunctionMappings.DATETIME_SUBTRACT);
    assertNotEquals(SqlInternalOperators.MINUS_DATE2, FunctionMappings.DATETIME_SUBTRACT);
  }

  @Test
  void extractPrecisionTimestampTzScalarFunction() {
    ScalarFunctionInvocation reqPtstzFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "extract:req_ptstz_str",
            TypeCreator.REQUIRED.I64,
            EnumArg.builder().value("MONTH").build(),
            Expression.PrecisionTimestampTZLiteral.builder().value(0).precision(3).build(),
            Expression.StrLiteral.builder().value("GMT").build());

    RexNode calciteExpr = reqPtstzFn.accept(expressionRexConverter, Context.newContext());
    assertEquals(SqlKind.EXTRACT, calciteExpr.getKind());
    assertInstanceOf(RexCall.class, calciteExpr);

    RexCall extract = (RexCall) calciteExpr;
    assertEquals(
        "EXTRACT(FLAG(MONTH), 1970-01-01 00:00:00:TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), 'GMT':VARCHAR)",
        extract.toString());
  }

  @Test
  void extractPrecisionTimestampScalarFunction() {
    ScalarFunctionInvocation reqPtsFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "extract:req_pts",
            TypeCreator.REQUIRED.I64,
            EnumArg.builder().value("MONTH").build(),
            Expression.PrecisionTimestampLiteral.builder().value(0).precision(6).build());

    RexNode calciteExpr = reqPtsFn.accept(expressionRexConverter, Context.newContext());
    assertEquals(SqlKind.EXTRACT, calciteExpr.getKind());
    assertInstanceOf(RexCall.class, calciteExpr);

    RexCall extract = (RexCall) calciteExpr;
    assertEquals("EXTRACT(FLAG(MONTH), 1970-01-01 00:00:00:TIMESTAMP(6))", extract.toString());
  }

  @ParameterizedTest
  @CsvSource({"ISO_YEAR,ISOYEAR", "UNIX_TIME,EPOCH"})
  void extractComponentNamedDifferentlyInCalcite(String component, String timeUnit) {
    ScalarFunctionInvocation reqPtsFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "extract:req_pts",
            TypeCreator.REQUIRED.I64,
            EnumArg.builder().value(component).build(),
            Expression.PrecisionTimestampLiteral.builder().value(0).precision(6).build());

    RexNode calciteExpr = reqPtsFn.accept(expressionRexConverter, Context.newContext());
    assertEquals(
        "EXTRACT(FLAG(" + timeUnit + "), 1970-01-01 00:00:00:TIMESTAMP(6))",
        calciteExpr.toString());

    Expression reverse = calciteExpr.accept(rexExpressionConverter);
    assertEquals(reqPtsFn, reverse);
  }

  @ParameterizedTest
  @ValueSource(strings = {"US_YEAR", "SUBSECOND"})
  void extractComponentWithoutCalciteTimeUnit(String component) {
    ScalarFunctionInvocation reqPtsFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "extract:req_pts",
            TypeCreator.REQUIRED.I64,
            EnumArg.builder().value(component).build(),
            Expression.PrecisionTimestampLiteral.builder().value(0).precision(6).build());

    UnsupportedOperationException e =
        assertThrows(
            UnsupportedOperationException.class,
            () -> reqPtsFn.accept(expressionRexConverter, Context.newContext()));
    assertTrue(e.getMessage().contains(component), e.getMessage());
  }

  @ParameterizedTest
  @CsvSource({
    "ISOYEAR,d,ISO_YEAR",
    "ISOYEAR,ts,ISO_YEAR",
    "EPOCH,d,UNIX_TIME",
    "EPOCH,ts,UNIX_TIME"
  })
  void extractTimeUnitNamedDifferentlyInSubstrait(String timeUnit, String column, String component)
      throws Exception {
    String query = "SELECT EXTRACT(" + timeUnit + " FROM " + column + ") FROM t";

    Expression expression = firstExpression(query, EXTRACT_CREATES);
    if (expression instanceof Expression.Cast) {
      expression = ((Expression.Cast) expression).input();
    }
    ScalarFunctionInvocation extract = assertInstanceOf(ScalarFunctionInvocation.class, expression);
    assertEquals("extract", extract.declaration().name());
    assertEquals(EnumArg.builder().value(component).build(), extract.arguments().get(0));

    assertFullRoundTrip(query, EXTRACT_CREATES);
  }

  @Test
  void extractDateScalarFunction() {
    ScalarFunctionInvocation reqDateFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "extract:req_date",
            TypeCreator.REQUIRED.I64,
            EnumArg.builder().value("MONTH").build(),
            Expression.DateLiteral.builder().value(0).build());

    RexNode calciteExpr = reqDateFn.accept(expressionRexConverter, Context.newContext());
    assertEquals(SqlKind.EXTRACT, calciteExpr.getKind());
    assertInstanceOf(RexCall.class, calciteExpr);

    RexCall extract = (RexCall) calciteExpr;
    assertEquals("EXTRACT(FLAG(MONTH), 1970-01-01)", extract.toString());
  }

  @Test
  void extractTimeScalarFunction() {
    ScalarFunctionInvocation reqTimeFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "extract:req_pt",
            TypeCreator.REQUIRED.I64,
            EnumArg.builder().value("MINUTE").build(),
            Expression.PrecisionTimeLiteral.builder().value(0).precision(6).build());

    RexNode calciteExpr = reqTimeFn.accept(expressionRexConverter, Context.newContext());
    assertEquals(SqlKind.EXTRACT, calciteExpr.getKind());
    assertInstanceOf(RexCall.class, calciteExpr);

    RexCall extract = (RexCall) calciteExpr;
    assertEquals("EXTRACT(FLAG(MINUTE), 00:00:00:TIME(6))", extract.toString());
  }

  @Test
  void extractDateWithIndexing() {
    ScalarFunctionInvocation reqReqDateFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "extract:req_req_date",
            TypeCreator.REQUIRED.I64,
            EnumArg.builder().value("MONTH").build(),
            EnumArg.builder().value("ONE").build(),
            Expression.DateLiteral.builder().value(0).build());

    RexNode calciteExpr = reqReqDateFn.accept(expressionRexConverter, Context.newContext());
    assertEquals(SqlKind.EXTRACT, calciteExpr.getKind());
    assertInstanceOf(RexCall.class, calciteExpr);

    RexCall extract = (RexCall) calciteExpr;
    assertEquals("EXTRACT(FLAG(MONTH), 1970-01-01)", extract.toString());
  }

  @Test
  void unsupportedExtractPrecisionTimestampTzWithIndexing() {
    ScalarFunctionInvocation reqReqPtstzFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "extract:req_req_ptstz_str",
            TypeCreator.REQUIRED.I64,
            EnumArg.builder().value("MONTH").build(),
            EnumArg.builder().value("ONE").build(),
            Expression.PrecisionTimestampTZLiteral.builder().value(0).precision(6).build(),
            Expression.StrLiteral.builder().value("GMT").build());

    assertThrows(
        UnsupportedOperationException.class,
        () -> reqReqPtstzFn.accept(expressionRexConverter, Context.newContext()));
  }

  @Test
  void unsupportedExtractPrecisionTimestampWithIndexing() {
    ScalarFunctionInvocation reqReqPtsFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "extract:req_req_pts",
            TypeCreator.REQUIRED.I64,
            EnumArg.builder().value("MONTH").build(),
            EnumArg.builder().value("ONE").build(),
            Expression.PrecisionTimestampLiteral.builder().value(0).precision(6).build());

    assertThrows(
        UnsupportedOperationException.class,
        () -> reqReqPtsFn.accept(expressionRexConverter, Context.newContext()));
  }

  @Test
  void concatStringLiteralAndVarchar() throws Exception {
    assertProtoPlanRoundrip("select 'part_'||P_NAME from PART");
  }

  @Test
  void concatCharAndVarchar() throws Exception {
    assertProtoPlanRoundrip("select P_BRAND||P_NAME from PART");
  }

  @Test
  void concatStringLiteralAndChar() throws Exception {
    assertProtoPlanRoundrip("select 'brand_'||P_BRAND from PART");
  }

  @Test
  void variadicConcat() {
    ScalarFunctionInvocation concat =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_STRING,
            "concat:str",
            TypeCreator.REQUIRED.STRING,
            Expression.StrLiteral.builder().value("a").build(),
            Expression.StrLiteral.builder().value("b").build(),
            Expression.StrLiteral.builder().value("c").build());

    RexCall result =
        assertInstanceOf(
            RexCall.class, concat.accept(expressionRexConverter, Context.newContext()));
    assertEquals(SqlLibraryOperators.CONCAT_FUNCTION, result.getOperator());
    assertEquals(3, result.getOperands().size());
    assertEquals("'a':VARCHAR", result.getOperands().get(0).toString());
    assertEquals("'b':VARCHAR", result.getOperands().get(1).toString());
    assertEquals("'c':VARCHAR", result.getOperands().get(2).toString());
  }

  @Test
  void strptimeTime() {
    Expression.StrLiteral inputString = Expression.StrLiteral.builder().value("12:34:56").build();
    Expression.StrLiteral formatString = Expression.StrLiteral.builder().value("%H:%M:%S").build();
    Expression.I8Literal precision = ExpressionCreator.i8(false, (byte) 6);
    ScalarFunctionInvocation strptimeFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "strptime_time:str_str_i8",
            TypeCreator.REQUIRED.precisionTime(6),
            inputString,
            formatString,
            precision);

    // tests Substrait -> Calcite
    RexNode calciteExpr = strptimeFn.accept(expressionRexConverter, Context.newContext());
    assertEquals(SqlKind.OTHER_FUNCTION, calciteExpr.getKind());
    assertInstanceOf(RexCall.class, calciteExpr);
    assertEquals(
        "PARSE_TIME('%H:%M:%S':VARCHAR, '12:34:56':VARCHAR, 6:TINYINT)", calciteExpr.toString());
  }

  @Test
  void strptimeTimestamp() {
    Expression.StrLiteral inputString =
        Expression.StrLiteral.builder().value("2026-01-29T12:34:56").build();
    Expression.StrLiteral formatString =
        Expression.StrLiteral.builder().value("%Y:%m:%dT%H:%M:%S").build();
    Expression.I8Literal precision = ExpressionCreator.i8(false, (byte) 6);
    ScalarFunctionInvocation strptimeFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "strptime_timestamp:str_str_i8",
            TypeCreator.REQUIRED.precisionTimestamp(6),
            inputString,
            formatString,
            precision);

    // tests Substrait -> Calcite
    RexNode calciteExpr = strptimeFn.accept(expressionRexConverter, Context.newContext());
    assertEquals(SqlKind.OTHER_FUNCTION, calciteExpr.getKind());
    assertInstanceOf(RexCall.class, calciteExpr);
    assertEquals(
        "PARSE_TIMESTAMP('%Y:%m:%dT%H:%M:%S':VARCHAR, '2026-01-29T12:34:56':VARCHAR, 6:TINYINT)",
        calciteExpr.toString());
  }

  @Test
  void strptimeDate() {
    Expression.StrLiteral inputString = Expression.StrLiteral.builder().value("2026-01-29").build();
    Expression.StrLiteral formatString = Expression.StrLiteral.builder().value("%Y:%m:%d").build();
    ScalarFunctionInvocation strptimeFn =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "strptime_date:str_str",
            TypeCreator.REQUIRED.DATE,
            inputString,
            formatString);

    // tests Substrait -> Calcite
    RexNode calciteExpr = strptimeFn.accept(expressionRexConverter, Context.newContext());
    assertEquals(SqlKind.OTHER_FUNCTION, calciteExpr.getKind());
    assertInstanceOf(RexCall.class, calciteExpr);
    assertEquals("PARSE_DATE('%Y:%m:%d':VARCHAR, '2026-01-29':VARCHAR)", calciteExpr.toString());

    // tests the reverse Calcite -> Substrait
    Expression reverse = calciteExpr.accept(rexExpressionConverter);
    assertEquals(strptimeFn, reverse);
  }
}
