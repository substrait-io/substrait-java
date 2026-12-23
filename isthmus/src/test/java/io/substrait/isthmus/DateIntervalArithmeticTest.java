package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.dsl.SubstraitBuilder;
import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FieldReference;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.FunctionMappings;
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.isthmus.sql.SubstraitCreateStatementParser;
import io.substrait.plan.Plan;
import io.substrait.relation.NamedScan;
import io.substrait.relation.Project;
import io.substrait.type.Type;
import io.substrait.type.TypeCreator;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;
import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelRunners;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class DateIntervalArithmeticTest extends PlanTestBase {

  @ParameterizedTest
  @CsvSource({
    "+, 36, HOUR, 1",
    "+, -36, HOUR, -1",
    "-, 36, HOUR, 1",
    "-, -36, HOUR, -1",
    "+, 23, HOUR, 0",
    "+, -23, HOUR, 0",
    "-, 23, HOUR, 0",
    "-, -23, HOUR, 0",
    "+, 2161, MINUTE, 1",
    "-, -2161, MINUTE, -1",
    "+, 86400.001, SECOND, 1",
    "-, -86400.001, SECOND, -1",
    "+, 1 12:30:45.123, DAY TO SECOND, 1",
    "-, -1 12:30:45.123, DAY TO SECOND, -1"
  })
  void subDayLiteralTruncatesTowardsZero(
      String operator, String value, String qualifier, int expectedDays) throws Exception {
    String query =
        "SELECT d " + operator + " INTERVAL '" + value + "' " + qualifier + " FROM events";
    Project project =
        assertInstanceOf(
            Project.class,
            new SqlToSubstrait()
                .convert(
                    query,
                    SubstraitCreateStatementParser.processCreateStatementsToCatalog(
                        "CREATE TABLE events (d DATE)"))
                .getRoots()
                .get(0)
                .getInput());
    Expression.Cast cast = assertInstanceOf(Expression.Cast.class, project.getExpressions().get(0));
    assertEquals(N.DATE, cast.getType());
    Expression.ScalarFunctionInvocation arithmetic =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, cast.input());
    assertEquals(
        (operator.equals("+") ? "add" : "subtract") + ":date_iday", arithmetic.declaration().key());
    assertEquals(N.precisionTimestamp(6), arithmetic.outputType());
    assertEquals(
        ExpressionCreator.intervalDay(false, expectedDays, 0, 0, 6), arithmetic.arguments().get(1));
    assertFullRoundTrip(project);
  }

  @ParameterizedTest
  @EnumSource(
      value = TimeUnitRange.class,
      names = {
        "DAY",
        "DAY_TO_HOUR",
        "DAY_TO_MINUTE",
        "DAY_TO_SECOND",
        "HOUR",
        "HOUR_TO_MINUTE",
        "HOUR_TO_SECOND",
        "MINUTE",
        "MINUTE_TO_SECOND",
        "SECOND"
      })
  void dateResultAcceptsOnlyDayQualifiedIntervalColumns(TimeUnitRange qualifier) {
    RexBuilder rex = new RexBuilder(typeFactory);
    RelDataType intervalType =
        typeFactory.createSqlIntervalType(
            new SqlIntervalQualifier(qualifier.startUnit, qualifier.endUnit, SqlParserPos.ZERO));
    RexExpressionConverter converter =
        new RexExpressionConverter(
            new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory));
    for (SqlOperator operator :
        List.of(SqlStdOperatorTable.DATETIME_PLUS, SqlStdOperatorTable.MINUS_DATE)) {
      RexNode call =
          rex.makeCall(
              typeFactory.createSqlType(SqlTypeName.DATE),
              operator,
              List.of(
                  rex.makeInputRef(typeFactory.createSqlType(SqlTypeName.DATE), 0),
                  rex.makeInputRef(intervalType, 1)));
      if (qualifier == TimeUnitRange.DAY) {
        Expression.Cast cast = assertInstanceOf(Expression.Cast.class, call.accept(converter));
        assertEquals(R.DATE, cast.getType());
        Expression.ScalarFunctionInvocation arithmetic =
            assertInstanceOf(Expression.ScalarFunctionInvocation.class, cast.input());
        assertEquals(R.precisionTimestamp(6), arithmetic.outputType());
        assertInstanceOf(FieldReference.class, arithmetic.arguments().get(1));
      } else {
        UnsupportedOperationException error =
            assertThrows(UnsupportedOperationException.class, () -> call.accept(converter));
        assertEquals(
            "DATE arithmetic with a non-literal sub-day interval is not supported",
            error.getMessage());
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"add,false", "add,true", "subtract,false", "subtract,true"})
  void timestampResultWithIntervalColumnRoundTrips(String function, boolean nullable) {
    TypeCreator types = TypeCreator.of(nullable);
    NamedScan table =
        sb.namedScan(
            List.of("events"), List.of("d", "duration"), List.of(types.DATE, types.intervalDay(6)));
    Project project =
        sb.project(
            input ->
                List.of(
                    sb.scalarFn(
                        DefaultExtensionCatalog.FUNCTIONS_DATETIME,
                        function + ":date_iday",
                        types.precisionTimestamp(6),
                        sb.fieldReference(input, 0),
                        sb.fieldReference(input, 1))),
            sb.remap(2),
            table);
    assertFullRoundTrip(project);
  }

  @ParameterizedTest
  @ValueSource(strings = {"add", "subtract"})
  void timestampResultKeepsSubDayLiteral(String function) {
    NamedScan table = sb.namedScan(List.of("events"), List.of("d"), List.of(R.DATE));
    Project project =
        sb.project(
            input ->
                List.of(
                    sb.scalarFn(
                        DefaultExtensionCatalog.FUNCTIONS_DATETIME,
                        function + ":date_iday",
                        R.precisionTimestamp(6),
                        sb.fieldReference(input, 0),
                        ExpressionCreator.intervalDay(false, -1, -43200, 0, 6))),
            sb.remap(1),
            table);
    assertFullRoundTrip(project);
  }

  static Stream<Arguments> addIntervalsTypes() {
    return Stream.of(
        Arguments.of("iday_iday", R.intervalDay(0)),
        Arguments.of("iday_iday", R.intervalDay(6)),
        Arguments.of("iday_iday", N.intervalDay(6)),
        Arguments.of("iday_iday", R.intervalDay(9)),
        Arguments.of("iyear_iyear", R.INTERVAL_YEAR),
        Arguments.of("iyear_iyear", N.INTERVAL_YEAR));
  }

  @ParameterizedTest
  @MethodSource("addIntervalsTypes")
  void addIntervalsConvertsToPlusAndBack(String signature, Type type) {
    NamedScan table = sb.namedScan(List.of("events"), List.of("a", "b"), List.of(type, type));
    Project project =
        sb.project(
            input ->
                List.of(
                    sb.scalarFn(
                        DefaultExtensionCatalog.FUNCTIONS_DATETIME,
                        "add_intervals:" + signature,
                        type,
                        sb.fieldReference(input, 0),
                        sb.fieldReference(input, 1))),
            sb.remap(2),
            table);

    LogicalProject calcite =
        assertInstanceOf(LogicalProject.class, substraitToCalcite.convert(project));
    RexCall sum = assertInstanceOf(RexCall.class, calcite.getProjects().get(0));
    assertEquals(SqlStdOperatorTable.PLUS, sum.getOperator());
    assertEquals(type, TypeConverter.DEFAULT.toSubstrait(sum.getType()));
    assertFullRoundTrip(project);
  }

  static Stream<Arguments> sqlIntervalSums() {
    return Stream.of(
        Arguments.of(
            "INTERVAL '1' DAY + INTERVAL '2' HOUR", "add_intervals:iday_iday", R.intervalDay(6)),
        Arguments.of(
            "INTERVAL '1 10:00:00.5' DAY TO SECOND + INTERVAL '2' MINUTE",
            "add_intervals:iday_iday",
            R.intervalDay(6)),
        Arguments.of(
            "INTERVAL '1' YEAR + INTERVAL '2' MONTH",
            "add_intervals:iyear_iyear",
            R.INTERVAL_YEAR));
  }

  @ParameterizedTest
  @MethodSource("sqlIntervalSums")
  void sqlIntervalSumConvertsToAddIntervals(String sum, String key, Type outputType)
      throws Exception {
    String query = "SELECT " + sum + " FROM events";
    String createStatements = "CREATE TABLE events (d DATE)";
    Expression.ScalarFunctionInvocation call =
        assertInstanceOf(
            Expression.ScalarFunctionInvocation.class, firstExpression(query, createStatements));
    assertEquals(key, call.declaration().key());
    assertEquals(DefaultExtensionCatalog.FUNCTIONS_DATETIME, call.declaration().urn());
    assertEquals(outputType, call.outputType());
    assertFullRoundTrip(query, createStatements);
  }

  @Test
  void numericSumStillConvertsToAdd() throws Exception {
    Expression.ScalarFunctionInvocation call =
        assertInstanceOf(
            Expression.ScalarFunctionInvocation.class,
            firstExpression("SELECT a + b FROM t", "CREATE TABLE t (a INT, b INT)"));
    assertEquals("add:i32_i32", call.declaration().key());
  }

  @Test
  void convertedAddIntervalsExecutes() throws Exception {
    ExpressionRexConverter toRex =
        new ExpressionRexConverter(
            typeFactory,
            new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory),
            new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
            TypeConverter.DEFAULT);
    Expression daySum =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "add_intervals:iday_iday",
            R.intervalDay(6),
            ExpressionCreator.intervalDay(false, 1, 0, 0, 6),
            ExpressionCreator.intervalDay(false, 0, 36000, 0, 6));
    Expression yearSum =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_DATETIME,
            "add_intervals:iyear_iyear",
            R.INTERVAL_YEAR,
            ExpressionCreator.intervalYear(false, 1, 0),
            ExpressionCreator.intervalYear(false, 0, 2));
    RelBuilder runtime = converterProvider.getRelBuilder(CalciteSchema.createRootSchema(false));
    RelNode input = runtime.values(new String[] {"zero"}, 0).build();
    RelNode project =
        LogicalProject.create(
            input,
            List.of(),
            List.of(
                daySum.accept(toRex, Context.newContext()),
                yearSum.accept(toRex, Context.newContext())),
            List.of("days", "months"));
    try (PreparedStatement statement = RelRunners.run(project);
        ResultSet result = statement.executeQuery()) {
      assertTrue(result.next());
      // Calcite represents a day-time interval in milliseconds and a year-month one in months.
      assertEquals(Duration.ofDays(1).plusHours(10).toMillis(), result.getLong(1));
      assertEquals(14, result.getInt(2));
    }
  }

  static Stream<ConverterProvider> sqlFunctionProviders() {
    return Stream.of(
        new ConverterProvider(),
        new DynamicConverterProvider(ConverterProvider.builder()),
        new AutomaticDynamicFunctionMappingConverterProvider(ConverterProvider.builder()));
  }

  @ParameterizedTest
  @MethodSource("sqlFunctionProviders")
  void sqlAddIntervalsFunctionConvertsToAddIntervals(ConverterProvider provider) throws Exception {
    Plan plan =
        new SqlToSubstrait(provider)
            .convert(
                "SELECT add_intervals(INTERVAL '1' DAY, INTERVAL '2' HOUR) FROM events",
                SubstraitCreateStatementParser.processCreateStatementsToCatalog(
                    "CREATE TABLE events (d DATE)"));
    Project project = assertInstanceOf(Project.class, plan.getRoots().get(0).getInput());
    Expression.ScalarFunctionInvocation call =
        assertInstanceOf(
            Expression.ScalarFunctionInvocation.class, project.getExpressions().get(0));
    assertEquals("add_intervals:iday_iday", call.declaration().key());
    assertEquals(DefaultExtensionCatalog.FUNCTIONS_DATETIME, call.declaration().urn());
  }

  @Test
  void sqlAddIntervalsFunctionRoundTrips() throws Exception {
    assertFullRoundTrip(
        "SELECT add_intervals(INTERVAL '1' YEAR, INTERVAL '2' MONTH) FROM events",
        "CREATE TABLE events (d DATE)");
  }

  @Test
  void addIntervalsOfAnotherExtensionIsNotConvertedToPlus() {
    String urn = "extension:test:custom_intervals";
    SimpleExtension.ExtensionCollection custom =
        SimpleExtension.load(
            String.join(
                "\n",
                "%YAML 1.2",
                "---",
                "urn: " + urn,
                "scalar_functions:",
                "  - name: add_intervals",
                "    impls:",
                "      - args:",
                "          - value: interval_year",
                "          - value: interval_year",
                "        return: interval_year"));
    ConverterProvider provider =
        new ConverterProvider(ConverterProvider.builder().extensions(custom));
    SubstraitBuilder customBuilder = new SubstraitBuilder(custom);
    NamedScan table =
        customBuilder.namedScan(
            List.of("events"), List.of("a", "b"), List.of(R.INTERVAL_YEAR, R.INTERVAL_YEAR));
    Project project =
        customBuilder.project(
            input ->
                List.of(
                    customBuilder.scalarFn(
                        urn,
                        "add_intervals:iyear_iyear",
                        R.INTERVAL_YEAR,
                        customBuilder.fieldReference(input, 0),
                        customBuilder.fieldReference(input, 1))),
            customBuilder.remap(2),
            table);

    LogicalProject calcite =
        assertInstanceOf(LogicalProject.class, new SubstraitToCalcite(provider).convert(project));
    RexCall call = assertInstanceOf(RexCall.class, calcite.getProjects().get(0));
    assertEquals(FunctionMappings.ADD_INTERVALS, call.getOperator());
    Project roundTripped =
        assertInstanceOf(Project.class, SubstraitRelVisitor.convert(calcite, provider));
    Expression.ScalarFunctionInvocation function =
        assertInstanceOf(
            Expression.ScalarFunctionInvocation.class, roundTripped.getExpressions().get(0));
    assertEquals(urn, function.declaration().urn());
  }
}
