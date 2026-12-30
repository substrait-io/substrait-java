package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.Streams;
import io.substrait.expression.Expression;
import io.substrait.expression.FieldReference;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.isthmus.sql.SubstraitCreateStatementParser;
import io.substrait.plan.Plan;
import io.substrait.relation.Aggregate;
import io.substrait.relation.NamedScan;
import io.substrait.relation.Project;
import io.substrait.relation.Rel;
import io.substrait.type.Type;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.dialect.CalciteSqlDialect;
import org.apache.calcite.sql.dialect.PostgresqlSqlDialect;
import org.apache.calcite.sql.dialect.SparkSqlDialect;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.parser.SqlParseException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class AggregationFunctionsTest extends PlanTestBase {

  // Create a table with that has a column of every numeric type, both NOT NULL and NULL
  private List<Type> numericTypesR = List.of(R.I8, R.I16, R.I32, R.I64, R.FP32, R.FP64);
  private List<Type> numericTypesN = List.of(N.I8, N.I16, N.I32, N.I64, N.FP32, N.FP64);
  private List<Type> numericTypes =
      Stream.concat(numericTypesR.stream(), numericTypesN.stream()).collect(Collectors.toList());

  private List<Type> tableTypes =
      Stream.concat(
              // Column to Group By
              Stream.of(N.I8),
              // Columns with Numeric Types
              numericTypes.stream())
          .collect(Collectors.toList());
  private List<String> columnNames =
      Streams.mapWithIndex(tableTypes.stream(), (t, index) -> String.valueOf(index))
          .collect(Collectors.toList());
  private NamedScan numericTypesTable = sb.namedScan(List.of("example"), columnNames, tableTypes);

  // Table with a nullable and a NOT NULL boolean column, grouped by k
  private static final String BOOLEAN_TABLE =
      "CREATE TABLE t (k INT NOT NULL, b BOOLEAN, nb BOOLEAN NOT NULL)";

  // Create the given function call on the given field of the input
  private Aggregate.Measure functionPicker(Rel input, int field, String fname) {
    switch (fname) {
      case "min":
        return sb.min(input, field);
      case "max":
        return sb.max(input, field);
      case "sum":
        return sb.sum(input, field);
      case "sum0":
        return sb.sum0(input, field);
      case "avg":
        return sb.avg(input, field);
      case "stddev_pop":
        return sb.stddevPopulation(input, field);
      case "stddev_samp":
        return sb.stddevSample(input, field);
      case "var_pop":
        return sb.variancePopulation(input, field);
      case "var_samp":
        return sb.varianceSample(input, field);
      default:
        throw new UnsupportedOperationException(
            String.format("no function is associated with %s", fname));
    }
  }

  // Create one function call per numeric type column
  private List<Aggregate.Measure> functions(Rel input, String fname) {
    // first column is for grouping, skip it
    // Statistical functions (stddev_*, var_*) only support floating-point types in Substrait.
    // This filtering ensures we only test with fp32 and fp64 types for these functions,
    // avoiding type mismatch errors during round-trip conversion.
    boolean isStatisticalFunction = fname.startsWith("stddev_") || fname.startsWith("var_");
    return IntStream.range(1, tableTypes.size())
        .boxed()
        .filter(
            index -> {
              if (!isStatisticalFunction) {
                return true; // All numeric types for non-statistical functions
              }
              // Only floating-point types for statistical functions
              Type type = tableTypes.get(index);
              return type.equals(R.FP32)
                  || type.equals(R.FP64)
                  || type.equals(N.FP32)
                  || type.equals(N.FP64);
            })
        .map(index -> functionPicker(input, index, fname))
        .collect(Collectors.toList());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "max",
        "min",
        "sum",
        "sum0",
        "avg",
        "stddev_pop",
        "stddev_samp",
        "var_pop",
        "var_samp"
      })
  void emptyGrouping(String aggFunction) {
    Aggregate rel =
        sb.aggregate(
            input -> sb.grouping(input), input -> functions(input, aggFunction), numericTypesTable);
    assertFullRoundTrip(rel);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "max",
        "min",
        "sum",
        "sum0",
        "avg",
        "stddev_pop",
        "stddev_samp",
        "var_pop",
        "var_samp"
      })
  void withGrouping(String aggFunction) {
    Aggregate rel =
        sb.aggregate(
            input -> sb.grouping(input, 0),
            input -> functions(input, aggFunction),
            numericTypesTable);
    assertFullRoundTrip(rel);
  }

  static Stream<Type> floatingPointTypes() {
    return Stream.of(R.FP32, R.FP64, N.FP32, N.FP64);
  }

  @ParameterizedTest
  @MethodSource("floatingPointTypes")
  void floatingPointSum0UnparsesWithZeroFallback(Type inputType) {
    NamedScan scan = sb.namedScan(List.of("t"), List.of("x"), List.of(inputType));
    for (Aggregate.Measure measure :
        List.of(sb.sum0(scan, 0), sb.sum0(sb.fieldReference(scan, 0)))) {
      Aggregate rel =
          Aggregate.builder().input(scan).addGroupings(sb.grouping()).addMeasures(measure).build();
      for (SqlDialect dialect :
          List.of(
              CalciteSqlDialect.DEFAULT, PostgresqlSqlDialect.DEFAULT, SparkSqlDialect.DEFAULT)) {
        String sql =
            new SubstraitToSql(converterProvider)
                .convert(sb.plan(sb.root(rel, List.of("result"))), dialect)
                .get(0);
        assertTrue(sql.contains("COALESCE(SUM("), sql);
      }
    }
  }

  @Test
  void aggregateCallCollation() {
    builder.values(new String[] {"value", "first_sort", "second_sort"}, 1, 2, 3);
    RexNode value = builder.field("value");
    RexNode firstSort = builder.nullsFirst(builder.field("first_sort"));
    RexNode secondSort = builder.nullsLast(builder.desc(builder.field("second_sort")));

    RelNode calcite =
        builder
            .aggregate(builder.groupKey(), builder.sum(value).sort(firstSort, secondSort))
            .build();

    Aggregate converted =
        assertInstanceOf(Aggregate.class, SubstraitRelVisitor.convert(calcite, converterProvider));
    assertEquals(
        List.of(
            sb.sortField(
                FieldReference.newRootStructReference(1, R.I32),
                Expression.SortDirection.ASC_NULLS_FIRST),
            sb.sortField(
                FieldReference.newRootStructReference(2, R.I32),
                Expression.SortDirection.DESC_NULLS_LAST)),
        converted.getMeasures().get(0).getFunction().sort());
  }

  @ParameterizedTest
  @CsvSource({
    "bool_and, bool_and",
    "every, bool_and",
    "logical_and, bool_and",
    "booland_agg, bool_and",
    "bool_or, bool_or",
    "some, bool_or",
    "logical_or, bool_or",
    "boolor_agg, bool_or"
  })
  void booleanAggregateConvertsToSubstraitBooleanAggregate(
      String sqlFunction, String substraitFunction) throws SqlParseException {
    String query = String.format("SELECT k, %1$s(b), %1$s(nb) FROM t GROUP BY k", sqlFunction);

    Plan plan =
        toSubstraitPlan(
            query, SubstraitCreateStatementParser.processCreateStatementsToCatalog(BOOLEAN_TABLE));
    Rel input = plan.getRoots().get(0).getInput();
    Aggregate aggregate =
        assertInstanceOf(
            Aggregate.class, input instanceof Project ? ((Project) input).getInput() : input);
    assertEquals(
        List.of(substraitFunction, substraitFunction),
        aggregate.getMeasures().stream()
            .map(measure -> measure.getFunction().declaration().name())
            .collect(Collectors.toList()));

    assertFullRoundTrip(query, BOOLEAN_TABLE);
  }

  @ParameterizedTest
  @ValueSource(strings = {"bool_and", "bool_or"})
  void windowedBooleanAggregateRoundTrip(String function) throws SqlParseException {
    String query =
        String.format(
            "SELECT k, %1$s(b) OVER (PARTITION BY k), %1$s(nb) OVER (PARTITION BY k) FROM t",
            function);

    Plan plan =
        toSubstraitPlan(
            query, SubstraitCreateStatementParser.processCreateStatementsToCatalog(BOOLEAN_TABLE));
    Project project = assertInstanceOf(Project.class, plan.getRoots().get(0).getInput());
    List<Expression.WindowFunctionInvocation> windows =
        project.getExpressions().stream()
            .filter(Expression.WindowFunctionInvocation.class::isInstance)
            .map(Expression.WindowFunctionInvocation.class::cast)
            .collect(Collectors.toList());
    assertEquals(
        List.of(function, function),
        windows.stream().map(window -> window.declaration().name()).collect(Collectors.toList()));

    assertFullRoundTrip(query, BOOLEAN_TABLE);
  }

  static Stream<Arguments> substraitBooleanAggregates() {
    return Stream.of(
        Arguments.of("bool_and", SqlLibraryOperators.BOOL_AND),
        Arguments.of("bool_or", SqlLibraryOperators.BOOL_OR));
  }

  @ParameterizedTest
  @MethodSource("substraitBooleanAggregates")
  void substraitBooleanAggregateConvertsToCalcite(String function, SqlAggFunction expected) {
    NamedScan scan =
        sb.namedScan(List.of("t"), List.of("k", "b", "nb"), List.of(R.I32, N.BOOLEAN, R.BOOLEAN));
    for (Aggregate.Grouping grouping : List.of(sb.grouping(scan), sb.grouping(scan, 0))) {
      Aggregate rel =
          Aggregate.builder()
              .input(scan)
              .addGroupings(grouping)
              .addMeasures(
                  booleanAggregate(function, sb.fieldReference(scan, 1)),
                  booleanAggregate(function, sb.fieldReference(scan, 2)))
              .build();

      org.apache.calcite.rel.core.Aggregate calcite =
          assertInstanceOf(
              org.apache.calcite.rel.core.Aggregate.class,
              new SubstraitToCalcite(converterProvider).convert(rel));
      List<SqlAggFunction> calciteFunctions =
          calcite.getAggCallList().stream()
              .map(call -> AggregateFunctions.unwrapBound(call.getAggregation()))
              .collect(Collectors.toList());
      assertEquals(List.of(expected, expected), calciteFunctions);

      assertFullRoundTrip(rel);
    }
  }

  private Aggregate.Measure booleanAggregate(String function, Expression argument) {
    return sb.measure(
        sb.aggregateFn(
            DefaultExtensionCatalog.FUNCTIONS_BOOLEAN, function + ":bool", N.BOOLEAN, argument));
  }
}
