package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.relation.Project;
import io.substrait.relation.Rel;
import io.substrait.type.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.apache.calcite.DataContexts;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ComparisonFunctionsTest extends PlanTestBase {
  static String CREATES =
      "CREATE TABLE numbers (int_a INT, int_b INT, int_c INT, double_a DOUBLE, double_b DOUBLE, double_c DOUBLE)";

  private final ExpressionRexConverter toRex =
      new ExpressionRexConverter(
          typeFactory,
          new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory),
          new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
          TypeConverter.DEFAULT);

  @Test
  void is_true() throws Exception {
    String query = "SELECT ((int_a > int_b) IS TRUE) FROM numbers";
    assertFullRoundTrip(query, CREATES);
  }

  @Test
  void is_false() throws Exception {
    String query = "SELECT ((int_a > int_b) IS FALSE) FROM numbers";
    assertFullRoundTrip(query, CREATES);
  }

  @Test
  void is_not_true() throws Exception {
    String query = "SELECT ((int_a > int_b) IS NOT TRUE) FROM numbers";
    assertFullRoundTrip(query, CREATES);
  }

  @Test
  void is_not_false() throws Exception {
    String query = "SELECT ((int_a > int_b) IS NOT FALSE) FROM numbers";
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @CsvSource({"int_a, int_b", "int_b, int_a", "double_a, double_b", "double_b, double_a"})
  void is_distinct_from(String left, String right) throws Exception {
    String query = String.format("SELECT (%s IS DISTINCT FROM %s) FROM numbers", left, right);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"int_a", "int_b", "double_a", "double_b"})
  void is_distinct_from_null_vs_col(String column) throws Exception {
    String query = String.format("SELECT (NULL IS DISTINCT FROM %s) FROM numbers", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @CsvSource({
    "int_a, int_b, int_c",
    "double_a, double_b, double_c",
    "int_a, int_b",
    "int_a, int_b, double_a",
    "CAST(NULL AS INT), int_a, int_b"
  })
  void least(String args) throws Exception {
    String join_args = String.join(", ", args);
    String query = String.format("SELECT LEAST(%s) FROM numbers", join_args);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @CsvSource({
    "int_a, int_b, int_c",
    "double_a, double_b, double_c",
    "int_a, int_b",
    "int_a, int_b, double_a",
    "CAST(NULL AS INT), int_a, int_b"
  })
  void greatest(String args) throws Exception {
    String join_args = String.join(", ", args);
    String query = String.format("SELECT LEAST(%s) FROM numbers", join_args);
    assertFullRoundTrip(query, CREATES);
  }

  private static Type floatingPoint(String type, boolean nullable) {
    return type.equals("fp32")
        ? Type.withNullability(nullable).FP32
        : Type.withNullability(nullable).FP64;
  }

  private static Expression literal(String type, Double value) {
    if (value == null) {
      return ExpressionCreator.typedNull(floatingPoint(type, true));
    }
    return type.equals("fp32")
        ? ExpressionCreator.fp32(false, value.floatValue())
        : ExpressionCreator.fp64(false, value);
  }

  private Expression.ScalarFunctionInvocation unary(
      String function, String type, Expression argument) {
    return sb.scalarFn(
        DefaultExtensionCatalog.FUNCTIONS_COMPARISON,
        function + ":" + type,
        argument.getType().nullable() ? N.BOOLEAN : R.BOOLEAN,
        argument);
  }

  private Boolean evaluate(Expression expression) {
    RexNode rex = expression.accept(toRex, Context.newContext());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    return ((RexLiteral) reduced.get(0)).getValueAs(Boolean.class);
  }

  private Project projectOverColumns(Type type, Function<Rel, Expression> expression) {
    Rel scan = sb.namedScan(List.of("numbers"), List.of("a", "b"), List.of(type, type));
    return sb.project(input -> List.of(expression.apply(input)), sb.remap(2), scan);
  }

  @ParameterizedTest
  @ValueSource(strings = {"fp32", "fp64"})
  void isNanConvertsToCalciteIsNanAndBack(String type) {
    Project project =
        projectOverColumns(
            floatingPoint(type, true), input -> unary("is_nan", type, sb.fieldReference(input, 0)));
    RexNode rex = project.getExpressions().get(0).accept(toRex, Context.newContext());
    assertEquals(SqlLibraryOperators.IS_NAN, ((RexCall) rex).getOperator());
    assertFullRoundTrip(project);
  }

  @ParameterizedTest
  @ValueSource(strings = {"fp32", "fp64"})
  void isInfiniteConvertsToCalciteIsInfAndBack(String type) {
    Project project =
        projectOverColumns(
            floatingPoint(type, true),
            input -> unary("is_infinite", type, sb.fieldReference(input, 0)));
    RexNode rex = project.getExpressions().get(0).accept(toRex, Context.newContext());
    assertEquals(SqlLibraryOperators.IS_INF, ((RexCall) rex).getOperator());
    assertFullRoundTrip(project);
  }

  @Test
  void isNanAndIsInfRoundTripFromSql() throws Exception {
    assertFullRoundTrip("SELECT IS_NAN(double_a), IS_INF(double_b) FROM numbers", CREATES);
  }

  /**
   * Calcite has no finiteness operator, so is_finite converts to {@code NOT IS_INF(x) AND NOT
   * IS_NAN(x)}, and comes back from Calcite as that expansion.
   */
  @ParameterizedTest
  @ValueSource(strings = {"fp32", "fp64"})
  void isFiniteConvertsToNotInfiniteAndNotNan(String type) {
    Project project =
        projectOverColumns(
            floatingPoint(type, true),
            input -> unary("is_finite", type, sb.fieldReference(input, 0)));
    RexNode rex = project.getExpressions().get(0).accept(toRex, Context.newContext());
    assertEquals("AND(NOT(IS_INF($0)), NOT(IS_NAN($0)))", rex.toString());

    RelNode calcite = substraitToCalcite.convert(project);
    Rel back = SubstraitRelVisitor.convert(calcite, converterProvider);
    Project expected =
        projectOverColumns(
            floatingPoint(type, true),
            input ->
                sb.and(
                    sb.not(unary("is_infinite", type, sb.fieldReference(input, 0))),
                    sb.not(unary("is_nan", type, sb.fieldReference(input, 0)))));
    assertEquals(expected, back);
  }

  @Test
  void isFiniteConvertsFromSql() throws Exception {
    Expression expression = firstExpression("SELECT IS_FINITE(double_a) FROM numbers", CREATES);
    assertEquals(
        "is_finite:fp64",
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, expression)
            .declaration()
            .key());
  }

  @ParameterizedTest
  @CsvSource({
    "is_nan, 1.0, false",
    "is_nan, NaN, true",
    "is_nan, Infinity, false",
    "is_nan, -Infinity, false",
    "is_nan, , ",
    "is_infinite, 1.0, false",
    "is_infinite, NaN, false",
    "is_infinite, Infinity, true",
    "is_infinite, -Infinity, true",
    "is_infinite, , ",
    "is_finite, 1.0, true",
    "is_finite, NaN, false",
    "is_finite, Infinity, false",
    "is_finite, -Infinity, false",
    "is_finite, , "
  })
  void floatingPointClassificationExecutesInCalcite(
      String function, Double value, Boolean expected) {
    for (String type : List.of("fp32", "fp64")) {
      assertEquals(
          expected, evaluate(unary(function, type, literal(type, value))), function + ":" + type);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"i32", "fp64"})
  void nullifConvertsToCalciteNullifAndBack(String type) {
    Type columnType = type.equals("i32") ? N.I32 : N.FP64;
    Project project =
        projectOverColumns(
            columnType,
            input ->
                sb.scalarFn(
                    DefaultExtensionCatalog.FUNCTIONS_COMPARISON,
                    "nullif:any_any",
                    columnType,
                    sb.fieldReference(input, 0),
                    sb.fieldReference(input, 1)));
    RexNode rex = project.getExpressions().get(0).accept(toRex, Context.newContext());
    assertEquals(SqlStdOperatorTable.NULLIF, ((RexCall) rex).getOperator());
    assertFullRoundTrip(project);
  }
}
