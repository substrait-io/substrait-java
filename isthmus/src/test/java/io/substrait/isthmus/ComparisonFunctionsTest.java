package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.CallConverters;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.type.TypeCreator;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.calcite.DataContexts;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ComparisonFunctionsTest extends PlanTestBase {
  static String CREATES =
      "CREATE TABLE numbers (int_a INT, int_b INT, int_c INT, double_a DOUBLE, double_b DOUBLE, double_c DOUBLE)";

  private final ScalarFunctionConverter scalarFnConverter =
      new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory);
  private final WindowFunctionConverter windowFnConverter =
      new WindowFunctionConverter(extensions.windowFunctions(), typeFactory);
  private final ExpressionRexConverter toRex =
      new ExpressionRexConverter(
          typeFactory, scalarFnConverter, windowFnConverter, TypeConverter.DEFAULT);
  private final RexExpressionConverter fromRex =
      new RexExpressionConverter(
          null,
          Stream.concat(
                  CallConverters.defaults(TypeConverter.DEFAULT).stream(),
                  Stream.of(scalarFnConverter))
              .toList(),
          windowFnConverter,
          TypeConverter.DEFAULT);

  private static Expression i32(Integer value) {
    return value == null
        ? ExpressionCreator.typedNull(TypeCreator.NULLABLE.I32)
        : ExpressionCreator.i32(false, value);
  }

  private Expression.ScalarFunctionInvocation between(Integer value, Integer low, Integer high) {
    boolean nullable = value == null || low == null || high == null;
    return sb.scalarFn(
        DefaultExtensionCatalog.FUNCTIONS_COMPARISON,
        "between:any_any_any",
        nullable ? TypeCreator.NULLABLE.BOOLEAN : TypeCreator.REQUIRED.BOOLEAN,
        i32(value),
        i32(low),
        i32(high));
  }

  @Test
  void betweenConvertsToCalciteAsInclusiveRange() {
    RexNode rex = between(5, 0, 127).accept(toRex, Context.newContext());
    assertEquals("AND(>=(5, 0), <=(5, 127))", rex.toString());
    assertEquals(typeFactory.createSqlType(SqlTypeName.BOOLEAN), rex.getType());
  }

  @Test
  void betweenConvertsBackToSubstraitAsAndOfGteAndLte() {
    RexNode rex = between(5, 0, 127).accept(toRex, Context.newContext());
    Expression.ScalarFunctionInvocation and =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, rex.accept(fromRex));
    assertEquals("and:bool", and.declaration().key());
    List<String> comparisons =
        and.arguments().stream()
            .map(
                argument ->
                    assertInstanceOf(Expression.ScalarFunctionInvocation.class, argument)
                        .declaration()
                        .key())
            .toList();
    assertEquals(List.of("gte:any_any", "lte:any_any"), comparisons);
  }

  /** Calcite never builds a BETWEEN call itself, but a hand-built one exports as between. */
  @Test
  void calciteBetweenConvertsToSubstraitBetween() {
    RexBuilder rex = creator.rex();
    RexNode call =
        rex.makeCall(
            SqlStdOperatorTable.BETWEEN,
            rex.makeExactLiteral(BigDecimal.valueOf(5)),
            rex.makeExactLiteral(BigDecimal.ZERO),
            rex.makeExactLiteral(BigDecimal.valueOf(127)));
    Expression.ScalarFunctionInvocation between =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, call.accept(fromRex));
    assertEquals("between:any_any_any", between.declaration().key());
    assertEquals(List.of(i32(5), i32(0), i32(127)), between.arguments());
  }

  /**
   * Calcite's operator equality makes SYMMETRIC_BETWEEN equal BETWEEN, but it is true for {@code 5
   * BETWEEN SYMMETRIC 127 AND 0}, where the asymmetric Substrait between is false.
   */
  @Test
  void calciteSymmetricBetweenIsNotConverted() {
    RexBuilder rex = creator.rex();
    RexNode call =
        rex.makeCall(
            SqlStdOperatorTable.SYMMETRIC_BETWEEN,
            rex.makeExactLiteral(BigDecimal.valueOf(5)),
            rex.makeExactLiteral(BigDecimal.valueOf(127)),
            rex.makeExactLiteral(BigDecimal.ZERO));
    assertThrows(IllegalArgumentException.class, () -> call.accept(fromRex));
  }

  /**
   * SYMMETRIC_BETWEEN is rejected whatever the catalog holds, including a catalog whose only
   * between is not the comparison extension's, and one whose between takes no arguments and so
   * could match a call with its operands dropped.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "[{name: x, value: any1}, {name: low, value: any1}, {name: high, value: any1}]",
        "[]"
      })
  void calciteSymmetricBetweenIsNotConvertedToOtherBetween(String args) {
    SimpleExtension.ExtensionCollection otherBetween =
        SimpleExtension.load(
            String.join(
                "\n",
                "%YAML 1.2",
                "---",
                "urn: extension:test:other_between",
                "scalar_functions:",
                "  - name: between",
                "    impls:",
                "      - args: " + args,
                "        return: boolean"));
    ScalarFunctionConverter otherScalarFnConverter =
        new ScalarFunctionConverter(otherBetween.scalarFunctions(), typeFactory);
    RexExpressionConverter otherFromRex =
        new RexExpressionConverter(
            null,
            List.of(otherScalarFnConverter),
            new WindowFunctionConverter(otherBetween.windowFunctions(), typeFactory),
            TypeConverter.DEFAULT);
    RexBuilder rex = creator.rex();
    RexNode call =
        rex.makeCall(
            SqlStdOperatorTable.SYMMETRIC_BETWEEN,
            rex.makeExactLiteral(BigDecimal.valueOf(5)),
            rex.makeExactLiteral(BigDecimal.valueOf(127)),
            rex.makeExactLiteral(BigDecimal.ZERO));
    assertThrows(IllegalArgumentException.class, () -> call.accept(otherFromRex));
  }

  @Test
  void betweenWithoutThreeArgumentsIsRejected() {
    Expression.ScalarFunctionInvocation twoArguments =
        sb.scalarFn(
            DefaultExtensionCatalog.FUNCTIONS_COMPARISON,
            "between:any_any_any",
            TypeCreator.REQUIRED.BOOLEAN,
            i32(5),
            i32(0));
    assertThrows(
        IllegalArgumentException.class, () -> twoArguments.accept(toRex, Context.newContext()));
  }

  /** Expected results follow the spec: {@code and(gte(expression, low), lte(expression, high))}. */
  @ParameterizedTest
  @CsvSource({
    "5, 0, 127, true",
    "2, 1, 2, true",
    "2, 2, 3, true",
    "2, 3, 1, false",
    "5, , 3, false",
    "5, 7, , false",
    "5, , 7, ",
    "5, 3, , ",
    ", 0, 127, "
  })
  void betweenEvaluatesAsSpecified(Integer value, Integer low, Integer high, Boolean expected) {
    RexNode rex = between(value, low, high).accept(toRex, Context.newContext());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    // A non-null result of a nullable call comes back wrapped in a nullability cast.
    RexNode result = RexUtil.removeNullabilityCast(typeFactory, reduced.get(0));
    assertEquals(expected, assertInstanceOf(RexLiteral.class, result).getValueAs(Boolean.class));
  }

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
}
