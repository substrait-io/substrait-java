package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.plan.Plan;
import io.substrait.relation.NamedScan;
import io.substrait.relation.Project;
import io.substrait.type.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.apache.calcite.DataContexts;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

final class ListFunctionTest extends PlanTestBase {

  static final String CREATES = "CREATE TABLE lists (ints INT ARRAY, strs VARCHAR ARRAY)";

  private final ExpressionRexConverter toRex =
      new ExpressionRexConverter(
          typeFactory,
          new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory),
          new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
          TypeConverter.DEFAULT);

  /** List types with the {@code cardinality} result the spec's MIRROR nullability gives them. */
  static Stream<Arguments> cardinalityListTypes() {
    return Stream.of(
        Arguments.of(R.list(R.I32), R.I64),
        Arguments.of(R.list(R.STRING), R.I64),
        Arguments.of(R.list(N.I32), R.I64),
        Arguments.of(N.list(R.I32), N.I64));
  }

  @ParameterizedTest
  @MethodSource("cardinalityListTypes")
  void cardinalityRoundTrip(Type listType, Type outputType) {
    NamedScan table = sb.namedScan(List.of("t"), List.of("list"), List.of(listType));
    Project project =
        sb.project(
            input ->
                List.of(
                    sb.scalarFn(
                        DefaultExtensionCatalog.FUNCTIONS_LIST,
                        "cardinality:list",
                        outputType,
                        sb.fieldReference(input, 0))),
            sb.remap(1),
            table);
    assertFullRoundTrip(project);
  }

  @Test
  void cardinalityConvertsToCalciteCardinality() {
    RexNode rex = cardinality(R.I64, list(1, 2, 3)).accept(toRex, Context.newContext());

    RexCall call = assertInstanceOf(RexCall.class, rex);
    assertEquals(SqlStdOperatorTable.CARDINALITY, call.getOperator());
    // The call keeps the Substrait output type, not Calcite's inferred INTEGER.
    assertEquals(SqlTypeName.BIGINT, call.getType().getSqlTypeName());
  }

  @Test
  void cardinalityFromSql() throws Exception {
    assertFullRoundTrip("SELECT CARDINALITY(ints), CARDINALITY(strs) FROM lists", CREATES);

    Plan plan =
        assertProtoPlanRoundrip(
            "SELECT CARDINALITY(ints) FROM lists", new SqlToSubstrait(), CREATES);
    Project project = assertInstanceOf(Project.class, plan.getRoots().get(0).getInput());
    // The invocation carries the declared i64, cast back to Calcite's INTEGER result.
    Expression.Cast cast = assertInstanceOf(Expression.Cast.class, project.getExpressions().get(0));
    assertEquals(N.I32, cast.getType());
    Expression.ScalarFunctionInvocation call =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, cast.input());
    assertEquals("cardinality:list", call.declaration().key());
    assertEquals(N.I64, call.outputType());
  }

  /**
   * Calcite evaluates the converted call with the spec's results: null elements are counted, and a
   * null list gives null.
   */
  static Stream<Arguments> cardinalityValues() {
    return Stream.of(
        Arguments.of(list(1, 2, 3), R.I64, 3L),
        Arguments.of(list(1, 2, 3, 4, 5), R.I64, 5L),
        Arguments.of(ExpressionCreator.emptyList(false, R.I32), R.I64, 0L),
        Arguments.of(
            ExpressionCreator.list(
                false, ExpressionCreator.i32(false, 1), ExpressionCreator.typedNull(N.I32)),
            R.I64,
            2L),
        Arguments.of(ExpressionCreator.typedNull(N.list(R.I32)), N.I64, null));
  }

  @ParameterizedTest
  @MethodSource("cardinalityValues")
  void cardinalityEvaluates(Expression list, Type outputType, Long expected) {
    RexNode rex = cardinality(outputType, list).accept(toRex, Context.newContext());

    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    RexLiteral result = (RexLiteral) RexUtil.removeNullabilityCast(typeFactory, reduced.get(0));
    if (expected == null) {
      assertTrue(RexLiteral.isNullLiteral(result));
    } else {
      assertEquals(expected, result.getValueAs(Long.class));
    }
  }

  private Expression.ScalarFunctionInvocation cardinality(Type outputType, Expression list) {
    return sb.scalarFn(
        DefaultExtensionCatalog.FUNCTIONS_LIST, "cardinality:list", outputType, list);
  }

  private static Expression list(int... values) {
    return ExpressionCreator.list(
        false,
        Arrays.stream(values).mapToObj(value -> ExpressionCreator.i32(false, value)).toList());
  }
}
