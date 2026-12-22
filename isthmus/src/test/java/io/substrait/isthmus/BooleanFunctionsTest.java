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
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class BooleanFunctionsTest extends PlanTestBase {
  static String CREATES = "CREATE TABLE booleans (bool_a BOOLEAN, bool_b BOOLEAN)";

  private final ExpressionRexConverter toRex =
      new ExpressionRexConverter(
          typeFactory,
          new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory),
          new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
          TypeConverter.DEFAULT);

  private static Expression literal(Boolean value) {
    return value == null
        ? ExpressionCreator.typedNull(N.BOOLEAN)
        : ExpressionCreator.bool(false, value);
  }

  private Expression.ScalarFunctionInvocation andNot(Expression a, Expression b) {
    boolean nullable = a.getType().nullable() || b.getType().nullable();
    return sb.scalarFn(
        DefaultExtensionCatalog.FUNCTIONS_BOOLEAN,
        "and_not:bool_bool",
        nullable ? N.BOOLEAN : R.BOOLEAN,
        a,
        b);
  }

  private Project projectOverColumns(Type typeA, Type typeB, Function<Rel, Expression> expression) {
    Rel scan = sb.namedScan(List.of("booleans"), List.of("a", "b"), List.of(typeA, typeB));
    return sb.project(input -> List.of(expression.apply(input)), sb.remap(2), scan);
  }

  private static Type booleanType(boolean nullable) {
    return nullable ? N.BOOLEAN : R.BOOLEAN;
  }

  /**
   * Calcite has no and-not operator, so and_not converts to {@code AND(a, NOT(b))}, typed as the
   * call's output, and comes back from Calcite as {@code and(a, not(b))}.
   */
  @ParameterizedTest
  @CsvSource({"false, false", "false, true", "true, false", "true, true"})
  void andNotConvertsToAndOfNegation(boolean nullableA, boolean nullableB) {
    Type typeA = booleanType(nullableA);
    Type typeB = booleanType(nullableB);
    Project project =
        projectOverColumns(
            typeA,
            typeB,
            input -> andNot(sb.fieldReference(input, 0), sb.fieldReference(input, 1)));
    RexNode rex = project.getExpressions().get(0).accept(toRex, Context.newContext());
    assertEquals("AND($0, NOT($1))", rex.toString());
    assertEquals(nullableA || nullableB, rex.getType().isNullable());

    RelNode calcite = substraitToCalcite.convert(project);
    Rel back = SubstraitRelVisitor.convert(calcite, converterProvider);
    Project expected =
        projectOverColumns(
            typeA,
            typeB,
            input -> sb.and(sb.fieldReference(input, 0), sb.not(sb.fieldReference(input, 1))));
    assertEquals(expected, back);
  }

  @Test
  void andNotConvertsFromSql() throws Exception {
    Expression expression =
        firstExpression("SELECT AND_NOT(bool_a, bool_b) FROM booleans", CREATES);
    assertEquals(
        "and_not:bool_bool",
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, expression)
            .declaration()
            .key());
  }

  /**
   * The Kleene truth table of and_not in functions_boolean.yaml. A required result of a nullable
   * call reduces to a cast to the nullable type, which is removed before reading the value.
   */
  @ParameterizedTest
  @CsvSource({
    "true, false, true",
    "true, true, false",
    "false, true, false",
    "false, false, false",
    "true, , ",
    ", false, ",
    "false, , false",
    ", true, false",
    ", , "
  })
  void andNotExecutesInCalcite(Boolean a, Boolean b, Boolean expected) {
    RexNode rex = andNot(literal(a), literal(b)).accept(toRex, Context.newContext());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    RexLiteral result = (RexLiteral) RexUtil.removeCast(reduced.get(0));
    assertEquals(expected, result.getValueAs(Boolean.class));
  }
}
