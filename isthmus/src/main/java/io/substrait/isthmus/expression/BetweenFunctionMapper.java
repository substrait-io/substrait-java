package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionArg;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/**
 * Imports Substrait {@code between(expression, low, high)} as the Calcite expression {@code
 * expression >= low AND expression <= high}, which is how the Substrait spec defines it.
 *
 * <p>Calcite has no row expression for {@code BETWEEN}: {@link SqlStdOperatorTable#BETWEEN} is
 * always expanded into comparisons before Rex nodes are built, so a {@code BETWEEN} call cannot be
 * executed or converted back to SQL. Calcite never produces such a call. A hand-built call of
 * {@link SqlStdOperatorTable#BETWEEN} exports as {@code between} through the default lookup; this
 * mapper keeps {@link SqlStdOperatorTable#SYMMETRIC_BETWEEN} from doing the same.
 */
final class BetweenFunctionMapper implements ScalarFunctionMapper {
  private static final String BETWEEN_FUNCTION_NAME = "between";
  private final List<ScalarFunctionVariant> betweenFunctions;

  BetweenFunctionMapper(List<ScalarFunctionVariant> functions) {
    // Every declaration the default lookup could bind under the name, whatever its extension.
    betweenFunctions =
        functions.stream()
            .filter(f -> BETWEEN_FUNCTION_NAME.equals(f.name()))
            .collect(Collectors.toUnmodifiableList());
  }

  @Override
  public Optional<SubstraitFunctionMapping> toSubstrait(RexCall call) {
    // Calcite's operator equality compares only class, name and kind, so SYMMETRIC_BETWEEN equals
    // BETWEEN, and the default lookup would export it as the asymmetric Substrait between. Without
    // a between declaration the default lookup has nothing to bind it to.
    if (call.getOperator() == SqlStdOperatorTable.BETWEEN
        || !SqlStdOperatorTable.BETWEEN.equals(call.getOperator())
        || betweenFunctions.isEmpty()) {
      return Optional.empty();
    }
    // A mapping without operands matches no declaration, which leaves the call unconverted.
    return Optional.of(
        new SubstraitFunctionMapping(BETWEEN_FUNCTION_NAME, List.of(), betweenFunctions));
  }

  @Override
  public Optional<RexNode> toCalcite(
      Expression.ScalarFunctionInvocation expression,
      SqlOperator operator,
      List<RexNode> arguments,
      RelDataType returnType,
      RexBuilder rexBuilder) {
    if (operator != SqlStdOperatorTable.BETWEEN) {
      return Optional.empty();
    }
    if (arguments.size() != 3) {
      throw new IllegalArgumentException(
          "between requires 3 arguments but has " + arguments.size());
    }
    RexNode value = arguments.get(0);
    RexNode low =
        rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, value, arguments.get(1));
    RexNode high =
        rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, value, arguments.get(2));
    return Optional.of(
        rexBuilder.makeCall(returnType, SqlStdOperatorTable.AND, List.of(low, high)));
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
