package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionArg;
import io.substrait.extension.DefaultExtensionCatalog;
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
import org.apache.calcite.sql.type.SqlTypeUtil;

/**
 * Maps the sum of two intervals between Calcite's {@code PLUS} and Substrait's {@code
 * add_intervals} function.
 *
 * <p>Calcite adds two intervals with {@code PLUS}, which is already bound to Substrait's {@code
 * add}. A {@code PLUS} call whose operands are both intervals is exported as {@code add_intervals},
 * and an {@code add_intervals} call of {@code functions_datetime}, bound to {@link
 * FunctionMappings#ADD_INTERVALS}, is imported as an executable {@code PLUS} with the call's
 * declared type.
 */
final class AddIntervalsFunctionMapper implements ScalarFunctionMapper {
  private static final String ADD_INTERVALS_FUNCTION_NAME = "add_intervals";
  private final List<ScalarFunctionVariant> addIntervalsFunctions;

  AddIntervalsFunctionMapper(List<ScalarFunctionVariant> functions) {
    this.addIntervalsFunctions =
        functions.stream()
            .filter(
                function ->
                    ADD_INTERVALS_FUNCTION_NAME.equals(function.name())
                        && DefaultExtensionCatalog.FUNCTIONS_DATETIME.equals(function.urn()))
            .collect(Collectors.toUnmodifiableList());
  }

  @Override
  public Optional<SubstraitFunctionMapping> toSubstrait(RexCall call) {
    if (addIntervalsFunctions.isEmpty()
        || !SqlStdOperatorTable.PLUS.equals(call.getOperator())
        || !call.getOperands().stream()
            .allMatch(operand -> SqlTypeUtil.isInterval(operand.getType()))) {
      return Optional.empty();
    }
    return Optional.of(
        new SubstraitFunctionMapping(
            ADD_INTERVALS_FUNCTION_NAME, call.getOperands(), addIntervalsFunctions));
  }

  @Override
  public Optional<RexNode> toCalcite(
      Expression.ScalarFunctionInvocation expression,
      SqlOperator operator,
      List<RexNode> arguments,
      RelDataType returnType,
      RexBuilder rexBuilder) {
    // Another extension's add_intervals keeps its own operator rather than becoming a sum.
    if (operator != FunctionMappings.ADD_INTERVALS
        || !DefaultExtensionCatalog.FUNCTIONS_DATETIME.equals(expression.declaration().urn())) {
      return Optional.empty();
    }
    return Optional.of(rexBuilder.makeCall(returnType, SqlStdOperatorTable.PLUS, arguments));
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
