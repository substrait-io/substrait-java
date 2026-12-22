package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionArg;
import java.util.List;
import java.util.Optional;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/**
 * Imports Substrait and_not as the executable Calcite expression {@code a AND NOT b}, whose
 * three-valued logic gives the Kleene results that the Substrait function defines.
 *
 * <p>Calcite has no executable and-not operator. The expansion is not matched back, so it exports
 * as the equivalent Substrait {@code and(a, not(b))}.
 */
final class AndNotFunctionMapper implements ScalarFunctionMapper {

  @Override
  public Optional<SubstraitFunctionMapping> toSubstrait(RexCall call) {
    return Optional.empty();
  }

  @Override
  public Optional<RexNode> toCalcite(
      Expression.ScalarFunctionInvocation expression,
      SqlOperator operator,
      List<RexNode> arguments,
      RelDataType returnType,
      RexBuilder rexBuilder) {
    if (operator != FunctionMappings.AND_NOT || arguments.size() != 2) {
      return Optional.empty();
    }
    RexNode negated = rexBuilder.makeCall(SqlStdOperatorTable.NOT, arguments.get(1));
    return Optional.of(
        rexBuilder.makeCall(
            returnType, SqlStdOperatorTable.AND, List.of(arguments.get(0), negated)));
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
