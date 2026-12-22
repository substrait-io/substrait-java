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
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/**
 * Imports Substrait is_finite as the executable Calcite expression {@code NOT IS_INF(x) AND NOT
 * IS_NAN(x)}, which is null for a null {@code x} and false for NaN and both infinities.
 *
 * <p>Calcite has no executable finiteness operator. The expansion is not matched back, so it
 * exports as the equivalent Substrait {@code and(not(is_infinite(x)), not(is_nan(x)))}.
 */
final class IsFiniteFunctionMapper implements ScalarFunctionMapper {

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
    if (operator != FunctionMappings.IS_FINITE || arguments.size() != 1) {
      return Optional.empty();
    }
    RexNode input = arguments.get(0);
    RexNode finite =
        rexBuilder.makeCall(
            SqlStdOperatorTable.AND,
            rexBuilder.makeCall(
                SqlStdOperatorTable.NOT, rexBuilder.makeCall(SqlLibraryOperators.IS_INF, input)),
            rexBuilder.makeCall(
                SqlStdOperatorTable.NOT, rexBuilder.makeCall(SqlLibraryOperators.IS_NAN, input)));
    return Optional.of(rexBuilder.ensureType(returnType, finite, true));
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
