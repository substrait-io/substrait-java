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
 * Imports integer abs with overflow ERROR as the executable Calcite expression {@code CASE WHEN x <
 * 0 THEN CHECKED_UNARY_MINUS(x) ELSE x END}, which raises when {@code x} is the minimum value of
 * its type and is null for a null {@code x}.
 *
 * <p>Calcite has no checked {@code ABS}. The expansion is not matched back, so it exports as the
 * equivalent Substrait if-then over {@code lt} and {@code negate} with overflow ERROR.
 */
final class CheckedAbsFunctionMapper implements ScalarFunctionMapper {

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
    if (operator != UnaryArithmeticOptions.CHECKED_ABS || arguments.size() != 1) {
      return Optional.empty();
    }
    RexNode input = arguments.get(0);
    RexNode zero =
        rexBuilder.makeZeroLiteral(
            rexBuilder.getTypeFactory().createTypeWithNullability(input.getType(), false));
    RexNode negative = rexBuilder.makeCall(SqlStdOperatorTable.LESS_THAN, input, zero);
    RexNode negation = rexBuilder.makeCall(SqlStdOperatorTable.CHECKED_UNARY_MINUS, input);
    RexNode abs =
        rexBuilder.makeCall(
            input.getType(), SqlStdOperatorTable.CASE, List.of(negative, negation, input));
    return Optional.of(rexBuilder.ensureType(returnType, abs, true));
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
