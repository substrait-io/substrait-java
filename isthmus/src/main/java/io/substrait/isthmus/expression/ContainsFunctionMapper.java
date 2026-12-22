package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionArg;
import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/**
 * Imports Substrait contains as the executable Calcite expression {@code POSITION(substring IN
 * input) > 0}, which is true for an empty {@code substring} and null when either argument is null.
 *
 * <p>Calcite has no executable case-sensitive containment operator. {@link StringFunctionOptions}
 * admits only the case-sensitive behavior that {@code POSITION} implements. The expansion is not
 * matched back, so it exports as the equivalent Substrait {@code gt(strpos(input, substring), 0)}.
 */
final class ContainsFunctionMapper implements ScalarFunctionMapper {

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
    if (operator != FunctionMappings.CONTAINS || arguments.size() != 2) {
      return Optional.empty();
    }
    RexNode position =
        rexBuilder.makeCall(SqlStdOperatorTable.POSITION, arguments.get(1), arguments.get(0));
    RexNode contains =
        rexBuilder.makeCall(
            SqlStdOperatorTable.GREATER_THAN,
            position,
            rexBuilder.makeExactLiteral(BigDecimal.ZERO));
    return Optional.of(rexBuilder.ensureType(returnType, contains, true));
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
