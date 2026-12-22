package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionArg;
import java.util.List;
import java.util.Optional;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/**
 * Imports integer modulus with on_domain_error NULL as the executable Calcite expression {@code
 * CASE WHEN y = 0 THEN NULL ELSE MOD(x, y) END}, which is null for a zero divisor and for a null
 * operand. Its type is the declared result type made nullable.
 *
 * <p>Calcite's {@code MOD} raises for a zero divisor. The expansion is not matched back, so it
 * exports as the equivalent Substrait if-then over {@code equal} and {@code modulus} with
 * on_domain_error ERROR.
 */
final class NullOnZeroModFunctionMapper implements ScalarFunctionMapper {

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
    if (operator != IntegerFunctionOptions.NULL_ON_ZERO_MOD || arguments.size() != 2) {
      return Optional.empty();
    }
    RelDataTypeFactory typeFactory = rexBuilder.getTypeFactory();
    RexNode dividend = arguments.get(0);
    RexNode divisor = arguments.get(1);
    RexNode zero =
        rexBuilder.makeZeroLiteral(typeFactory.createTypeWithNullability(divisor.getType(), false));
    RexNode zeroDivisor = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS, divisor, zero);
    // The remainder is built as the ERROR behaviour builds it; only the zero divisor is guarded.
    RexNode remainder =
        rexBuilder.makeCall(returnType, SqlStdOperatorTable.MOD, List.of(dividend, divisor));
    RelDataType type = typeFactory.createTypeWithNullability(returnType, true);
    return Optional.of(
        rexBuilder.makeCall(
            type,
            SqlStdOperatorTable.CASE,
            List.of(zeroDivisor, rexBuilder.makeNullLiteral(type), remainder)));
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
