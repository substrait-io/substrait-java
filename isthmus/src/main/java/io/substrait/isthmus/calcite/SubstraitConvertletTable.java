package io.substrait.isthmus.calcite;

import io.substrait.isthmus.AggregateFunctions;
import java.util.Map;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql2rel.SqlRexConvertlet;
import org.apache.calcite.sql2rel.SqlRexConvertletTable;
import org.apache.calcite.sql2rel.StandardConvertletTable;
import org.jspecify.annotations.Nullable;

/**
 * Convertlet table for SQL validated against {@link SubstraitOperatorTable}: {@link
 * StandardConvertletTable}, extended to the Substrait variants of Calcite's operators that it
 * converts specially.
 *
 * <p>In a window, {@link StandardConvertletTable} expands Calcite's {@code STDDEV_POP}, {@code
 * STDDEV_SAMP}, {@code VAR_POP} and {@code VAR_SAMP} (and the {@code STDDEV} and {@code VARIANCE}
 * aliases) into {@code SUM} and {@code COUNT} arithmetic at the type the call was validated with.
 * This table does the same for the Substrait variants in {@link AggregateFunctions}, which carry
 * their own return types.
 */
public final class SubstraitConvertletTable implements SqlRexConvertletTable {

  /** Singleton instance of the Substrait convertlet table. */
  public static final SubstraitConvertletTable INSTANCE = new SubstraitConvertletTable();

  private static final Map<SqlOperator, SqlOperator> CALCITE_OPERATORS =
      Map.of(
          AggregateFunctions.STDDEV_POP, SqlStdOperatorTable.STDDEV_POP,
          AggregateFunctions.STDDEV_SAMP, SqlStdOperatorTable.STDDEV_SAMP,
          AggregateFunctions.STDDEV, SqlStdOperatorTable.STDDEV,
          AggregateFunctions.VAR_POP, SqlStdOperatorTable.VAR_POP,
          AggregateFunctions.VAR_SAMP, SqlStdOperatorTable.VAR_SAMP,
          AggregateFunctions.VARIANCE, SqlStdOperatorTable.VARIANCE);

  private SubstraitConvertletTable() {}

  /**
   * Returns the convertlet for a call: for a Substrait variant of a Calcite operator listed above,
   * one that converts the call as a call to the Calcite operator with the same validated type;
   * otherwise the convertlet of {@link StandardConvertletTable}.
   *
   * @param call the call to convert
   * @return the convertlet, or null if there is none
   */
  @Override
  public @Nullable SqlRexConvertlet get(SqlCall call) {
    SqlOperator calciteOperator = CALCITE_OPERATORS.get(call.getOperator());
    if (calciteOperator == null) {
      return StandardConvertletTable.INSTANCE.get(call);
    }
    return (cx, substraitCall) -> {
      SqlCall calciteCall =
          calciteOperator.createCall(
              substraitCall.getFunctionQuantifier(),
              substraitCall.getParserPosition(),
              substraitCall.getOperandList().toArray(new SqlNode[0]));
      cx.getValidator()
          .setValidatedNodeType(calciteCall, cx.getValidator().getValidatedNodeType(substraitCall));
      return cx.convertExpression(calciteCall);
    };
  }
}
