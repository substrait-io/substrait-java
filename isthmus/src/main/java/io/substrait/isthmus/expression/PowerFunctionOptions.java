package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.List;
import java.util.Locale;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;

/** Power options supported by Calcite's POWER, which evaluates {@link Math#pow} on doubles. */
final class PowerFunctionOptions implements ScalarFunctionOptionPolicy {

  private static boolean decimal(ScalarFunctionVariant function) {
    return DefaultExtensionCatalog.FUNCTIONS_ARITHMETIC_DECIMAL.equals(function.urn())
        && function.key().equals("power:dec_dec");
  }

  private static boolean integer(ScalarFunctionVariant function) {
    return DefaultExtensionCatalog.FUNCTIONS_ARITHMETIC.equals(function.urn())
        && function.key().equals("power:i64_i64");
  }

  @Override
  public List<FunctionOption> forCall(RexCall call, ScalarFunctionVariant function) {
    if (!decimal(function)
        || call.getOperator() != SqlStdOperatorTable.POWER
        || call.getType().getSqlTypeName() != SqlTypeName.DOUBLE) {
      return List.of();
    }
    // A double result never raises: it overflows to infinity, and a complex result is NaN.
    return List.of(option("overflow", "SILENT"), option("complex_number_result", "NAN"));
  }

  private static FunctionOption option(String name, String value) {
    return FunctionOption.builder().name(name).addValues(value).build();
  }

  @Override
  public SqlOperator resolve(Expression.ScalarFunctionInvocation expression, SqlOperator selected) {
    boolean decimal = decimal(expression.declaration());
    if ((!decimal && !integer(expression.declaration())) || expression.options().isEmpty()) {
      return selected;
    }
    if (selected != SqlStdOperatorTable.POWER) {
      throw new UnsupportedOperationException(
          "No power option policy for Calcite operator " + selected.getName());
    }
    for (FunctionOption option : expression.options()) {
      ScalarFunctionOptionPolicy.requireDeclaredValues(expression, option);
      String name = option.getName().toLowerCase(Locale.ROOT);
      List<String> supported;
      if (decimal && name.equals("overflow")) {
        supported = List.of("SILENT");
      } else if (decimal && name.equals("complex_number_result")) {
        supported = List.of("NAN");
      } else {
        // An integer result is narrowed from the double result. That conversion raises for a
        // required result and saturates for a nullable one, and planner nullability inference can
        // change which applies, so no overflow behavior can be promised.
        supported = List.of();
      }
      if (option.values().stream()
          .map(v -> v.toUpperCase(Locale.ROOT))
          .noneMatch(supported::contains)) {
        throw new UnsupportedOperationException(
            "Unsupported power " + name + " preferences: " + option.values());
      }
    }
    return selected;
  }
}
