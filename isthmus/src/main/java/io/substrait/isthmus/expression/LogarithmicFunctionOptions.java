package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.List;
import java.util.Locale;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/**
 * Logarithm options supported by Calcite's LN, LOG10 and LOG2. LN and LOG10 raise an error for a
 * zero or negative argument; LOG2 returns null for one, which only a nullable result can hold.
 */
final class LogarithmicFunctionOptions implements ScalarFunctionOptionPolicy {

  private static SqlOperator operator(ScalarFunctionVariant function) {
    if (!DefaultExtensionCatalog.FUNCTIONS_LOGARITHMIC.equals(function.urn())) {
      return null;
    }
    switch (function.name()) {
      case "ln":
        return SqlStdOperatorTable.LN;
      case "log10":
        return SqlStdOperatorTable.LOG10;
      case "log2":
        return SqlLibraryOperators.LOG2;
      default:
        return null;
    }
  }

  private static boolean nullForNonPositive(SqlOperator operator) {
    return operator == SqlLibraryOperators.LOG2;
  }

  @Override
  public List<FunctionOption> forCall(RexCall call, ScalarFunctionVariant function) {
    SqlOperator operator = operator(function);
    if (operator == null || call.getOperator() != operator) {
      return List.of();
    }
    if (nullForNonPositive(operator)) {
      // Null at zero is none of the on_log_zero behaviors, so that option is not exported.
      return call.getType().isNullable() ? List.of(option("on_domain_error", "NULL")) : List.of();
    }
    return List.of(option("on_domain_error", "ERROR"), option("on_log_zero", "ERROR"));
  }

  private static FunctionOption option(String name, String value) {
    return FunctionOption.builder().name(name).addValues(value).build();
  }

  @Override
  public SqlOperator resolve(Expression.ScalarFunctionInvocation expression, SqlOperator selected) {
    SqlOperator nativeOperator = operator(expression.declaration());
    if (nativeOperator == null || expression.options().isEmpty()) {
      return selected;
    }
    if (selected != nativeOperator) {
      throw new UnsupportedOperationException(
          "No logarithmic option policy for Calcite operator " + selected.getName());
    }
    for (FunctionOption option : expression.options()) {
      ScalarFunctionOptionPolicy.requireDeclaredValues(expression, option);
      String name = option.getName().toLowerCase(Locale.ROOT);
      List<String> supported;
      if (name.equals("on_domain_error") && !nullForNonPositive(nativeOperator)) {
        supported = List.of("ERROR");
      } else if (name.equals("on_domain_error") && expression.outputType().nullable()) {
        supported = List.of("NULL");
      } else if (name.equals("on_log_zero") && !nullForNonPositive(nativeOperator)) {
        supported = List.of("ERROR");
      } else {
        // A required LOG2 result cannot hold null. Calcite divides two Math.log results, even for
        // LN, so no rounding mode is guaranteed.
        supported = List.of();
      }
      if (option.values().stream()
          .map(v -> v.toUpperCase(Locale.ROOT))
          .noneMatch(supported::contains)) {
        throw new UnsupportedOperationException(
            "Unsupported logarithmic "
                + expression.declaration().name()
                + " "
                + name
                + " preferences: "
                + option.values());
      }
    }
    return selected;
  }
}
