package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Integer arithmetic options supported by Calcite, for the signed integers of {@code
 * functions_arithmetic} and the unsigned integers of {@code unsigned_integers}.
 */
final class IntegerFunctionOptions implements ScalarFunctionOptionPolicy {
  @Override
  public SqlOperator signatureOperator(RexCall call) {
    return integerCall(call) ? unchecked(call.getOperator()) : call.getOperator();
  }

  static SqlOperator unchecked(SqlOperator operator) {
    if (operator == SqlStdOperatorTable.CHECKED_PLUS) {
      return SqlStdOperatorTable.PLUS;
    }
    if (operator == SqlStdOperatorTable.CHECKED_MINUS) {
      return SqlStdOperatorTable.MINUS;
    }
    if (operator == SqlStdOperatorTable.CHECKED_MULTIPLY) {
      return SqlStdOperatorTable.MULTIPLY;
    }
    if (operator == SqlStdOperatorTable.CHECKED_DIVIDE) {
      return SqlStdOperatorTable.DIVIDE;
    }
    return operator;
  }

  static boolean integerCall(RexCall call) {
    return isInteger(call.getType().getSqlTypeName())
        && call.getOperands().stream().allMatch(arg -> isInteger(arg.getType().getSqlTypeName()));
  }

  private static boolean isInteger(SqlTypeName typeName) {
    return SqlTypeName.INT_TYPES.contains(typeName)
        || SqlTypeName.UNSIGNED_TYPES.contains(typeName);
  }

  private static Binding binding(ScalarFunctionVariant function) {
    List<String> types;
    if (DefaultExtensionCatalog.FUNCTIONS_ARITHMETIC.equals(function.urn())) {
      types = List.of("i8", "i16", "i32", "i64");
    } else if (DefaultExtensionCatalog.UNSIGNED_INTEGERS.equals(function.urn())) {
      types = List.of("u!u8", "u!u16", "u!u32", "u!u64");
    } else {
      return null;
    }
    String name = function.name();
    for (String type : types) {
      if (!function.key().equals(name + ":" + type + "_" + type)) {
        continue;
      }
      // Calcite range-checks the result of plain narrow signed arithmetic when it is not nullable,
      // and of plain unsigned arithmetic always, so neither has a SILENT overflow.
      boolean narrow = type.equals("i8") || type.equals("i16") || type.startsWith("u!");
      switch (name) {
        case "add":
          return new Binding(
              SqlStdOperatorTable.PLUS, SqlStdOperatorTable.CHECKED_PLUS, narrow, false, false);
        case "subtract":
          return new Binding(
              SqlStdOperatorTable.MINUS, SqlStdOperatorTable.CHECKED_MINUS, narrow, false, false);
        case "multiply":
          return new Binding(
              SqlStdOperatorTable.MULTIPLY,
              SqlStdOperatorTable.CHECKED_MULTIPLY,
              narrow,
              false,
              false);
        case "divide":
          return new Binding(
              SqlStdOperatorTable.DIVIDE, SqlStdOperatorTable.CHECKED_DIVIDE, narrow, true, false);
        case "modulus":
          return new Binding(SqlStdOperatorTable.MOD, SqlStdOperatorTable.MOD, false, false, true);
        default:
          return null;
      }
    }
    return null;
  }

  @Override
  public List<FunctionOption> forCall(RexCall call, ScalarFunctionVariant function) {
    Binding binding = binding(function);
    if (binding == null
        || (call.getOperator() != binding.normal && call.getOperator() != binding.checked)) {
      return List.of();
    }
    List<FunctionOption> options = new ArrayList<>();
    // Export follows the actual Rex operator. Conformance-specific preparation may
    // replace a plain operator with a checked equivalent before execution.
    // Plain narrow arithmetic range-checks required results but wraps nullable ones.
    // Planner nullability inference can change that choice, so do not promise a policy.
    if (function.options().containsKey("overflow")
        && (!binding.narrow || call.getOperator() == binding.checked)) {
      String overflow =
          call.getOperator() == binding.checked && !binding.modulus ? "ERROR" : "SILENT";
      options.add(option("overflow", overflow));
    }
    if (binding.divide) {
      options.add(option("on_domain_error", "ERROR"));
      options.add(option("on_division_by_zero", "ERROR"));
    }
    if (binding.modulus) {
      options.add(option("division_type", "TRUNCATE"));
      options.add(option("on_domain_error", "ERROR"));
    }
    return options;
  }

  private static FunctionOption option(String name, String value) {
    return FunctionOption.builder().name(name).addValues(value).build();
  }

  @Override
  public SqlOperator resolve(Expression.ScalarFunctionInvocation expression, SqlOperator operator) {
    Binding binding = binding(expression.declaration());
    if (binding == null) {
      return operator;
    }
    if (operator != binding.normal && operator != binding.checked) {
      if (!expression.options().isEmpty()) {
        throw new UnsupportedOperationException(
            "No integer option policy for Calcite operator " + operator.getName());
      }
      return operator;
    }
    Map<String, String> selected = new LinkedHashMap<>();
    for (FunctionOption option : expression.options()) {
      ScalarFunctionOptionPolicy.requireDeclaredValues(expression, option);
      String name = option.getName().toLowerCase(java.util.Locale.ROOT);
      List<String> supported;
      if (name.equals("overflow")) {
        supported = binding.narrow ? List.of("ERROR") : List.of("SILENT", "ERROR");
      } else if ((binding.divide
              && (name.equals("on_domain_error") || name.equals("on_division_by_zero")))
          || (binding.modulus && name.equals("on_domain_error"))) {
        supported = List.of("ERROR");
      } else if (binding.modulus && name.equals("division_type")) {
        supported = List.of("TRUNCATE");
      } else {
        throw new UnsupportedOperationException("Unsupported integer arithmetic option: " + name);
      }
      String value =
          option.values().stream()
              .map(v -> v.toUpperCase(java.util.Locale.ROOT))
              .filter(supported::contains)
              .findFirst()
              .orElseThrow(
                  () ->
                      new UnsupportedOperationException(
                          "Unsupported integer arithmetic "
                              + name
                              + " preferences: "
                              + option.values()));
      String previous = selected.putIfAbsent(name, value);
      if (previous != null && !previous.equals(value)) {
        throw new UnsupportedOperationException("Conflicting integer arithmetic option: " + name);
      }
    }
    String overflow = selected.get("overflow");
    if (overflow == null) {
      return operator;
    }
    return overflow.equals("ERROR") ? binding.checked : binding.normal;
  }

  private static final class Binding {
    private final SqlOperator normal;
    private final SqlOperator checked;
    private final boolean narrow;
    private final boolean divide;
    private final boolean modulus;

    private Binding(
        SqlOperator normal, SqlOperator checked, boolean narrow, boolean divide, boolean modulus) {
      this.normal = normal;
      this.checked = checked;
      this.narrow = narrow;
      this.divide = divide;
      this.modulus = modulus;
    }
  }
}
