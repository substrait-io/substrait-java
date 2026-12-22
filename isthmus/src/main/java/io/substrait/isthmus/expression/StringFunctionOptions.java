package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/** The spec v0.103.0 string options supported by the corresponding Calcite operators. */
final class StringFunctionOptions implements ScalarFunctionOptionPolicy {
  private static final Map<String, Binding> BINDINGS =
      Map.of(
          "concat",
              new Binding(
                      "null_handling",
                      "ACCEPT_NULLS",
                      Set.of(SqlStdOperatorTable.CONCAT, SqlLibraryOperators.CONCAT_FUNCTION))
                  .or("IGNORE_NULLS", SqlLibraryOperators.CONCAT_FUNCTION_WITH_NULL),
          "like",
              new Binding("case_sensitivity", "CASE_SENSITIVE", Set.of(SqlStdOperatorTable.LIKE)),
          "replace",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlStdOperatorTable.REPLACE)),
          "starts_with",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlLibraryOperators.STARTS_WITH)),
          "ends_with",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlLibraryOperators.ENDS_WITH)),
          "strpos",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlStdOperatorTable.POSITION)),
          "substring",
              new Binding(
                      "negative_start", "LEFT_OF_BEGINNING", Set.of(SqlStdOperatorTable.SUBSTRING))
                  .or("WRAP_FROM_END", SqlLibraryOperators.SUBSTR_BIG_QUERY),
          "lower", new Binding("char_set", "UTF8", Set.of(SqlStdOperatorTable.LOWER)),
          "upper", new Binding("char_set", "UTF8", Set.of(SqlStdOperatorTable.UPPER)),
          "initcap", new Binding("char_set", null, Set.of(SqlStdOperatorTable.INITCAP)));

  // The operators for other option values bind through the signature of the mapped operator.
  // Calcite's SUBSTR with BigQuery semantics counts a negative start from the end.
  private static final Map<SqlOperator, SqlOperator> SIGNATURE_OPERATORS =
      Map.of(
          SqlLibraryOperators.CONCAT_FUNCTION_WITH_NULL, SqlLibraryOperators.CONCAT_FUNCTION,
          SqlLibraryOperators.SUBSTR_BIG_QUERY, SqlStdOperatorTable.SUBSTRING);

  @Override
  public SqlOperator signatureOperator(RexCall call) {
    return SIGNATURE_OPERATORS.getOrDefault(call.getOperator(), call.getOperator());
  }

  @Override
  public List<FunctionOption> forCall(RexCall call, ScalarFunctionVariant function) {
    Binding binding = binding(function);
    String value = binding == null ? null : binding.valueOf(call.getOperator());
    if (value == null) {
      return List.of();
    }
    // An omitted option lets a consumer choose any supported behavior. Emit the one
    // the producer's Calcite operator actually implements instead of a YAML default.
    return List.of(FunctionOption.builder().name(binding.name()).addValues(value).build());
  }

  @Override
  public SqlOperator resolve(Expression.ScalarFunctionInvocation expression, SqlOperator operator) {
    Binding binding = binding(expression.declaration());
    if (binding == null) {
      return operator;
    }
    if (!expression.options().isEmpty() && !binding.operators().contains(operator)) {
      throw new UnsupportedOperationException(
          "No string option policy for Calcite operator " + operator.getName());
    }
    String selected = null;
    for (FunctionOption option : expression.options()) {
      if (!binding.name().equalsIgnoreCase(option.getName())) {
        throw new UnsupportedOperationException(
            "Unsupported " + expression.declaration().name() + " option: " + option.getName());
      }
      ScalarFunctionOptionPolicy.requireDeclaredValues(expression, option);
      if (binding.value() == null) {
        // The spec lists initcap's charsets without defining ASCII word boundaries.
        throw new UnsupportedOperationException(
            "No established Calcite initcap charset option policy");
      }
      // Preferences name acceptable behaviors, in order. Each operator implements one
      // behavior, so take the operator of the first supported preference and reject when none
      // is supported.
      String value =
          option.values().stream()
              .map(preference -> preference.toUpperCase(Locale.ROOT))
              .filter(binding::supports)
              .findFirst()
              .orElseThrow(
                  () ->
                      new UnsupportedOperationException(
                          "Calcite "
                              + expression.declaration().name()
                              + " supports "
                              + binding.name()
                              + " "
                              + binding.values()
                              + "; preferences: "
                              + option.values()));
      if (selected != null && !selected.equals(value)) {
        throw new UnsupportedOperationException(
            "Conflicting " + expression.declaration().name() + " option: " + option.getName());
      }
      selected = value;
    }
    return selected == null ? operator : binding.operatorFor(selected, operator);
  }

  private static Binding binding(ScalarFunctionVariant function) {
    return DefaultExtensionCatalog.FUNCTIONS_STRING.equals(function.urn())
        ? BINDINGS.get(function.name())
        : null;
  }

  /**
   * The option of one function, the value its mapped operators implement and the operators that
   * implement other values.
   */
  private static final class Binding {
    private final String name;
    private final String value;
    private final Set<SqlOperator> operators;
    private final Map<String, SqlOperator> alternatives;

    private Binding(String name, String value, Set<SqlOperator> operators) {
      this(name, value, operators, Map.of());
    }

    private Binding(
        String name,
        String value,
        Set<SqlOperator> operators,
        Map<String, SqlOperator> alternatives) {
      this.name = name;
      this.value = value;
      this.operators = operators;
      this.alternatives = alternatives;
    }

    /** Returns a binding that also implements {@code value} with {@code operator}. */
    private Binding or(String value, SqlOperator operator) {
      Map<String, SqlOperator> extended = new LinkedHashMap<>(alternatives);
      extended.put(value, operator);
      return new Binding(name, this.value, operators, extended);
    }

    private String name() {
      return name;
    }

    private String value() {
      return value;
    }

    private Set<SqlOperator> operators() {
      return operators;
    }

    private List<String> values() {
      List<String> values = new ArrayList<>();
      values.add(value);
      values.addAll(alternatives.keySet());
      return values;
    }

    private boolean supports(String value) {
      return value.equals(this.value) || alternatives.containsKey(value);
    }

    /** Returns the value that {@code operator} implements, or {@code null} if it is not bound. */
    private String valueOf(SqlOperator operator) {
      if (value != null && operators.contains(operator)) {
        return value;
      }
      return alternatives.entrySet().stream()
          .filter(entry -> entry.getValue() == operator)
          .map(Map.Entry::getKey)
          .findFirst()
          .orElse(null);
    }

    /**
     * Returns the operator that implements a supported {@code value} in place of {@code mapped}.
     */
    private SqlOperator operatorFor(String value, SqlOperator mapped) {
      return value.equals(this.value) ? mapped : alternatives.get(value);
    }
  }
}
