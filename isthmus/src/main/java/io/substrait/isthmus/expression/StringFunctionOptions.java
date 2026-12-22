package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;

/** The spec v0.103.0 string options supported by the corresponding Calcite operators. */
final class StringFunctionOptions implements ScalarFunctionOptionPolicy {
  private static final Map<String, Binding> BINDINGS =
      Map.ofEntries(
          Map.entry(
              "concat",
              new Binding(
                  "null_handling",
                  "ACCEPT_NULLS",
                  Set.of(SqlStdOperatorTable.CONCAT, SqlLibraryOperators.CONCAT_FUNCTION))),
          Map.entry(
              "like",
              new Binding("case_sensitivity", "CASE_SENSITIVE", Set.of(SqlStdOperatorTable.LIKE))),
          Map.entry(
              "replace",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlStdOperatorTable.REPLACE))),
          // Calcite compiles the pattern with java.util.regex.Pattern and no flags. Calcite's
          // operator equality makes this set hold REGEXP_REPLACE_5 too.
          Map.entry(
              "regexp_replace",
              new Binding(
                  List.of(
                      Map.entry("case_sensitivity", "CASE_SENSITIVE"),
                      Map.entry("multiline", "MULTILINE_DISABLED"),
                      Map.entry("dotall", "DOTALL_DISABLED")),
                  Set.of(SqlLibraryOperators.REGEXP_REPLACE_3))),
          Map.entry(
              "starts_with",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlLibraryOperators.STARTS_WITH))),
          Map.entry(
              "ends_with",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlLibraryOperators.ENDS_WITH))),
          Map.entry(
              "strpos",
              new Binding(
                  "case_sensitivity", "CASE_SENSITIVE", Set.of(SqlStdOperatorTable.POSITION))),
          Map.entry(
              "substring",
              new Binding(
                  "negative_start", "LEFT_OF_BEGINNING", Set.of(SqlStdOperatorTable.SUBSTRING))),
          Map.entry("lower", new Binding("char_set", "UTF8", Set.of(SqlStdOperatorTable.LOWER))),
          Map.entry("upper", new Binding("char_set", "UTF8", Set.of(SqlStdOperatorTable.UPPER))),
          Map.entry("initcap", new Binding("char_set", null, Set.of(SqlStdOperatorTable.INITCAP))));

  @Override
  public List<FunctionOption> forCall(RexCall call, ScalarFunctionVariant function) {
    Binding binding = binding(function);
    if (binding == null || !binding.operators().contains(call.getOperator())) {
      return List.of();
    }
    // An omitted option lets a consumer choose any supported behavior. Emit the one
    // the producer's Calcite operator actually implements instead of a YAML default.
    return binding.options().stream()
        .filter(option -> option.getValue() != null)
        .map(
            option ->
                FunctionOption.builder().name(option.getKey()).addValues(option.getValue()).build())
        .collect(Collectors.toList());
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
    for (FunctionOption option : expression.options()) {
      Map.Entry<String, String> bound =
          binding.options().stream()
              .filter(candidate -> candidate.getKey().equalsIgnoreCase(option.getName()))
              .findFirst()
              .orElseThrow(
                  () ->
                      new UnsupportedOperationException(
                          "Unsupported "
                              + expression.declaration().name()
                              + " option: "
                              + option.getName()));
      ScalarFunctionOptionPolicy.requireDeclaredValues(expression, option);
      if (bound.getValue() == null) {
        // The spec lists initcap's charsets without defining ASCII word boundaries.
        throw new UnsupportedOperationException(
            "No established Calcite initcap charset option policy");
      }
      // Preferences name acceptable behaviors, in order. These operators implement one
      // behavior each, so skip other preferences and reject when none is supported.
      if (option.values().stream().noneMatch(bound.getValue()::equalsIgnoreCase)) {
        throw new UnsupportedOperationException(
            "Calcite "
                + expression.declaration().name()
                + " requires "
                + bound.getKey()
                + " "
                + bound.getValue()
                + "; preferences: "
                + option.values());
      }
    }
    return operator;
  }

  private static Binding binding(ScalarFunctionVariant function) {
    return DefaultExtensionCatalog.FUNCTIONS_STRING.equals(function.urn())
        ? BINDINGS.get(function.name())
        : null;
  }

  private static final class Binding {
    /** Each bound option's name and the one value these operators implement, in export order. */
    private final List<Map.Entry<String, String>> options;

    private final Set<SqlOperator> operators;

    /** Binds one option; a null value means the option has no established policy. */
    private Binding(String name, String value, Set<SqlOperator> operators) {
      this(List.of(new AbstractMap.SimpleImmutableEntry<>(name, value)), operators);
    }

    private Binding(List<Map.Entry<String, String>> options, Set<SqlOperator> operators) {
      this.options = options;
      this.operators = operators;
    }

    private List<Map.Entry<String, String>> options() {
      return options;
    }

    private Set<SqlOperator> operators() {
      return operators;
    }
  }
}
