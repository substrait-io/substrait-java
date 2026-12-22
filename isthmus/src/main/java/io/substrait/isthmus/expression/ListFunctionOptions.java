package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * The {@code direction} option of the list function {@code sort}, as Calcite's {@link
 * SqlLibraryOperators#SORT_ARRAY} implements it: ascending with nulls first, or descending with
 * nulls last.
 */
final class ListFunctionOptions implements ScalarFunctionOptionPolicy {
  static final String DIRECTION = "direction";
  static final String ASC_NULLS_FIRST = "ASC_NULLS_FIRST";
  static final String DESC_NULLS_LAST = "DESC_NULLS_LAST";

  static boolean isSort(ScalarFunctionVariant function) {
    return DefaultExtensionCatalog.FUNCTIONS_LIST.equals(function.urn())
        && function.name().equals("sort");
  }

  /**
   * Returns the sort order that the call's {@code direction} preferences select.
   *
   * @param expression a {@code sort} invocation
   * @return {@code true} for ascending, {@code false} for descending, or empty without the option
   * @throws UnsupportedOperationException if no preference is a direction SORT_ARRAY implements
   */
  static Optional<Boolean> ascending(Expression.ScalarFunctionInvocation expression) {
    Boolean ascending = null;
    for (FunctionOption option : expression.options()) {
      if (!DIRECTION.equalsIgnoreCase(option.getName())) {
        throw new UnsupportedOperationException("Unsupported sort option: " + option.getName());
      }
      ScalarFunctionOptionPolicy.requireDeclaredValues(expression, option);
      String value =
          option.values().stream()
              .map(v -> v.toUpperCase(Locale.ROOT))
              .filter(v -> v.equals(ASC_NULLS_FIRST) || v.equals(DESC_NULLS_LAST))
              .findFirst()
              .orElseThrow(
                  () ->
                      new UnsupportedOperationException(
                          "Unsupported sort direction preferences: " + option.values()));
      boolean selected = value.equals(ASC_NULLS_FIRST);
      if (ascending != null && ascending != selected) {
        throw new UnsupportedOperationException("Conflicting sort option: direction");
      }
      ascending = selected;
    }
    return Optional.ofNullable(ascending);
  }

  /**
   * Returns the sort order of a SORT_ARRAY call, which sorts ascending without its second operand.
   *
   * @param call a SORT_ARRAY call
   * @return the order, or empty when the second operand is not a non-null boolean literal
   */
  static Optional<Boolean> ascending(RexCall call) {
    if (call.getOperands().size() == 1) {
      return Optional.of(true);
    }
    if (call.getOperands().size() != 2) {
      return Optional.empty();
    }
    RexNode order = call.getOperands().get(1);
    if (!(order instanceof RexLiteral) || order.getType().getSqlTypeName() != SqlTypeName.BOOLEAN) {
      return Optional.empty();
    }
    return Optional.ofNullable(((RexLiteral) order).getValueAs(Boolean.class));
  }

  @Override
  public List<FunctionOption> forCall(RexCall call, ScalarFunctionVariant function) {
    if (!isSort(function) || call.getOperator() != SqlLibraryOperators.SORT_ARRAY) {
      return List.of();
    }
    return ascending(call)
        .map(
            ascending ->
                FunctionOption.builder()
                    .name(DIRECTION)
                    .addValues(ascending ? ASC_NULLS_FIRST : DESC_NULLS_LAST)
                    .build())
        .stream()
        .collect(Collectors.toList());
  }

  @Override
  public SqlOperator resolve(Expression.ScalarFunctionInvocation expression, SqlOperator selected) {
    if (!isSort(expression.declaration()) || expression.options().isEmpty()) {
      return selected;
    }
    if (selected != SqlLibraryOperators.SORT_ARRAY) {
      throw new UnsupportedOperationException(
          "No list option policy for Calcite operator " + selected.getName());
    }
    ascending(expression);
    return selected;
  }
}
