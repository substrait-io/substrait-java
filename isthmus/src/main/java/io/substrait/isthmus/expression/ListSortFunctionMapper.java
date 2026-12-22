package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionArg;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;

/**
 * Maps the list function {@code sort} to Calcite's {@code SORT_ARRAY(array[, ascendingOrder])},
 * whose order operand carries the {@code direction} option: {@code TRUE} for {@code
 * ASC_NULLS_FIRST} and {@code FALSE} for {@code DESC_NULLS_LAST}. {@link ListFunctionOptions}
 * selects and exports the direction.
 */
final class ListSortFunctionMapper implements ScalarFunctionMapper {
  private final List<ScalarFunctionVariant> sortFunctions;

  ListSortFunctionMapper(List<ScalarFunctionVariant> functions) {
    sortFunctions =
        functions.stream()
            .filter(ListFunctionOptions::isSort)
            .collect(Collectors.toUnmodifiableList());
  }

  @Override
  public Optional<SubstraitFunctionMapping> toSubstrait(RexCall call) {
    // A call whose order is not a boolean literal has no direction to export, and is left
    // unconverted: the sort declaration takes only the list.
    if (call.getOperator() != SqlLibraryOperators.SORT_ARRAY
        || sortFunctions.isEmpty()
        || ListFunctionOptions.ascending(call).isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(
        new SubstraitFunctionMapping("sort", List.of(call.getOperands().get(0)), sortFunctions));
  }

  @Override
  public Optional<RexNode> toCalcite(
      Expression.ScalarFunctionInvocation expression,
      SqlOperator operator,
      List<RexNode> arguments,
      RelDataType returnType,
      RexBuilder rexBuilder) {
    if (operator != SqlLibraryOperators.SORT_ARRAY
        || !ListFunctionOptions.isSort(expression.declaration())
        || arguments.size() != 1) {
      return Optional.empty();
    }
    return ListFunctionOptions.ascending(expression)
        .map(
            ascending ->
                rexBuilder.makeCall(
                    returnType,
                    SqlLibraryOperators.SORT_ARRAY,
                    List.of(arguments.get(0), rexBuilder.makeLiteral(ascending))));
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
