package io.substrait.isthmus.expression;

import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.List;
import org.apache.calcite.rex.RexNode;

/**
 * Associates operands with a matching Substrait function and possible matching function
 * implementations.
 */
class SubstraitFunctionMapping {

  private final String substraitName;
  private final List<RexNode> operands;
  private final List<ScalarFunctionVariant> functions;

  public SubstraitFunctionMapping(
      final String substraitName,
      final List<RexNode> operands,
      final List<ScalarFunctionVariant> functions) {
    this.substraitName = substraitName;
    this.operands = operands;
    this.functions = functions;
  }

  /**
   * Returns a mapping that leaves the call unconverted, for a call that the default lookup would
   * otherwise bind to a function of a different meaning.
   *
   * @return a mapping with no operands and no candidate functions
   */
  static SubstraitFunctionMapping unconverted() {
    return new SubstraitFunctionMapping("", List.of(), List.of());
  }

  /**
   * Returns whether this mapping leaves the call unconverted.
   *
   * @return {@code true} if the mapping has no candidate functions
   */
  boolean isUnconverted() {
    return functions.isEmpty();
  }

  String substraitName() {
    return substraitName;
  }

  List<RexNode> operands() {
    return operands;
  }

  List<ScalarFunctionVariant> functions() {
    return functions;
  }
}
