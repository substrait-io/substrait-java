package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionArg;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Maps Substrait {@code regexp_replace} to Calcite's {@code REGEXP_REPLACE_3} (replace every match)
 * and {@code REGEXP_REPLACE_5} (from a 1-based position, replace one occurrence, or every match for
 * occurrence 0), by argument count.
 *
 * <p>The reverse lookup selects one Calcite operator per Substrait function name, so both forms
 * resolve to {@link SqlLibraryOperators#REGEXP_REPLACE_3}, the operator mapped in {@link
 * FunctionMappings#SCALAR_SIGS}; this mapper builds the 5-argument form with {@code
 * REGEXP_REPLACE_5}, whose position and occurrence Calcite executes only as {@code INTEGER}, and
 * exports them as {@code i64} again. In the other direction it offers only the declarations of the
 * call's arity: signature matching does not compare argument counts, and could otherwise bind a
 * 3-argument call whose operands need coercion, such as character literals, to the 5-argument
 * declaration. It converts no other REGEXP_REPLACE variant.
 */
final class RegexpReplaceFunctionMapper implements ScalarFunctionMapper {
  private static final String regexpReplaceFunctionName = "regexp_replace";
  private final List<ScalarFunctionVariant> regexpReplaceFunctions;
  private final RexBuilder rexBuilder;

  RegexpReplaceFunctionMapper(
      List<ScalarFunctionVariant> functions, RelDataTypeFactory typeFactory) {
    rexBuilder = new RexBuilder(typeFactory);
    regexpReplaceFunctions =
        functions.stream()
            .filter(
                f ->
                    regexpReplaceFunctionName.equals(f.name())
                        && DefaultExtensionCatalog.FUNCTIONS_STRING.equals(f.urn()))
            .collect(Collectors.toUnmodifiableList());
  }

  @Override
  public Optional<SubstraitFunctionMapping> toSubstrait(RexCall call) {
    // Calcite's operator equality compares only class, name and kind, so every REGEXP_REPLACE
    // variant equals REGEXP_REPLACE_3.
    if (!SqlLibraryOperators.REGEXP_REPLACE_3.equals(call.op) || regexpReplaceFunctions.isEmpty()) {
      return Optional.empty();
    }
    int arity = call.getOperands().size();
    List<ScalarFunctionVariant> candidates =
        regexpReplaceFunctions.stream()
            .filter(f -> f.getRange().within(arity))
            .collect(Collectors.toUnmodifiableList());
    if ((call.op != SqlLibraryOperators.REGEXP_REPLACE_3
            && call.op != SqlLibraryOperators.REGEXP_REPLACE_5)
        || candidates.isEmpty()) {
      // The default lookup would export the other variants, such as PostgreSQL's replace-first
      // form, as regexp_replace. A mapping without operands matches no declaration, which leaves
      // the call unconverted.
      return Optional.of(
          new SubstraitFunctionMapping(
              regexpReplaceFunctionName, List.of(), regexpReplaceFunctions));
    }
    List<RexNode> operands = call.getOperands();
    if (arity == 5) {
      operands =
          List.of(
              operands.get(0),
              operands.get(1),
              operands.get(2),
              asBigint(operands.get(3)),
              asBigint(operands.get(4)));
    }
    return Optional.of(
        new SubstraitFunctionMapping(regexpReplaceFunctionName, operands, candidates));
  }

  @Override
  public Optional<RexNode> toCalcite(
      Expression.ScalarFunctionInvocation expression,
      SqlOperator operator,
      List<RexNode> arguments,
      RelDataType returnType,
      RexBuilder rexBuilder) {
    if (operator != SqlLibraryOperators.REGEXP_REPLACE_3 || arguments.size() != 5) {
      return Optional.empty();
    }
    // Calcite implements REGEXP_REPLACE_5 only for INTEGER position and occurrence. A Java string
    // has fewer than 2^31 characters, so no i64 outside that range is a position or occurrence in
    // range, for which the spec leaves the behavior undefined.
    List<RexNode> operands =
        List.of(
            arguments.get(0),
            arguments.get(1),
            arguments.get(2),
            asInteger(arguments.get(3), rexBuilder),
            asInteger(arguments.get(4), rexBuilder));
    return Optional.of(
        rexBuilder.makeCall(returnType, SqlLibraryOperators.REGEXP_REPLACE_5, operands));
  }

  private static RexNode asInteger(RexNode argument, RexBuilder rexBuilder) {
    RelDataTypeFactory typeFactory = rexBuilder.getTypeFactory();
    RelDataType integer =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.INTEGER), argument.getType().isNullable());
    return rexBuilder.makeCast(integer, argument);
  }

  /** Removes the INTEGER cast of an imported call, and widens other integers to i64. */
  private RexNode asBigint(RexNode operand) {
    if (operand.getKind() == SqlKind.CAST
        && operand.getType().getSqlTypeName() == SqlTypeName.INTEGER) {
      RexNode input = ((RexCall) operand).getOperands().get(0);
      if (input.getType().getSqlTypeName() == SqlTypeName.BIGINT) {
        return input;
      }
    }
    if (!SqlTypeName.INT_TYPES.contains(operand.getType().getSqlTypeName())
        || operand.getType().getSqlTypeName() == SqlTypeName.BIGINT) {
      return operand;
    }
    RelDataTypeFactory typeFactory = rexBuilder.getTypeFactory();
    RelDataType bigint =
        typeFactory.createTypeWithNullability(
            typeFactory.createSqlType(SqlTypeName.BIGINT), operand.getType().isNullable());
    return rexBuilder.makeCast(bigint, operand);
  }

  @Override
  public Optional<List<FunctionArg>> getExpressionArguments(
      Expression.ScalarFunctionInvocation expression) {
    return Optional.empty();
  }
}
