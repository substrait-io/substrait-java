package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.ImmutableSimpleExtension;
import io.substrait.extension.SimpleExtension;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.CallConverters;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.calcite.DataContexts;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConcatFunctionOptionsTest extends PlanTestBase {
  private final ScalarFunctionConverter scalar =
      new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory);
  private final WindowFunctionConverter window =
      new WindowFunctionConverter(extensions.windowFunctions(), typeFactory);
  private final ExpressionRexConverter toRex =
      new ExpressionRexConverter(typeFactory, scalar, window, TypeConverter.DEFAULT);
  private final RexExpressionConverter fromRex =
      new RexExpressionConverter(
          null,
          Stream.concat(CallConverters.defaults(TypeConverter.DEFAULT).stream(), Stream.of(scalar))
              .toList(),
          window,
          TypeConverter.DEFAULT);

  private Expression.ScalarFunctionInvocation concat(List<FunctionOption> options) {
    return concat(
        options, ExpressionCreator.string(false, "a"), ExpressionCreator.typedNull(N.STRING));
  }

  private Expression.ScalarFunctionInvocation concat(
      List<FunctionOption> options, Expression... arguments) {
    Expression.ScalarFunctionInvocation call =
        sb.scalarFn(DefaultExtensionCatalog.FUNCTIONS_STRING, "concat:str", N.STRING, arguments);
    return Expression.ScalarFunctionInvocation.builder().from(call).options(options).build();
  }

  private String evaluate(RexNode rex) {
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    // The reducer keeps the call's nullable type with a cast around the literal.
    RexNode literal = RexUtil.removeNullabilityCast(typeFactory, reduced.get(0));
    return ((RexLiteral) literal).getValueAs(String.class);
  }

  private FunctionOption nullHandling(String... preferences) {
    return FunctionOption.builder().name("null_handling").addValues(preferences).build();
  }

  @ParameterizedTest
  @ValueSource(strings = {"concat(a, b)", "a || b", "concat(a, b, a)"})
  void sqlExportNamesItsNullHandling(String expression) throws Exception {
    Expression.ScalarFunctionInvocation call =
        (Expression.ScalarFunctionInvocation)
            firstExpression(
                "SELECT " + expression + " FROM strings",
                "CREATE TABLE strings (a VARCHAR, b VARCHAR)");
    assertEquals(List.of(nullHandling("ACCEPT_NULLS")), call.options());
  }

  @Test
  void roundTripKeepsAnExplicitOption() {
    Expression.ScalarFunctionInvocation original = concat(List.of(nullHandling("ACCEPT_NULLS")));
    RexNode rex = original.accept(toRex, Context.newContext());
    Expression.ScalarFunctionInvocation back =
        (Expression.ScalarFunctionInvocation) rex.accept(fromRex);
    assertEquals(original.options(), back.options());
  }

  @Test
  void acceptNullsReturnsNull() {
    RexNode accept =
        concat(List.of(nullHandling("ACCEPT_NULLS"))).accept(toRex, Context.newContext());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(accept), reduced);
    assertTrue(RexLiteral.isNullLiteral(reduced.get(0)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"IGNORE_NULLS", "IGNORE_NULLS,ACCEPT_NULLS", "ACCEPT_NULLS,IGNORE_NULLS"})
  void selectsTheFirstSupportedPreference(String preferences) {
    String[] values = preferences.split(",");
    RexNode rex = concat(List.of(nullHandling(values))).accept(toRex, Context.newContext());
    assertEquals(
        values[0].equals("IGNORE_NULLS")
            ? SqlLibraryOperators.CONCAT_FUNCTION_WITH_NULL
            : SqlLibraryOperators.CONCAT_FUNCTION,
        ((RexCall) rex).getOperator());
    Expression.ScalarFunctionInvocation back =
        (Expression.ScalarFunctionInvocation) rex.accept(fromRex);
    assertEquals(List.of(nullHandling(values[0])), back.options());
  }

  @Test
  void ignoreNullsTreatsNullArgumentsAsEmptyStrings() {
    Expression nullString = ExpressionCreator.typedNull(N.STRING);
    RexNode oneNull =
        concat(List.of(nullHandling("IGNORE_NULLS"))).accept(toRex, Context.newContext());
    assertEquals("a", evaluate(oneNull));
    RexNode allNull =
        concat(List.of(nullHandling("IGNORE_NULLS")), nullString, nullString)
            .accept(toRex, Context.newContext());
    assertEquals("", evaluate(allNull));
  }

  @Test
  void roundTripKeepsIgnoreNulls() {
    Expression.ScalarFunctionInvocation original = concat(List.of(nullHandling("IGNORE_NULLS")));
    RexNode rex = original.accept(toRex, Context.newContext());
    assertEquals(original, rex.accept(fromRex));
  }

  @Test
  void calciteConcatWithNullExportsIgnoreNulls() {
    RexBuilder rex = creator.rex();
    RexNode call =
        rex.makeCall(
            SqlLibraryOperators.CONCAT_FUNCTION_WITH_NULL,
            rex.makeLiteral("a"),
            rex.makeNullLiteral(typeFactory.createSqlType(SqlTypeName.VARCHAR)));
    Expression.ScalarFunctionInvocation exported =
        (Expression.ScalarFunctionInvocation) call.accept(fromRex);
    assertEquals("concat", exported.declaration().name());
    assertEquals(List.of(nullHandling("IGNORE_NULLS")), exported.options());
  }

  @Test
  void matchesOptionNamesAndValuesCaseInsensitively() {
    FunctionOption option =
        FunctionOption.builder().name("NULL_HANDLING").addValues("accept_nulls").build();
    RexNode rex = concat(List.of(option)).accept(toRex, Context.newContext());
    Expression.ScalarFunctionInvocation back =
        (Expression.ScalarFunctionInvocation) rex.accept(fromRex);
    assertEquals(List.of(nullHandling("ACCEPT_NULLS")), back.options());
  }

  @Test
  void omittedOptionsAllowCalciteToChooseItsSupportedBehavior() {
    RexNode rex = concat(List.of()).accept(toRex, Context.newContext());
    Expression.ScalarFunctionInvocation back =
        (Expression.ScalarFunctionInvocation) rex.accept(fromRex);
    assertEquals(List.of(nullHandling("ACCEPT_NULLS")), back.options());
  }

  @Test
  void rejectsConflictingOptions() {
    UnsupportedOperationException failure =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                concat(List.of(nullHandling("IGNORE_NULLS"), nullHandling("ACCEPT_NULLS")))
                    .accept(toRex, Context.newContext()));
    assertTrue(failure.getMessage().contains("Conflicting concat option: null_handling"));
  }

  @Test
  void rejectsAnEmptyPreferenceList() {
    assertThrows(
        UnsupportedOperationException.class,
        () -> concat(List.of(nullHandling())).accept(toRex, Context.newContext()));
  }

  @Test
  void rejectsAnUnknownOption() {
    FunctionOption option = FunctionOption.builder().name("unknown").addValues("value").build();
    UnsupportedOperationException failure =
        assertThrows(
            UnsupportedOperationException.class,
            () -> concat(List.of(option)).accept(toRex, Context.newContext()));
    assertTrue(failure.getMessage().contains("unknown"));
  }

  @Test
  void rejectsUndeclaredValuesEvenWithASupportedFallback() {
    for (List<String> values :
        List.of(List.of("BOGUS", "ACCEPT_NULLS"), List.of("ACCEPT_NULLS", "BOGUS"))) {
      UnsupportedOperationException failure =
          assertThrows(
              UnsupportedOperationException.class,
              () ->
                  concat(
                          List.of(
                              FunctionOption.builder()
                                  .name("null_handling")
                                  .values(values)
                                  .build()))
                      .accept(toRex, Context.newContext()));
      assertTrue(failure.getMessage().contains("does not declare value BOGUS"));
    }
  }

  @Test
  void leavesAnotherExtensionsConcatOptionsToItsMapper() {
    Expression.ScalarFunctionInvocation original = concat(List.of(nullHandling("IGNORE_NULLS")));
    SimpleExtension.ScalarFunctionVariant custom =
        ImmutableSimpleExtension.ScalarFunctionVariant.builder()
            .from(original.declaration())
            .urn("extension:org.example:strings")
            .build();
    Expression.ScalarFunctionInvocation call =
        Expression.ScalarFunctionInvocation.builder().from(original).declaration(custom).build();
    call.accept(toRex, Context.newContext());
  }
}
