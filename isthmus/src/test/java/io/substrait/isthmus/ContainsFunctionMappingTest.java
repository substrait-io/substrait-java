package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.CallConverters;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.FunctionMappings;
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.isthmus.sql.SubstraitCreateStatementParser;
import io.substrait.relation.Project;
import io.substrait.relation.Rel;
import io.substrait.type.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.calcite.DataContexts;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.runtime.SqlFunctions;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class ContainsFunctionMappingTest extends PlanTestBase {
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

  private static FunctionOption caseSensitivity(String... values) {
    return FunctionOption.builder().name("case_sensitivity").addValues(values).build();
  }

  private Expression.ScalarFunctionInvocation contains(
      String key, Expression input, Expression substring, List<FunctionOption> options) {
    boolean nullable = input.getType().nullable() || substring.getType().nullable();
    return sb.scalarFn(
        DefaultExtensionCatalog.FUNCTIONS_STRING,
        key,
        nullable ? N.BOOLEAN : R.BOOLEAN,
        List.of(input, substring),
        options);
  }

  private Expression.ScalarFunctionInvocation contains(
      String input, String substring, List<FunctionOption> options) {
    return contains("contains:str_str", string(input), string(substring), options);
  }

  private static Expression string(String value) {
    return value == null
        ? ExpressionCreator.typedNull(N.STRING)
        : ExpressionCreator.string(false, value);
  }

  private Boolean evaluate(Expression expression) {
    RexNode rex = expression.accept(toRex, Context.newContext());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    return assertInstanceOf(RexLiteral.class, reduced.get(0)).getValueAs(Boolean.class);
  }

  private static Type stringType(String abbreviation) {
    switch (abbreviation) {
      case "str":
        return N.STRING;
      case "vchar":
        return N.varChar(10);
      case "fchar":
        return N.fixedChar(3);
      default:
        throw new IllegalArgumentException(abbreviation);
    }
  }

  private static Object uncast(Object argument) {
    return argument instanceof Expression.Cast ? ((Expression.Cast) argument).input() : argument;
  }

  private Project projectOverColumns(
      Type input, Type substring, Function<Rel, Expression> expression) {
    Rel scan =
        sb.namedScan(List.of("strings"), List.of("input", "substring"), List.of(input, substring));
    return sb.project(rel -> List.of(expression.apply(rel)), sb.remap(2), scan);
  }

  /**
   * Calcite has no case-sensitive substring test, so contains converts to {@code POSITION(substring
   * IN input) > 0}, and comes back from Calcite as {@code gt(strpos(input, substring), 0)}.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "vchar_vchar",
        "vchar_str",
        "vchar_fchar",
        "str_str",
        "str_vchar",
        "str_fchar",
        "fchar_fchar",
        "fchar_str",
        "fchar_vchar"
      })
  void containsConvertsToPositionAboveZero(String signature) {
    String[] types = signature.split("_");
    Type inputType = stringType(types[0]);
    Type substringType = stringType(types[1]);
    Project project =
        projectOverColumns(
            inputType,
            substringType,
            rel ->
                contains(
                    "contains:" + signature,
                    sb.fieldReference(rel, 0),
                    sb.fieldReference(rel, 1),
                    List.of()));

    RexNode rex = project.getExpressions().get(0).accept(toRex, Context.newContext());
    assertEquals(">(POSITION($1, $0), 0)", rex.toString());
    RelDataType type = rex.getType();
    assertEquals(SqlTypeName.BOOLEAN, type.getSqlTypeName());
    assertTrue(type.isNullable());

    RelNode calcite = substraitToCalcite.convert(project);
    Rel back = SubstraitRelVisitor.convert(calcite, converterProvider);
    Expression exported = ((Project) back).getExpressions().get(0);
    Expression.ScalarFunctionInvocation gt =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, exported);
    assertEquals("gt", gt.declaration().name());
    Expression.ScalarFunctionInvocation strpos =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, gt.arguments().get(0));
    assertEquals("strpos", strpos.declaration().name());
    // strpos declares only same-type impls, so a mixed pair may come back with a cast to string.
    Rel scan = ((Project) back).getInput();
    assertEquals(
        List.of(sb.fieldReference(scan, 0), sb.fieldReference(scan, 1)),
        strpos.arguments().stream().map(ContainsFunctionMappingTest::uncast).toList());
    assertEquals(List.of(caseSensitivity("CASE_SENSITIVE")), strpos.options());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "CASE_SENSITIVE"})
  void caseSensitiveContainsConverts(String preference) {
    List<FunctionOption> options =
        preference.isEmpty() ? List.of() : List.of(caseSensitivity(preference));
    assertTrue(evaluate(contains("abcdefg", "cde", options)));
    assertFalse(evaluate(contains("abcdefg", "CdE", options)));
  }

  @Test
  void caseSensitivityIsTakenFromTheFirstSupportedPreference() {
    assertFalse(
        evaluate(
            contains(
                "abcdefg", "CdE", List.of(caseSensitivity("CASE_INSENSITIVE", "CASE_SENSITIVE")))));
  }

  /** The spec does not define the case folding, so case-insensitive containment is rejected. */
  @ParameterizedTest
  @ValueSource(strings = {"CASE_INSENSITIVE", "CASE_INSENSITIVE_ASCII"})
  void caseInsensitiveContainsIsRejected(String preference) {
    Expression.ScalarFunctionInvocation call =
        contains("abcdefg", "CdE", List.of(caseSensitivity(preference)));
    UnsupportedOperationException failure =
        assertThrows(
            UnsupportedOperationException.class, () -> call.accept(toRex, Context.newContext()));
    assertTrue(failure.getMessage().contains("CASE_SENSITIVE"));
  }

  @ParameterizedTest
  @CsvSource(
      value = {
        "abcdefg, abc, true",
        "abcdefg, CdE, false",
        "abcdefg, cde, true",
        "abcdefg, fg, true",
        "abcdefg, aef, false",
        "abcdefg, abcdefgh, false",
        "abcdefg, '', true",
        "'', '', true",
        "'', a, false",
        "école, cole, true",
        "abcdefg, , ",
        ", abc, ",
        ", , "
      })
  void containsExecutesInCalcite(String input, String substring, Boolean expected) {
    assertEquals(expected, evaluate(contains(input, substring, List.of())));
  }

  @Test
  void containsSearchesTheInputStringRatherThanJsonValues() {
    // Calcite's CONTAINS_SUBSTR treats this string as a JSON object and searches only its values,
    // so the key is not found there. Substrait contains searches the input string itself.
    String input = "{\"key\":\"value\"}";
    assertFalse(SqlFunctions.containsSubstr(input, "key"));
    Expression.ScalarFunctionInvocation call = contains(input, "key", List.of());
    RexNode rex = call.accept(toRex, Context.newContext());
    assertEquals(
        SqlStdOperatorTable.GREATER_THAN, assertInstanceOf(RexCall.class, rex).getOperator());
    assertTrue(evaluate(call));
  }

  @Test
  void calciteContainsExportsAsCaseSensitiveContains() {
    RexNode call =
        creator
            .rex()
            .makeCall(
                FunctionMappings.CONTAINS,
                creator.rex().makeLiteral("abcdefg"),
                creator.rex().makeLiteral("cde"));
    Expression.ScalarFunctionInvocation exported =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, call.accept(fromRex));
    assertEquals("contains", exported.declaration().name());
    assertEquals(List.of(caseSensitivity("CASE_SENSITIVE")), exported.options());
  }

  @Test
  void containsSubstrIsNotMapped() {
    assertTrue(
        FunctionMappings.SCALAR_SIGS.stream()
            .noneMatch(sig -> sig.operator == SqlLibraryOperators.CONTAINS_SUBSTR));
  }

  @Test
  void automaticMappingsDoNotRestoreTheContainsSubstrBinding() throws Exception {
    ConverterProvider provider =
        new AutomaticDynamicFunctionMappingConverterProvider(ConverterProvider.builder());
    IllegalArgumentException failure =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                new SqlToSubstrait(provider)
                    .convert(
                        "SELECT contains_substr(a, 'key') FROM strings",
                        SubstraitCreateStatementParser.processCreateStatementsToCatalog(
                            "CREATE TABLE strings (a VARCHAR)")));
    assertTrue(failure.getMessage().contains("CONTAINS_SUBSTR"));
  }
}
