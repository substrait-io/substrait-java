package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FunctionArg;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension.ScalarFunctionVariant;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.CallConverters;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.FunctionMappings;
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.isthmus.sql.SubstraitSqlDialect;
import io.substrait.type.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.calcite.DataContexts;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

class StringFunctionOptionsTest extends PlanTestBase {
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

  private static final class Case {
    private final String name;
    private final String query;
    private final String option;
    private final String supported;
    private final String unsupported;
    private final String expected;

    private Case(
        String name,
        String query,
        String option,
        String supported,
        String unsupported,
        String expected) {
      this.name = name;
      this.query = query;
      this.option = option;
      this.supported = supported;
      this.unsupported = unsupported;
      this.expected = expected;
    }
  }

  static Stream<Case> cases() {
    return Stream.of(
        new Case(
            "like", "a LIKE b", "case_sensitivity", "CASE_SENSITIVE", "CASE_INSENSITIVE", "false"),
        new Case(
            "replace",
            "replace(a,b,a)",
            "case_sensitivity",
            "CASE_SENSITIVE",
            "CASE_INSENSITIVE",
            "Abc"),
        new Case(
            "starts_with",
            "starts_with(a,b)",
            "case_sensitivity",
            "CASE_SENSITIVE",
            "CASE_INSENSITIVE_ASCII",
            "false"),
        new Case(
            "ends_with",
            "ends_with(a,b)",
            "case_sensitivity",
            "CASE_SENSITIVE",
            "CASE_INSENSITIVE",
            "false"),
        new Case(
            "strpos",
            "position(b IN a)",
            "case_sensitivity",
            "CASE_SENSITIVE",
            "CASE_INSENSITIVE",
            "0"),
        new Case(
            "substring", "substring(a,-1,4)", "negative_start", "LEFT_OF_BEGINNING", "ERROR", "ab"),
        new Case("lower", "lower(a)", "char_set", "UTF8", "ASCII_ONLY", "école"),
        new Case("upper", "upper(a)", "char_set", "UTF8", "ASCII_ONLY", "ÉCOLE"));
  }

  private FunctionOption option(Case c, String... values) {
    return FunctionOption.builder().name(c.option).addValues(values).build();
  }

  private Expression.ScalarFunctionInvocation call(Case c, List<FunctionOption> options) {
    List<FunctionArg> args;
    Type output;
    String key;
    switch (c.name) {
      case "lower", "upper", "initcap" -> {
        args =
            List.of(
                ExpressionCreator.string(
                    false,
                    c.name.equals("initcap")
                        ? "éCOLE"
                        : c.name.equals("upper") ? "école" : "ÉCOLE"));
        output = R.STRING;
        key = c.name + ":str";
      }
      case "substring" -> {
        args =
            List.of(
                ExpressionCreator.string(false, "abcdef"),
                ExpressionCreator.i32(false, -1),
                ExpressionCreator.i32(false, 4));
        output = R.STRING;
        key = "substring:str_i32_i32";
      }
      default -> {
        args =
            new ArrayList<>(
                List.of(
                    ExpressionCreator.string(false, c.name.equals("ends_with") ? "AbC" : "Abc"),
                    ExpressionCreator.string(
                        false,
                        c.name.equals("like") ? "a%" : c.name.equals("ends_with") ? "c" : "a")));
        output = c.name.equals("strpos") ? R.I64 : R.BOOLEAN;
        key = c.name + ":str_str";
        if (c.name.equals("replace")) {
          args.add(ExpressionCreator.string(false, "x"));
          output = R.STRING;
          key += "_str";
        }
      }
    }
    return Expression.ScalarFunctionInvocation.builder()
        .from(sb.scalarFn(DefaultExtensionCatalog.FUNCTIONS_STRING, key, output, args, List.of()))
        .options(options)
        .build();
  }

  @ParameterizedTest
  @MethodSource("cases")
  void exportPinsTheOperatorsBehavior(Case c) throws Exception {
    Expression.ScalarFunctionInvocation expression =
        assertInstanceOf(
            Expression.ScalarFunctionInvocation.class,
            firstExpression(
                "SELECT " + c.query + " FROM strings",
                "CREATE TABLE strings (a VARCHAR, b VARCHAR)"));
    assertEquals(List.of(option(c, c.supported)), expression.options());
  }

  @ParameterizedTest
  @MethodSource("cases")
  void importUsesTheSupportedPreferenceAndPreservesItOnExport(Case c) {
    RexNode rex =
        call(c, List.of(option(c, c.unsupported, c.supported))).accept(toRex, Context.newContext());
    Expression.ScalarFunctionInvocation back =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, rex.accept(fromRex));
    assertEquals(List.of(option(c, c.supported)), back.options());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    RexLiteral literal = assertInstanceOf(RexLiteral.class, reduced.get(0));
    String result =
        c.name.equals("strpos")
            ? literal.getValueAs(Long.class).toString()
            : c.expected.equals("false")
                ? literal.getValueAs(Boolean.class).toString()
                : literal.getValueAs(String.class);
    assertEquals(c.expected, result);
  }

  private static FunctionOption negativeStart(String... values) {
    return FunctionOption.builder().name("negative_start").addValues(values).build();
  }

  private Expression.ScalarFunctionInvocation substring(
      List<FunctionOption> options, Integer... startAndLength) {
    List<FunctionArg> args = new ArrayList<>();
    args.add(ExpressionCreator.string(false, "abcdefg"));
    for (Integer argument : startAndLength) {
      args.add(ExpressionCreator.i32(false, argument));
    }
    String key = startAndLength.length == 1 ? "substring:str_i32" : "substring:str_i32_i32";
    return Expression.ScalarFunctionInvocation.builder()
        .from(sb.scalarFn(DefaultExtensionCatalog.FUNCTIONS_STRING, key, R.STRING, args, List.of()))
        .options(options)
        .build();
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "WRAP_FROM_END|WRAP_FROM_END",
        "WRAP_FROM_END,LEFT_OF_BEGINNING|WRAP_FROM_END",
        "ERROR,WRAP_FROM_END,LEFT_OF_BEGINNING|WRAP_FROM_END",
        "LEFT_OF_BEGINNING,WRAP_FROM_END|LEFT_OF_BEGINNING"
      })
  void substringSelectsTheFirstSupportedNegativeStart(String preferences, String selected) {
    RexNode rex =
        substring(List.of(negativeStart(preferences.split(","))), -1, 2)
            .accept(toRex, Context.newContext());
    assertEquals(
        selected.equals("WRAP_FROM_END")
            ? SqlLibraryOperators.SUBSTR_BIG_QUERY
            : SqlStdOperatorTable.SUBSTRING,
        assertInstanceOf(RexCall.class, rex).getOperator());
    Expression.ScalarFunctionInvocation back =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, rex.accept(fromRex));
    assertEquals(List.of(negativeStart(selected)), back.options());
  }

  @Test
  void substringWithoutALengthWrapsFromEnd() {
    Expression.ScalarFunctionInvocation original =
        substring(List.of(negativeStart("WRAP_FROM_END")), -3);
    RexNode rex = original.accept(toRex, Context.newContext());
    RexCall call = assertInstanceOf(RexCall.class, rex);
    assertEquals(SqlLibraryOperators.SUBSTR_BIG_QUERY, call.getOperator());
    assertEquals(2, call.getOperands().size());
    assertEquals(original, rex.accept(fromRex));
  }

  @ParameterizedTest
  @CsvSource({"-1, 2, g", "-2, 1, f", "-3, 5, efg", "2, 3, bcd"})
  void wrapFromEndCountsANegativeStartFromTheEnd(int start, int length, String expected)
      throws Exception {
    RexNode imported =
        substring(List.of(negativeStart("WRAP_FROM_END")), start, length)
            .accept(toRex, Context.newContext());
    // Calcite gives SUBSTR its BigQuery semantics while converting SQL to a rel tree, so evaluate
    // the SQL that the imported call renders.
    String sql =
        SubstraitSqlDialect.toSql(builder.values(new String[] {"x"}, 0).project(imported).build())
            .getSql();
    RexNode evaluated =
        firstExpression(sql, "CREATE TABLE strings (a VARCHAR)")
            .accept(toRex, Context.newContext());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(evaluated), reduced);
    assertEquals(
        expected, assertInstanceOf(RexLiteral.class, reduced.get(0)).getValueAs(String.class));
  }

  @ParameterizedTest
  @MethodSource("cases")
  void rejectsAnIncompatibleOption(Case c) {
    assertThrows(
        UnsupportedOperationException.class,
        () -> call(c, List.of(option(c, c.unsupported))).accept(toRex, Context.newContext()));
  }

  @Test
  void initcapDoesNotPromiseAnUndefinedCharsetPolicy() throws Exception {
    Expression.ScalarFunctionInvocation exported =
        assertInstanceOf(
            Expression.ScalarFunctionInvocation.class,
            firstExpression("SELECT initcap(a) FROM strings", "CREATE TABLE strings (a VARCHAR)"));
    assertEquals(List.of(), exported.options());
    RexNode imported = exported.accept(toRex, Context.newContext());
    assertEquals(
        org.apache.calcite.sql.fun.SqlStdOperatorTable.INITCAP,
        assertInstanceOf(RexCall.class, imported).getOperator());
    for (String charset : List.of("ASCII_ONLY", "UTF8")) {
      Expression withOption =
          Expression.ScalarFunctionInvocation.builder()
              .from(exported)
              .addOptions(FunctionOption.builder().name("char_set").addValues(charset).build())
              .build();
      assertThrows(
          UnsupportedOperationException.class,
          () -> withOption.accept(toRex, Context.newContext()));
    }
  }

  @ParameterizedTest
  @MethodSource("cases")
  void rejectsUndeclaredPreferenceValuesEvenWithASupportedFallback(Case c) {
    for (List<String> values :
        List.of(List.of("BOGUS", c.supported), List.of(c.supported, "BOGUS"))) {
      assertThrows(
          UnsupportedOperationException.class,
          () ->
              call(c, List.of(FunctionOption.builder().name(c.option).values(values).build()))
                  .accept(toRex, Context.newContext()));
    }
  }

  @Test
  void validatesOptionsAgainstTheOperatorChosenByACustomConverter() {
    ScalarFunctionConverter custom =
        new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory) {
          @Override
          public Optional<SqlOperator> getSqlOperatorFromSubstraitFunc(
              String key, Type outputType) {
            return Optional.of(SqlLibraryOperators.ILIKE);
          }
        };
    ExpressionRexConverter converter =
        new ExpressionRexConverter(typeFactory, custom, window, TypeConverter.DEFAULT);
    Case c = cases().filter(sample -> sample.name.equals("like")).findFirst().orElseThrow();
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            call(c, List.of(option(c, "CASE_SENSITIVE"))).accept(converter, Context.newContext()));
  }

  @Test
  void customOptionPolicyPreservesCaseInsensitiveLikeInBothDirections() {
    Case c = cases().filter(sample -> sample.name.equals("like")).findFirst().orElseThrow();
    FunctionOption insensitive = option(c, "CASE_INSENSITIVE");
    ScalarFunctionConverter custom =
        new ScalarFunctionConverter(
            extensions.scalarFunctions(),
            List.of(new FunctionMappings.Sig(SqlLibraryOperators.ILIKE, "like")),
            typeFactory,
            TypeConverter.DEFAULT) {
          @Override
          public Optional<SqlOperator> getSqlOperatorFromSubstraitFunc(
              String key, Type outputType) {
            if (key.equals("like:str_str")) {
              return Optional.of(SqlLibraryOperators.ILIKE);
            }
            return super.getSqlOperatorFromSubstraitFunc(key, outputType);
          }

          @Override
          protected SqlOperator resolveOptions(
              Expression.ScalarFunctionInvocation expression, SqlOperator operator) {
            if (operator == SqlLibraryOperators.ILIKE
                && expression.options().stream()
                    .allMatch(
                        o ->
                            o.getName().equalsIgnoreCase("case_sensitivity")
                                && o.values().stream()
                                    .anyMatch("CASE_INSENSITIVE"::equalsIgnoreCase))) {
              return operator;
            }
            return super.resolveOptions(expression, operator);
          }

          @Override
          protected List<FunctionOption> options(RexCall call, ScalarFunctionVariant function) {
            if (DefaultExtensionCatalog.FUNCTIONS_STRING.equals(function.urn())
                && function.key().equals("like:str_str")
                && call.getOperator() == SqlLibraryOperators.ILIKE) {
              return List.of(insensitive);
            }
            return super.options(call, function);
          }
        };
    ExpressionRexConverter importer =
        new ExpressionRexConverter(typeFactory, custom, window, TypeConverter.DEFAULT);
    RexExpressionConverter exporter =
        new RexExpressionConverter(
            null,
            Stream.concat(
                    CallConverters.defaults(TypeConverter.DEFAULT).stream(), Stream.of(custom))
                .toList(),
            window,
            TypeConverter.DEFAULT);
    RexNode imported = call(c, List.of(insensitive)).accept(importer, Context.newContext());
    assertEquals(
        SqlLibraryOperators.ILIKE, assertInstanceOf(RexCall.class, imported).getOperator());
    Expression.ScalarFunctionInvocation exported =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, imported.accept(exporter));
    assertEquals(List.of(insensitive), exported.options());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(imported), reduced);
    assertEquals(
        true, assertInstanceOf(RexLiteral.class, reduced.get(0)).getValueAs(Boolean.class));
    assertThrows(
        UnsupportedOperationException.class,
        () -> call(c, List.of(option(c, "CASE_SENSITIVE"))).accept(importer, Context.newContext()));
  }
}
