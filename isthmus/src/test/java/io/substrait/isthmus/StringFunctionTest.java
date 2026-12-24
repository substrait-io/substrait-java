package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.expression.Expression;
import io.substrait.expression.Expression.FixedCharLiteral;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FunctionArg;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension;
import io.substrait.isthmus.SubstraitRelNodeConverter.Context;
import io.substrait.isthmus.expression.CallConverters;
import io.substrait.isthmus.expression.ExpressionRexConverter;
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.isthmus.sql.SubstraitCreateStatementParser;
import io.substrait.plan.Plan;
import io.substrait.relation.Project;
import io.substrait.relation.Rel;
import io.substrait.type.Type;
import io.substrait.type.TypeCreator;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.apache.calcite.DataContexts;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

final class StringFunctionTest extends PlanTestBase {

  static String CREATES = "CREATE TABLE strings (c16 CHAR(16), vc32 VARCHAR(32), vc VARCHAR)";
  static String REPLACE_CREATES =
      "CREATE TABLE replace_strings (c16 CHAR(16), vc32 VARCHAR(32), replace_from VARCHAR(16), replace_to VARCHAR(16))";
  static String CHAR_INT_CREATES =
      "CREATE TABLE int_num_strings (vc32 VARCHAR(32), vc VARCHAR, i32 INT)";
  static String REGEXP_CREATES =
      "CREATE TABLE regexp_strings (c16 CHAR(16), vc32 VARCHAR(32), vc VARCHAR, pat VARCHAR, rep VARCHAR, pos BIGINT, occ BIGINT)";

  /** The behaviors that Calcite's {@code java.util.regex} implementation of REGEXP_REPLACE has. */
  static final List<FunctionOption> REGEXP_DEFAULTS =
      List.of(
          FunctionOption.builder().name("case_sensitivity").addValues("CASE_SENSITIVE").build(),
          FunctionOption.builder().name("multiline").addValues("MULTILINE_DISABLED").build(),
          FunctionOption.builder().name("dotall").addValues("DOTALL_DISABLED").build());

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

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32"})
  void charLength(String column) throws Exception {
    String query = String.format("SELECT char_length(%s) FROM strings", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"vc32"})
  void concat(String column) throws Exception {
    String query = String.format("SELECT %s || %s FROM strings", column, column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32"})
  void lower(String column) throws Exception {
    String query = String.format("SELECT lower(%s) FROM strings", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32"})
  void upper(String column) throws Exception {
    String query = String.format("SELECT upper(%s) FROM strings", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void initcap(String column) throws Exception {
    String query = String.format("SELECT initcap(%s) FROM strings", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void reverse(String column) throws Exception {
    String query = String.format("SELECT reverse(%s) FROM strings", column);
    assertFullRoundTrip(query, CREATES);
  }

  /**
   * Isthmus binds its own {@code REVERSE} rather than Calcite's, whose {@code
   * ARG0_NULLABLE_VARYING} return widens a {@code CHAR} to {@code VARCHAR}. A round trip cannot see
   * that: both directions carry the recorded {@code output_type} verbatim, so a call declaring
   * {@code varchar<16>} for a {@code fixedchar<16>} operand round-trips green.
   */
  @Test
  void reverseKeepsTheDeclaredReturnOfAFixedCharOperand() throws Exception {
    CalciteCatalogReader catalog =
        SubstraitCreateStatementParser.processCreateStatementsToCatalog(CREATES);

    Plan plan = new SqlToSubstrait().convert("SELECT reverse(c16) FROM strings", catalog);

    Project project = (Project) plan.getRoots().get(0).getInput();
    Expression.ScalarFunctionInvocation reverse =
        (Expression.ScalarFunctionInvocation) project.getExpressions().get(0);
    assertEquals("reverse:fchar", reverse.declaration().key());
    assertEquals(TypeCreator.NULLABLE.fixedChar(16), reverse.outputType());
  }

  /**
   * Calcite names the Spark library's operator {@code REVERSE} as well, so with both libraries
   * enabled a lookup by that name returns two candidates and keeps neither. Isthmus' own operator
   * is consulted first, which is what makes these reachable.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "SELECT c16 FROM strings ORDER BY reverse(c16)",
        "SELECT reverse(c16) FROM strings ORDER BY 1",
        "SELECT reverse(c16) AS r FROM strings ORDER BY r"
      })
  void reverseIsReachableInAnOrderBy(String query) throws Exception {
    CalciteCatalogReader catalog =
        SubstraitCreateStatementParser.processCreateStatementsToCatalog(CREATES);

    assertDoesNotThrow(() -> new SqlToSubstrait().convert(query, catalog));
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32"})
  void replace(String column) throws Exception {
    String query =
        String.format("SELECT replace(%s, replace_from, replace_to) FROM replace_strings", column);
    assertFullRoundTrip(query, REPLACE_CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32"})
  void substringWith1Param(String column) throws Exception {
    String query = String.format("SELECT substring(%s, 42) FROM strings", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32"})
  void substringWith2Params(String column) throws Exception {
    String query = String.format("SELECT substring(%s, 42, 5) FROM strings", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32"})
  void substringFrom(String column) throws Exception {
    String query = String.format("SELECT substring(%s FROM 42) FROM strings", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32"})
  void substringFromFor(String column) throws Exception {
    String query = String.format("SELECT substring(%s FROM 42 FOR 5) FROM strings", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void trim(String column) throws Exception {
    String query = String.format("SELECT TRIM(%s) FROM strings", column);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void trimSpecifiedCharacter(String column) throws Exception {
    String query = String.format("SELECT TRIM(' ' FROM %s) FROM strings", column);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void trimBoth(String column) throws Exception {
    String query = String.format("SELECT TRIM(BOTH FROM %s) FROM strings", column);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void trimBothSpecifiedCharacter(String column) throws Exception {
    String query = String.format("SELECT TRIM(BOTH ' ' FROM %s) FROM strings", column);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void trimLeading(String column) throws Exception {
    String query = String.format("SELECT TRIM(LEADING FROM %s) FROM strings", column);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void trimLeadingSpecifiedCharacter(String column) throws Exception {
    String query = String.format("SELECT TRIM(LEADING ' ' FROM %s) FROM strings", column);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void trimTrailing(String column) throws Exception {
    String query = String.format("SELECT TRIM(TRAILING FROM %s) FROM strings", column);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void trimTrailingSpecifiedCharacter(String column) throws Exception {
    String query = String.format("SELECT TRIM(TRAILING ' ' FROM %s) FROM strings", column);
    assertSqlRoundTrip(query);
  }

  private void assertSqlRoundTrip(String sql) throws SqlParseException {
    Plan plan = assertProtoPlanRoundrip(sql, new SqlToSubstrait(), CREATES);
    assertDoesNotThrow(() -> toSql(plan), "Substrait plan to SQL");
  }

  @ParameterizedTest
  @CsvSource({"c16, c16", "c16, vc32", "c16, vc", "vc32, vc32", "vc32, vc", "vc, vc"})
  void testStarts_With(String left, String right) throws Exception {
    String query = String.format("SELECT STARTS_WITH(%s, %s) FROM strings", left, right);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource(
      value = {"'start', vc", "vc, 'end'"},
      quoteCharacter = '`')
  void testStarts_WithLiteral(String left, String right) throws Exception {
    String query = String.format("SELECT STARTS_WITH(%s, %s) FROM strings", left, right);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource({"c16, c16", "c16, vc32", "c16, vc", "vc32, vc32", "vc32, vc", "vc, vc"})
  void testStartsWith(String left, String right) throws Exception {
    String query = String.format("SELECT STARTSWITH(%s, %s) FROM strings", left, right);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource(
      value = {"'start', vc", "vc, 'end'"},
      quoteCharacter = '`')
  void testStartsWithLiteral(String left, String right) throws Exception {
    String query = String.format("SELECT STARTSWITH(%s, %s) FROM strings", left, right);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource({"c16, c16", "c16, vc32", "c16, vc", "vc32, vc32", "vc32, vc", "vc, vc"})
  void testEnds_With(String left, String right) throws Exception {
    String query = String.format("SELECT ENDS_WITH(%s, %s) FROM strings", left, right);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource(
      value = {"'start', vc", "vc, 'end'"},
      quoteCharacter = '`')
  void testEnds_WithLiteral(String left, String right) throws Exception {
    String query = String.format("SELECT ENDS_WITH(%s, %s) FROM strings", left, right);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource({"c16, c16", "c16, vc32", "c16, vc", "vc32, vc32", "vc32, vc", "vc, vc"})
  void testEndsWith(String left, String right) throws Exception {
    String query = String.format("SELECT ENDSWITH(%s, %s) FROM strings", left, right);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource(
      value = {"'start', vc", "vc, 'end'"},
      quoteCharacter = '`')
  void testEndsWithLiteral(String left, String right) throws Exception {
    String query = String.format("SELECT ENDSWITH(%s, %s) FROM strings", left, right);
    assertSqlRoundTrip(query);
  }

  @Test
  void containsSubstrIsRejected() throws Exception {
    String query = "SELECT CONTAINS_SUBSTR(vc, 'key') FROM strings";
    CalciteCatalogReader catalog =
        SubstraitCreateStatementParser.processCreateStatementsToCatalog(CREATES);
    IllegalArgumentException failure =
        assertThrows(
            IllegalArgumentException.class, () -> new SqlToSubstrait().convert(query, catalog));
    assertTrue(failure.getMessage().contains("CONTAINS_SUBSTR"));
  }

  @ParameterizedTest
  @CsvSource({"c16, c16", "c16, vc32", "c16, vc", "vc32, vc32", "vc32, vc", "vc, vc"})
  void testPosition(String substring, String input) throws Exception {
    String query = String.format("SELECT POSITION(%s IN %s) FROM strings", substring, input);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource(
      value = {"'substring', vc", "vc, 'string'"},
      quoteCharacter = '`')
  void testPositionWithLiteral(String substring, String input) throws Exception {
    String query = String.format("SELECT POSITION(%s IN %s) FROM strings", substring, input);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource({"c16, c16", "c16, vc32", "c16, vc", "vc32, vc32", "vc32, vc", "vc, vc"})
  void testStrpos(String input, String substring) throws Exception {
    String query = String.format("SELECT STRPOS(%s, %s) FROM strings", input, substring);
    assertSqlRoundTrip(query);
  }

  @ParameterizedTest
  @CsvSource(
      value = {"vc, 'substring'", "'string', vc"},
      quoteCharacter = '`')
  void testStrposWithLiteral(String input, String substring) throws Exception {
    String query = String.format("SELECT STRPOS(%s, %s) FROM strings", input, substring);
    assertSqlRoundTrip(query);
  }

  @Test
  // Calcite POSITION(substring in input) maps to Substrait strpos(input, substring).
  // Calcite represents STRPOS as POSITION so this test covers both functions.
  void testPositionParameterOrdering() throws Exception {
    String input = "input";
    String substring = "substring";
    String sql = String.format("SELECT POSITION('%s' in '%s') FROM strings", substring, input);
    CalciteCatalogReader catalog =
        SubstraitCreateStatementParser.processCreateStatementsToCatalog(CREATES);

    Plan plan = new SqlToSubstrait().convert(sql, catalog);

    List<String> expected = List.of(input, substring);

    Plan.Root root = plan.getRoots().stream().findFirst().orElseThrow();
    Project project = (Project) root.getInput();
    Expression.ScalarFunctionInvocation strpos =
        (Expression.ScalarFunctionInvocation) project.getExpressions().get(0);
    List<String> actual =
        strpos.arguments().stream()
            .map(arg -> (FixedCharLiteral) arg)
            .map(FixedCharLiteral::value)
            .toList();

    assertEquals(expected, actual);
  }

  @ParameterizedTest
  @CsvSource({"vc32, i32", "vc, i32"})
  void testLeft(String left, String right) throws Exception {
    String query = String.format("SELECT LEFT(%s, %s) FROM int_num_strings", left, right);
    assertFullRoundTrip(query, CHAR_INT_CREATES);
  }

  @ParameterizedTest
  @CsvSource({"vc32, i32", "vc, i32"})
  void testRight(String left, String right) throws Exception {
    String query = String.format("SELECT RIGHT(%s, %s) FROM int_num_strings", left, right);
    assertFullRoundTrip(query, CHAR_INT_CREATES);
  }

  @ParameterizedTest
  @CsvSource({"vc32, i32, vc32", "vc, i32, vc"})
  void testRpad(String left, String center, String right) throws Exception {
    String query =
        String.format("SELECT RPAD(%s, %s, %s) FROM int_num_strings", left, center, right);
    assertFullRoundTrip(query, CHAR_INT_CREATES);
  }

  @ParameterizedTest
  @CsvSource({"vc32, i32, vc32", "vc, i32, vc"})
  void testLpad(String left, String center, String right) throws Exception {
    String query =
        String.format("SELECT LPAD(%s, %s, %s) FROM int_num_strings", left, center, right);
    assertFullRoundTrip(query, CHAR_INT_CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"c16", "vc32", "vc"})
  void regexpReplace(String column) throws Exception {
    String query = String.format("SELECT regexp_replace(%s, pat, rep) FROM regexp_strings", column);
    assertFullRoundTrip(query, REGEXP_CREATES);
  }

  /** Character literals need coercion, which must not bind the 5-argument declaration. */
  @Test
  void regexpReplaceOfLiteralsBindsTheThreeArgumentDeclaration() throws Exception {
    String query = "SELECT regexp_replace('abcabc', 'b', 'x') FROM regexp_strings";
    Expression.ScalarFunctionInvocation regexpReplace =
        assertInstanceOf(
            Expression.ScalarFunctionInvocation.class, firstExpression(query, REGEXP_CREATES));
    assertEquals(3, regexpReplace.declaration().args().size());
    assertEquals(3, regexpReplace.arguments().size());
    assertEquals(REGEXP_DEFAULTS, regexpReplace.options());
  }

  /**
   * SQL cannot call REGEXP_REPLACE_5: the operator table has no library that defines it. Calcite
   * executes it only with INTEGER position and occurrence, which export as i64.
   */
  @Test
  void calciteRegexpReplaceFromPositionOfOccurrenceExportsAllArguments() {
    RexBuilder rex = creator.rex();
    RexNode call =
        rex.makeCall(
            SqlLibraryOperators.REGEXP_REPLACE_5,
            rex.makeLiteral("abcabc"),
            rex.makeLiteral("b"),
            rex.makeLiteral("x"),
            rex.makeExactLiteral(BigDecimal.valueOf(2)),
            rex.makeExactLiteral(BigDecimal.ONE));
    Expression.ScalarFunctionInvocation regexpReplace =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, call.accept(fromRex));
    assertEquals("regexp_replace:str_str_str_i64_i64", regexpReplace.declaration().key());
    assertEquals(5, regexpReplace.arguments().size());
    assertEquals(
        List.of(ExpressionCreator.i64(false, 2), ExpressionCreator.i64(false, 1)),
        regexpReplace.arguments().subList(3, 5));
    assertEquals(REGEXP_DEFAULTS, regexpReplace.options());
    assertSame(
        SqlLibraryOperators.REGEXP_REPLACE_5,
        assertInstanceOf(RexCall.class, regexpReplace.accept(toRex, Context.newContext()))
            .getOperator());
  }

  /** A regexp_replace declared after the standard one takes precedence, as for other functions. */
  @Test
  void calciteRegexpReplaceExportsALaterCustomDeclaration() {
    String urn = "extension:test:custom_regexp";
    List<SimpleExtension.ScalarFunctionVariant> functions =
        new ArrayList<>(extensions.scalarFunctions());
    functions.addAll(
        SimpleExtension.load(
                String.join(
                    "\n",
                    "%YAML 1.2",
                    "---",
                    "urn: " + urn,
                    "scalar_functions:",
                    "  - name: regexp_replace",
                    "    impls:",
                    "      - args:",
                    "          - { name: input, value: string }",
                    "          - { name: pattern, value: string }",
                    "          - { name: replacement, value: string }",
                    "        return: string"))
            .scalarFunctions());
    ScalarFunctionConverter custom = new ScalarFunctionConverter(functions, typeFactory);
    RexExpressionConverter customFromRex =
        new RexExpressionConverter(
            null,
            Stream.concat(
                    CallConverters.defaults(TypeConverter.DEFAULT).stream(), Stream.of(custom))
                .toList(),
            window,
            TypeConverter.DEFAULT);
    RexBuilder rex = creator.rex();
    RelDataType varchar = typeFactory.createSqlType(SqlTypeName.VARCHAR);
    RexNode call =
        rex.makeCall(
            SqlLibraryOperators.REGEXP_REPLACE_3,
            rex.makeInputRef(varchar, 0),
            rex.makeInputRef(varchar, 1),
            rex.makeInputRef(varchar, 2));
    Expression.ScalarFunctionInvocation exported =
        assertInstanceOf(Expression.ScalarFunctionInvocation.class, call.accept(customFromRex));
    assertEquals(urn, exported.declaration().urn());
  }

  /**
   * Calcite treats every REGEXP_REPLACE variant as equal to REGEXP_REPLACE_3, but these do not mean
   * regexp_replace: PostgreSQL's replaces only the first match, and BigQuery's takes {@code \1}
   * rather than {@code $1} as a backreference.
   */
  @Test
  void otherCalciteRegexpReplaceVariantsAreNotConverted() {
    RexBuilder rex = creator.rex();
    for (SqlOperator variant :
        List.of(
            SqlLibraryOperators.REGEXP_REPLACE_PG_3,
            SqlLibraryOperators.REGEXP_REPLACE_BIG_QUERY_3)) {
      RexNode call =
          rex.makeCall(
              variant, rex.makeLiteral("abcabc"), rex.makeLiteral("b"), rex.makeLiteral("x"));
      assertThrows(IllegalArgumentException.class, () -> call.accept(fromRex), variant::toString);
    }
  }

  /**
   * The other REGEXP_REPLACE variants stay unconverted when the catalog also holds a regexp_replace
   * that takes no arguments, which must not match the call with its operands dropped.
   */
  @Test
  void otherCalciteRegexpReplaceVariantsAreNotConvertedToANullaryDeclaration() {
    List<SimpleExtension.ScalarFunctionVariant> functions =
        new ArrayList<>(extensions.scalarFunctions());
    functions.addAll(
        SimpleExtension.load(
                String.join(
                    "\n",
                    "%YAML 1.2",
                    "---",
                    "urn: extension:test:nullary_regexp",
                    "scalar_functions:",
                    "  - name: regexp_replace",
                    "    impls:",
                    "      - args: []",
                    "        return: string"))
            .scalarFunctions());
    ScalarFunctionConverter custom = new ScalarFunctionConverter(functions, typeFactory);
    RexExpressionConverter customFromRex =
        new RexExpressionConverter(
            null,
            Stream.concat(
                    CallConverters.defaults(TypeConverter.DEFAULT).stream(), Stream.of(custom))
                .toList(),
            window,
            TypeConverter.DEFAULT);
    RexBuilder rex = creator.rex();
    for (SqlOperator variant :
        List.of(
            SqlLibraryOperators.REGEXP_REPLACE_PG_3,
            SqlLibraryOperators.REGEXP_REPLACE_BIG_QUERY_3)) {
      RexNode call =
          rex.makeCall(
              variant, rex.makeLiteral("abcabc"), rex.makeLiteral("b"), rex.makeLiteral("x"));
      assertThrows(
          IllegalArgumentException.class, () -> call.accept(customFromRex), variant::toString);
    }
  }

  /**
   * One Substrait function name selects one Calcite operator, so the 3- and 5-argument forms of
   * regexp_replace both look up {@code REGEXP_REPLACE_3}, and the argument count picks the
   * operator.
   */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "regexp_replace:str_str_str",
        "regexp_replace:vchar_vchar_vchar",
        "regexp_replace:str_str_str_i64_i64",
        "regexp_replace:vchar_vchar_vchar_i64_i64"
      })
  void regexpReplaceConvertsByArgumentCount(String key) {
    Type text = key.contains("vchar") ? R.varChar(16) : R.STRING;
    Rel scan =
        sb.namedScan(
            List.of("regexp_strings"),
            List.of("input", "pattern", "replacement", "pos", "occurrence"),
            List.of(text, text, text, R.I64, R.I64));
    int arity = key.endsWith("_i64_i64") ? 5 : 3;
    Project project =
        sb.project(
            input -> {
              List<FunctionArg> args = new ArrayList<>();
              for (int i = 0; i < arity; i++) {
                args.add(sb.fieldReference(input, i));
              }
              return List.of(
                  sb.scalarFn(
                      DefaultExtensionCatalog.FUNCTIONS_STRING, key, text, args, REGEXP_DEFAULTS));
            },
            sb.remap(5),
            scan);

    LogicalProject calcite =
        assertInstanceOf(LogicalProject.class, substraitToCalcite.convert(project));
    SqlOperator operator =
        assertInstanceOf(RexCall.class, calcite.getProjects().get(0)).getOperator();
    assertSame(
        arity == 3 ? SqlLibraryOperators.REGEXP_REPLACE_3 : SqlLibraryOperators.REGEXP_REPLACE_5,
        operator);
    assertFullRoundTrip(project);
  }

  private String regexpReplace(String input, String pattern, String replacement, Long... rest) {
    List<FunctionArg> args = new ArrayList<>();
    args.add(ExpressionCreator.string(false, input));
    args.add(ExpressionCreator.string(false, pattern));
    args.add(ExpressionCreator.string(false, replacement));
    String key = "regexp_replace:str_str_str";
    for (Long value : rest) {
      args.add(ExpressionCreator.i64(false, value));
    }
    if (rest.length > 0) {
      key += "_i64_i64";
    }
    RexNode rex =
        sb.scalarFn(DefaultExtensionCatalog.FUNCTIONS_STRING, key, R.STRING, args, List.of())
            .accept(toRex, Context.newContext());
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    return assertInstanceOf(RexLiteral.class, reduced.get(0)).getValueAs(String.class);
  }

  /** With no position and occurrence, every match is replaced, from the first character. */
  @ParameterizedTest
  @CsvSource({
    "17:50, '[0-9]?[0-9]:[0-9][0-9]', TIME, TIME",
    "Hello, Hel+?, 1, 1lo",
    "Hello, Hel+, 1, 1o",
    "dogcatdogdog, ^cat, dog, dogcatdogdog",
    "abcabcabc, [bc], d, addaddadd",
    "abc123abc, [0-9]+, abc, abcabcabc",
    "abc, (b), '[$1]', 'a[b]c'"
  })
  void regexpReplaceReplacesEveryMatchInCalcite(
      String input, String pattern, String replacement, String expected) {
    assertEquals(expected, regexpReplace(input, pattern, replacement));
  }

  /**
   * {@code position} is 1-based and {@code occurrence} counts matches from there; occurrence 0
   * replaces every match.
   */
  @ParameterizedTest
  @CsvSource({
    "abcabcabc, [bc], d, 1, 0, addaddadd",
    "abcabcabc, b, d, 1, 1, adcabcabc",
    "abcabcabc, b, d, 1, 2, abcadcabc",
    "abcabcabc, b, d, 1, 4, abcabcabc",
    "abcabcabc, b, d, 3, 0, abcadcadc",
    "abcabcabc, b, d, 3, 1, abcadcabc",
    "abcabcabc, b, d, 2, 1, adcabcabc"
  })
  void regexpReplaceFromPositionOfOccurrenceInCalcite(
      String input,
      String pattern,
      String replacement,
      long position,
      long occurrence,
      String expected) {
    assertEquals(expected, regexpReplace(input, pattern, replacement, position, occurrence));
  }
}
