package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.expression.ScalarFunctionConverter;
import io.substrait.isthmus.expression.WindowFunctionConverter;
import io.substrait.plan.Plan;
import io.substrait.relation.NamedScan;
import io.substrait.relation.Project;
import io.substrait.type.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.calcite.DataContexts;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

final class ListSortFunctionTest extends PlanTestBase {

  static final String CREATES = "CREATE TABLE lists (ints INT ARRAY, strs VARCHAR ARRAY)";

  private final ExpressionRexConverter toRex =
      new ExpressionRexConverter(
          typeFactory,
          new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory),
          new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
          TypeConverter.DEFAULT);

  private final RexExpressionConverter toSubstrait =
      new RexExpressionConverter(
          null,
          Stream.concat(
                  CallConverters.defaults(TypeConverter.DEFAULT).stream(),
                  Stream.of(new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory)))
              .collect(Collectors.toList()),
          new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
          TypeConverter.DEFAULT);

  @Test
  void sortWithoutDirectionConvertsToSortArray() {
    RexCall call = assertInstanceOf(RexCall.class, toRex(sort(intList(3, null, 1))));

    assertEquals(SqlLibraryOperators.SORT_ARRAY, call.getOperator());
    assertEquals(1, call.getOperands().size());
    // The call keeps the Substrait output type.
    assertEquals(SqlTypeName.ARRAY, call.getType().getSqlTypeName());
    assertEquals(SqlTypeName.INTEGER, call.getType().getComponentType().getSqlTypeName());
    assertTrue(call.getType().getComponentType().isNullable());
  }

  @ParameterizedTest
  @ValueSource(strings = {"ASC_NULLS_FIRST", "DESC_NULLS_LAST"})
  void sortDirectionBecomesTheAscendingOrderOperand(String direction) {
    RexCall call =
        assertInstanceOf(RexCall.class, toRex(sort(intList(3, null, 1), direction(direction))));

    assertEquals(SqlLibraryOperators.SORT_ARRAY, call.getOperator());
    assertEquals(2, call.getOperands().size());
    RexLiteral ascending = assertInstanceOf(RexLiteral.class, call.getOperands().get(1));
    assertEquals(direction.startsWith("ASC"), ascending.getValueAs(Boolean.class));
  }

  /** Calcite's SORT_ARRAY puts nulls first when ascending and last when descending. */
  static Stream<Arguments> sortedValues() {
    return Stream.of(
        Arguments.of(intList(3, null, 1), List.of(), Arrays.asList(null, 1, 3)),
        Arguments.of(
            intList(3, null, 1), List.of(direction("ASC_NULLS_FIRST")), Arrays.asList(null, 1, 3)),
        Arguments.of(
            intList(null, 2, null, 1),
            List.of(direction("ASC_NULLS_FIRST")),
            Arrays.asList(null, null, 1, 2)),
        Arguments.of(
            intList(3, null, 1), List.of(direction("DESC_NULLS_LAST")), Arrays.asList(3, 1, null)),
        Arguments.of(
            intList(null, 2, null, 1),
            List.of(direction("DESC_NULLS_LAST")),
            Arrays.asList(2, 1, null, null)),
        Arguments.of(
            intList(3, 1, 2),
            List.of(direction("ASC_NULLS_LAST", "ASC_NULLS_FIRST")),
            List.of(1, 2, 3)),
        Arguments.of(
            intList(3, 1, 2),
            List.of(direction("DESC_NULLS_FIRST", "desc_nulls_last")),
            List.of(3, 2, 1)));
  }

  @ParameterizedTest
  @MethodSource("sortedValues")
  void sortEvaluatesWithTheRequestedNullPlacement(
      Expression list, List<FunctionOption> options, List<Integer> expected) {
    assertEquals(expected, evaluate(toRex(sort(list, options))));
  }

  @Test
  void sortOfNullListIsNull() {
    Expression nullList = ExpressionCreator.typedNull(N.list(N.I32));
    RexNode rex =
        toRex(
            sb.scalarFn(
                DefaultExtensionCatalog.FUNCTIONS_LIST,
                "sort:list",
                N.list(N.I32),
                List.of(nullList),
                List.of(direction("DESC_NULLS_LAST"))));

    assertTrue(RexLiteral.isNullLiteral(reduce(rex)));
  }

  /** SORT_ARRAY places nulls only first when ascending and last when descending. */
  static Stream<Arguments> unsupportedOptions() {
    return Stream.of(
        Arguments.of(List.of(direction("ASC_NULLS_LAST"))),
        Arguments.of(List.of(direction("DESC_NULLS_FIRST"))),
        Arguments.of(List.of(direction("ASC_NULLS_LAST", "DESC_NULLS_FIRST"))),
        Arguments.of(List.of(direction("CLUSTERED"))),
        Arguments.of(List.of(direction())),
        Arguments.of(List.of(option("nulls", "FIRST"))));
  }

  @ParameterizedTest
  @MethodSource("unsupportedOptions")
  void sortRejectsUnsupportedOptions(List<FunctionOption> options) {
    Expression.ScalarFunctionInvocation sort = sort(intList(3, null, 1), options);

    assertThrows(UnsupportedOperationException.class, () -> toRex(sort));
  }

  @ParameterizedTest
  @ValueSource(strings = {"ASC_NULLS_FIRST", "DESC_NULLS_LAST"})
  void sortExportsItsDirection(String direction) {
    Expression.ScalarFunctionInvocation sort = sort(intList(3, null, 1), direction(direction));

    assertEquals(sort, toSubstrait(toRex(sort)));
  }

  @Test
  void sortWithoutDirectionExportsSortArrayDirection() {
    Expression.ScalarFunctionInvocation exported =
        toSubstrait(toRex(sort(intList(3, null, 1), List.of())));

    assertEquals(List.of(direction("ASC_NULLS_FIRST")), exported.options());
  }

  /** SORT_ARRAY with an order that is not a boolean literal has no direction to export. */
  @Test
  void sortArrayWithoutLiteralOrderIsNotConverted() {
    RelDataType listType =
        typeFactory.createArrayType(typeFactory.createSqlType(SqlTypeName.INTEGER), -1);
    RelDataType booleanType =
        typeFactory.createTypeWithNullability(typeFactory.createSqlType(SqlTypeName.BOOLEAN), true);
    for (RexNode order :
        List.of(
            creator.rex().makeInputRef(booleanType, 1),
            creator.rex().makeNullLiteral(booleanType))) {
      RexNode call =
          creator
              .rex()
              .makeCall(
                  listType,
                  SqlLibraryOperators.SORT_ARRAY,
                  List.of(creator.rex().makeInputRef(listType, 0), order));

      assertThrows(IllegalArgumentException.class, () -> call.accept(toSubstrait));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"ASC_NULLS_FIRST", "DESC_NULLS_LAST"})
  void sortRoundTrip(String direction) {
    for (Type listType : List.of(R.list(N.I32), N.list(R.I32), R.list(R.STRING))) {
      NamedScan table = sb.namedScan(List.of("t"), List.of("list"), List.of(listType));
      Project project =
          sb.project(
              input ->
                  List.of(
                      sb.scalarFn(
                          DefaultExtensionCatalog.FUNCTIONS_LIST,
                          "sort:list",
                          listType,
                          List.of(sb.fieldReference(input, 0)),
                          List.of(direction(direction)))),
              sb.remap(1),
              table);
      assertFullRoundTrip(project);
    }
  }

  @Test
  void sortArrayFromSql() throws Exception {
    String query =
        "SELECT sort_array(ints), sort_array(ints, true), sort_array(ints, false), "
            + "sort_array(strs, false) FROM lists";
    assertFullRoundTrip(query, CREATES);

    Plan plan = assertProtoPlanRoundrip(query, new SqlToSubstrait(), CREATES);
    Project project = assertInstanceOf(Project.class, plan.getRoots().get(0).getInput());
    List<String> directions = new ArrayList<>();
    for (Expression expression : project.getExpressions()) {
      Expression.ScalarFunctionInvocation call =
          assertInstanceOf(Expression.ScalarFunctionInvocation.class, expression);
      assertEquals("sort:list", call.declaration().key());
      assertEquals(1, call.arguments().size());
      directions.add(call.options().get(0).values().get(0));
    }
    assertEquals(
        List.of("ASC_NULLS_FIRST", "ASC_NULLS_FIRST", "DESC_NULLS_LAST", "DESC_NULLS_LAST"),
        directions);
  }

  private RexNode toRex(Expression expression) {
    return expression.accept(toRex, Context.newContext());
  }

  private Expression.ScalarFunctionInvocation toSubstrait(RexNode rex) {
    return assertInstanceOf(Expression.ScalarFunctionInvocation.class, rex.accept(toSubstrait));
  }

  private RexNode reduce(RexNode rex) {
    List<RexNode> reduced = new ArrayList<>();
    new RexExecutorImpl(DataContexts.EMPTY).reduce(creator.rex(), List.of(rex), reduced);
    return RexUtil.removeNullabilityCast(typeFactory, reduced.get(0));
  }

  private List<Integer> evaluate(RexNode rex) {
    RexNode result = reduce(rex);
    List<RexNode> elements =
        result instanceof RexCall ? ((RexCall) result).getOperands() : List.of(result);
    List<Integer> values = new ArrayList<>();
    for (RexNode element : elements) {
      RexLiteral literal =
          assertInstanceOf(RexLiteral.class, RexUtil.removeNullabilityCast(typeFactory, element));
      values.add(literal.isNull() ? null : literal.getValueAs(Integer.class));
    }
    return values;
  }

  private Expression.ScalarFunctionInvocation sort(Expression list, FunctionOption... options) {
    return sort(list, List.of(options));
  }

  private Expression.ScalarFunctionInvocation sort(Expression list, List<FunctionOption> options) {
    return sb.scalarFn(
        DefaultExtensionCatalog.FUNCTIONS_LIST,
        "sort:list",
        list.getType(),
        List.of(list),
        options);
  }

  private static FunctionOption direction(String... preferences) {
    return option("direction", preferences);
  }

  private static FunctionOption option(String name, String... preferences) {
    return FunctionOption.builder().name(name).addValues(preferences).build();
  }

  private static Expression intList(Integer... values) {
    return ExpressionCreator.list(
        false,
        Arrays.stream(values)
            .map(
                value ->
                    value == null
                        ? ExpressionCreator.typedNull(N.I32)
                        : ExpressionCreator.i32(true, value))
            .collect(Collectors.toList()));
  }
}
