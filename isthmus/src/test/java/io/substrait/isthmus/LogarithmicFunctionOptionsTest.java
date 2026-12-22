package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import io.substrait.type.Type;
import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.calcite.DataContext;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.tools.RelRunners;
import org.junit.jupiter.api.Test;

class LogarithmicFunctionOptionsTest extends PlanTestBase {
  private static final List<String> TAGS = List.of("i64", "fp32", "fp64", "dec");

  private final ExpressionRexConverter toRex =
      new ExpressionRexConverter(
          typeFactory,
          new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory),
          new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
          TypeConverter.DEFAULT);

  /** Evaluates the call with its operand replaced by a runtime input of the given value. */
  private Object execute(RexNode call, Number a) throws Exception {
    RexCall original = (RexCall) call;
    CalciteSchema schema = CalciteSchema.createRootSchema(false);
    schema.add("inputs", new RuntimeInputs(original, a));
    RelBuilder runtimeBuilder = converterProvider.getRelBuilder(schema);
    RelNode input = runtimeBuilder.scan("inputs").build();
    call =
        runtimeBuilder
            .getRexBuilder()
            .makeCall(
                original.getType(),
                original.getOperator(),
                List.of(runtimeBuilder.getRexBuilder().makeInputRef(input, 0)));
    RelNode project = LogicalProject.create(input, List.of(), List.of(call), List.of("result"));
    try (PreparedStatement statement = RelRunners.run(project);
        ResultSet result = statement.executeQuery()) {
      if (!result.next()) {
        throw new IllegalStateException("No result row");
      }
      return result.getObject(1);
    }
  }

  private static class RuntimeInputs extends AbstractTable implements ScannableTable {
    private final RexCall call;
    private final Object[] values;

    private RuntimeInputs(RexCall call, Number a) {
      this.call = call;
      Object value;
      switch (call.getOperands().get(0).getType().getSqlTypeName()) {
        case BIGINT:
          value = a.longValue();
          break;
        case REAL:
          value = a.floatValue();
          break;
        case DECIMAL:
          value = new BigDecimal(a.toString());
          break;
        default:
          value = a.doubleValue();
      }
      values = new Object[] {value};
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory factory) {
      return factory.builder().add("a", call.getOperands().get(0).getType()).build();
    }

    @Override
    public Enumerable<Object[]> scan(DataContext context) {
      return Linq4j.asEnumerable(new Object[][] {values});
    }
  }

  private Expression.ScalarFunctionInvocation invocation(
      String name, String tag, List<FunctionOption> options) {
    Expression one;
    switch (tag) {
      case "i64":
        one = ExpressionCreator.i64(false, 1);
        break;
      case "fp32":
        one = ExpressionCreator.fp32(false, 1);
        break;
      case "dec":
        one = ExpressionCreator.decimal(false, BigDecimal.ONE, 10, 2);
        break;
      default:
        one = ExpressionCreator.fp64(false, 1);
    }
    return sb.scalarFn(
        DefaultExtensionCatalog.FUNCTIONS_LOGARITHMIC,
        name + ":" + tag,
        tag.equals("fp32") ? Type.withNullability(true).FP32 : Type.withNullability(true).FP64,
        List.of(one),
        options);
  }

  private FunctionOption option(String name, String... values) {
    return FunctionOption.builder().name(name).addValues(values).build();
  }

  private Expression.ScalarFunctionInvocation export(RexNode rex) {
    ScalarFunctionConverter scalar =
        new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory);
    RexExpressionConverter converter =
        new RexExpressionConverter(
            null,
            Stream.concat(
                    CallConverters.defaults(TypeConverter.DEFAULT).stream(), Stream.of(scalar))
                .toList(),
            new WindowFunctionConverter(extensions.windowFunctions(), typeFactory),
            TypeConverter.DEFAULT);
    return (Expression.ScalarFunctionInvocation) rex.accept(converter);
  }

  private void assertRaises(RexNode rex, Number value) {
    Exception failure = assertThrows(Exception.class, () -> execute(rex, value), value.toString());
    Throwable root = failure;
    while (root.getCause() != null) {
      root = root.getCause();
    }
    assertTrue(root instanceof IllegalArgumentException, root.toString());
  }

  @Test
  void lnAndLog10HonorErrorForNegativeAndZeroInputsInBothDirections() throws Exception {
    List<FunctionOption> honored =
        List.of(option("on_domain_error", "ERROR"), option("on_log_zero", "ERROR"));
    for (String name : List.of("ln", "log10")) {
      SqlOperator expected = name.equals("ln") ? SqlStdOperatorTable.LN : SqlStdOperatorTable.LOG10;
      for (String tag : TAGS) {
        for (List<FunctionOption> options :
            List.of(
                List.of(option("on_domain_error", "ERROR")),
                List.of(option("on_log_zero", "ERROR")),
                List.of(option("ON_DOMAIN_ERROR", "NAN", "error"), option("on_log_zero", "ERROR")),
                List.of(option("on_log_zero", "MINUS_INFINITY", "NAN", "ERROR")))) {
          RexCall rex =
              (RexCall) invocation(name, tag, options).accept(toRex, Context.newContext());
          assertEquals(expected, rex.getOperator(), name + ":" + tag);
          assertRaises(rex, -1);
          assertRaises(rex, 0);
          assertEquals(
              name.equals("ln") ? Math.log(10) : 1.0,
              ((Number) execute(rex, 10)).doubleValue(),
              1e-6);
          Expression.ScalarFunctionInvocation exported = export(rex);
          assertEquals(name + ":" + tag, exported.declaration().key());
          assertEquals(honored, exported.options());
          assertRaises(exported.accept(toRex, Context.newContext()), 0);
        }
      }
      RexNode fp64 =
          invocation(name, "fp64", List.of(option("on_domain_error", "ERROR")))
              .accept(toRex, Context.newContext());
      assertRaises(fp64, Double.NEGATIVE_INFINITY);
      assertRaises(fp64, -0.0);
      assertTrue(Double.isNaN((Double) execute(fp64, Double.NaN)));
    }
  }

  @Test
  void log2HonorsNullForNegativeInputsInBothDirections() throws Exception {
    for (String tag : TAGS) {
      for (List<String> preferences : List.of(List.of("NULL"), List.of("ERROR", "nan", "null"))) {
        RexCall rex =
            (RexCall)
                invocation(
                        "log2",
                        tag,
                        List.of(
                            FunctionOption.builder()
                                .name("on_domain_error")
                                .values(preferences)
                                .build()))
                    .accept(toRex, Context.newContext());
        assertEquals(SqlLibraryOperators.LOG2, rex.getOperator(), tag);
        assertNull(execute(rex, -1), tag);
        assertEquals(3.0, ((Number) execute(rex, 8)).doubleValue(), 1e-9);
        Expression.ScalarFunctionInvocation exported = export(rex);
        assertEquals("log2:" + tag, exported.declaration().key());
        assertEquals(List.of(option("on_domain_error", "NULL")), exported.options());
        assertNull(execute(exported.accept(toRex, Context.newContext()), -1), tag);
      }
    }
    RexNode fp64 =
        invocation("log2", "fp64", List.of(option("on_domain_error", "NULL")))
            .accept(toRex, Context.newContext());
    assertNull(execute(fp64, Double.NEGATIVE_INFINITY));
  }

  @Test
  void behaviorsTheOperatorsDoNotImplementAreRejected() throws Exception {
    for (String tag : TAGS) {
      for (String name : List.of("ln", "log10")) {
        for (FunctionOption unsupported :
            List.of(
                option("on_domain_error", "NAN"),
                option("on_domain_error", "NULL"),
                option("on_log_zero", "NAN"),
                option("on_log_zero", "MINUS_INFINITY"))) {
          assertThrows(
              UnsupportedOperationException.class,
              () -> invocation(name, tag, List.of(unsupported)).accept(toRex, Context.newContext()),
              name + ":" + tag + " " + unsupported);
        }
      }
      for (FunctionOption unsupported :
          List.of(
              option("on_domain_error", "NAN"),
              option("on_domain_error", "ERROR"),
              option("on_log_zero", "NAN"),
              option("on_log_zero", "ERROR"),
              option("on_log_zero", "MINUS_INFINITY"))) {
        assertThrows(
            UnsupportedOperationException.class,
            () -> invocation("log2", tag, List.of(unsupported)).accept(toRex, Context.newContext()),
            "log2:" + tag + " " + unsupported);
      }
    }
    // LOG2 returns null at zero, which is none of the declared on_log_zero behaviors.
    RexNode log2 = invocation("log2", "fp64", List.of()).accept(toRex, Context.newContext());
    assertNull(execute(log2, 0));
    // A required result cannot hold the null that LOG2 returns out of its domain.
    Expression.ScalarFunctionInvocation required =
        Expression.ScalarFunctionInvocation.builder()
            .from(invocation("log2", "fp64", List.of(option("on_domain_error", "NULL"))))
            .outputType(R.FP64)
            .build();
    assertThrows(
        UnsupportedOperationException.class, () -> required.accept(toRex, Context.newContext()));
    RexNode requiredLog2 =
        Expression.ScalarFunctionInvocation.builder()
            .from(required)
            .options(List.of())
            .build()
            .accept(toRex, Context.newContext());
    assertEquals(List.of(), export(requiredLog2).options());
    // A supported preference for one option does not admit an unsupported one for another.
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            invocation(
                    "log2",
                    "fp64",
                    List.of(option("on_domain_error", "NULL"), option("on_log_zero", "ERROR")))
                .accept(toRex, Context.newContext()));
  }

  @Test
  void roundingPreferencesAreRejected() {
    for (String name : List.of("ln", "log10", "log2")) {
      for (String tag : TAGS) {
        for (String rounding :
            List.of("TIE_TO_EVEN", "TIE_AWAY_FROM_ZERO", "TRUNCATE", "CEILING", "FLOOR")) {
          assertThrows(
              UnsupportedOperationException.class,
              () ->
                  invocation(name, tag, List.of(option("rounding", rounding)))
                      .accept(toRex, Context.newContext()),
              name + ":" + tag + " " + rounding);
        }
      }
    }
  }

  @Test
  void unknownEmptyAndUndeclaredPreferencesAreRejected() {
    for (List<FunctionOption> options :
        List.of(
            List.of(option("on_domain_error")),
            List.of(option("unknown", "ERROR")),
            List.of(option("on_domain_error", "NONE")),
            List.of(option("on_domain_error", "NONE", "ERROR")))) {
      assertThrows(
          UnsupportedOperationException.class,
          () -> invocation("ln", "fp64", options).accept(toRex, Context.newContext()),
          options.toString());
    }
  }

  @Test
  void callsWithoutOptionsKeepTheExistingOperators() throws Exception {
    for (String tag : TAGS) {
      assertEquals(SqlStdOperatorTable.LN, operator(invocation("ln", tag, List.of())));
      assertEquals(SqlStdOperatorTable.LOG10, operator(invocation("log10", tag, List.of())));
      assertEquals(SqlLibraryOperators.LOG2, operator(invocation("log2", tag, List.of())));
    }
  }

  private SqlOperator operator(Expression.ScalarFunctionInvocation invocation) {
    return ((RexCall) invocation.accept(toRex, Context.newContext())).getOperator();
  }

  @Test
  void customOperatorsDoNotInheritNativeOptions() {
    ScalarFunctionConverter custom =
        new ScalarFunctionConverter(extensions.scalarFunctions(), typeFactory) {
          @Override
          public Optional<SqlOperator> getSqlOperatorFromSubstraitFunc(
              String key, Type outputType) {
            return Optional.of(SqlLibraryOperators.LOG);
          }
        };
    assertEquals(
        Optional.of(SqlLibraryOperators.LOG),
        custom.getSqlOperatorFromSubstraitFunc(invocation("ln", "fp64", List.of())));
    assertThrows(
        UnsupportedOperationException.class,
        () ->
            custom.getSqlOperatorFromSubstraitFunc(
                invocation("ln", "fp64", List.of(option("on_domain_error", "ERROR")))));
  }
}
