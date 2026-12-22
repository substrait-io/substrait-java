package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.substrait.expression.Expression;
import io.substrait.expression.FunctionOption;
import io.substrait.isthmus.sql.SubstraitCreateStatementParser;
import io.substrait.relation.Project;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LogarithmicFunctionTest extends PlanTestBase {

  static String CREATES =
      "CREATE TABLE numbers (i8 TINYINT, i16 SMALLINT, i32 INT, i64 BIGINT, fp32 REAL, fp64 DOUBLE)";

  @ParameterizedTest
  @ValueSource(strings = {"fp32", "fp64"})
  void ln(String column) throws Exception {
    String query = String.format("SELECT ln(%s) FROM numbers", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"fp32", "fp64"})
  void log10(String column) throws Exception {
    String query = String.format("SELECT log10(%s) FROM numbers", column);
    assertFullRoundTrip(query, CREATES);
  }

  @ParameterizedTest
  @ValueSource(strings = {"i64", "fp32", "fp64"})
  void log2(String column) throws Exception {
    String query = String.format("SELECT log2(%s) FROM numbers", column);
    assertFullRoundTrip(query, CREATES);
  }

  /** LN and LOG10 raise for zero and negative inputs, and LOG2 returns null for them. */
  @ParameterizedTest
  @ValueSource(strings = {"fp32", "fp64"})
  void logarithmsExportTheirNonPositiveInputBehavior(String column) throws Exception {
    String query = String.format("SELECT ln(%1$s), log10(%1$s), log2(%1$s) FROM numbers", column);
    Project project =
        (Project)
            new SqlToSubstrait()
                .convert(
                    query, SubstraitCreateStatementParser.processCreateStatementsToCatalog(CREATES))
                .getRoots()
                .get(0)
                .getInput();
    List<FunctionOption> raising =
        List.of(option("on_domain_error", "ERROR"), option("on_log_zero", "ERROR"));
    List<List<FunctionOption>> expected =
        List.of(raising, raising, List.of(option("on_domain_error", "NULL")));
    for (int i = 0; i < expected.size(); i++) {
      Expression.ScalarFunctionInvocation function =
          (Expression.ScalarFunctionInvocation) project.getExpressions().get(i);
      assertEquals(expected.get(i), function.options(), function.declaration().key());
    }
  }

  private static FunctionOption option(String name, String value) {
    return FunctionOption.builder().name(name).addValues(value).build();
  }
}
