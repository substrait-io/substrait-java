package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.isthmus.sql.SubstraitSqlDialect;
import io.substrait.plan.Plan;
import io.substrait.relation.Rel;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** A plan with string literals outside ISO-8859-1 converts to SQL. */
class MultiByteStringLiteralSqlTest extends PlanTestBase {
  static Stream<Expression.Literal> multiByteLiterals() {
    return Stream.of(
        ExpressionCreator.string(false, "😊a"),
        ExpressionCreator.varChar(false, "😊a", 5),
        // A character outside the Basic Multilingual Plane in a fixedchar, such as an emoji.
        ExpressionCreator.fixedChar(false, "😊a"),
        ExpressionCreator.fixedChar(false, "中文 "));
  }

  @ParameterizedTest
  @MethodSource("multiByteLiterals")
  void projectedLiteralConvertsToSql(Expression.Literal literal) {
    Rel scan = sb.namedScan(List.of("T"), List.of("X"), List.of(R.I32));
    Rel project = sb.project(input -> List.of(literal), sb.remap(1), scan);
    Plan plan = sb.plan(sb.root(project, List.of("result")));

    String sql =
        new SubstraitToSql(converterProvider).convert(plan, SubstraitSqlDialect.DEFAULT).get(0);

    String value =
        literal instanceof Expression.FixedCharLiteral
            ? ((Expression.FixedCharLiteral) literal).value()
            : literal instanceof Expression.VarCharLiteral
                ? ((Expression.VarCharLiteral) literal).value()
                : ((Expression.StrLiteral) literal).value();
    assertTrue(sql.contains("'" + value + "'"), sql);
  }
}
