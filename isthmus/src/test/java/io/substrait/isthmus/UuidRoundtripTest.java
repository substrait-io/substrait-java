package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.plan.Plan;
import io.substrait.relation.Project;
import io.substrait.type.TypeCreator;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * The uuid type and uuid literals survive SQL → Calcite → Substrait → protobuf → Substrait →
 * Calcite → Substrait.
 */
class UuidRoundtripTest extends PlanTestBase {
  static final String CREATES =
      "CREATE TABLE things (id UUID, parent UUID, ids UUID ARRAY, name VARCHAR)";

  @Test
  void selectUuidColumnLiteralAndNull() throws Exception {
    assertFullRoundTrip(
        "SELECT id, ids, CAST('00112233-4455-6677-8899-aabbccddeeff' AS UUID), CAST(NULL AS UUID)"
            + " FROM things",
        CREATES);
  }

  // The filter compares two columns: a cast literal in a filter, of any type, comes back from
  // Calcite folded into a literal, so it would not round-trip unchanged.
  @Test
  void filterAndCoalesceOnUuid() throws Exception {
    assertFullRoundTrip(
        "SELECT COALESCE(parent, CAST('ffffffff-ffff-ffff-ffff-ffffffffffff' AS UUID)) FROM things"
            + " WHERE id <> parent",
        CREATES);
  }

  @Test
  void uuidLiteralAndNullSurviveProtobuf() throws Exception {
    Plan plan =
        assertProtoPlanRoundrip(
            "SELECT CAST('00112233-4455-6677-8899-aabbccddeeff' AS UUID), CAST(NULL AS UUID)"
                + " FROM things",
            new SqlToSubstrait(),
            CREATES);

    Project project = assertInstanceOf(Project.class, plan.getRoots().get(0).getInput());
    List<Expression> expressions = project.getExpressions();
    assertEquals(
        List.of(
            ExpressionCreator.uuid(false, UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")),
            ExpressionCreator.typedNull(TypeCreator.NULLABLE.UUID)),
        expressions.subList(expressions.size() - 2, expressions.size()));
  }
}
