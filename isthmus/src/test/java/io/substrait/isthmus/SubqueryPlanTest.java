package io.substrait.isthmus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.util.JsonFormat;
import io.substrait.isthmus.expression.RexExpressionConverter;
import io.substrait.isthmus.sql.SubstraitCreateStatementParser;
import io.substrait.plan.ProtoPlanConverter;
import io.substrait.proto.Expression;
import io.substrait.proto.Expression.Subquery.SetPredicate.PredicateOp;
import io.substrait.proto.FilterRel;
import io.substrait.proto.Plan;
import java.io.IOException;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParseException;
import org.junit.jupiter.api.Test;

class SubqueryPlanTest extends PlanTestBase {
  // TODO: Add a roundtrip test once the ProtoRelConverter is committed and updated to support
  // subqueries

  @Test
  void nestedOuterFieldKeepsItsCorrelationAnchor() throws SqlParseException {
    CalciteCatalogReader catalog =
        SubstraitCreateStatementParser.processCreateStatementsToCatalog(
            "CREATE TABLE outer_table (id INTEGER NOT NULL, s ROW(v INTEGER NOT NULL) NOT NULL);"
                + "CREATE TABLE inner_table (id INTEGER NOT NULL, s ROW(v INTEGER NOT NULL) NOT NULL)");
    io.substrait.plan.Plan pojo =
        toSubstraitPlan(
            "SELECT o.id FROM outer_table o WHERE EXISTS"
                + " (SELECT 1 FROM inner_table i WHERE i.id = o.s.v)",
            catalog);
    Plan plan = toProto(pojo);

    FilterRel outerFilter =
        plan.getRelations(0).getRoot().getInput().getProject().getInput().getFilter();
    FilterRel innerFilter =
        outerFilter.getCondition().getSubquery().getSetPredicate().getTuples().getFilter();
    Expression.FieldReference outerField =
        innerFilter.getCondition().getScalarFunction().getArguments(1).getValue().getSelection();

    assertTrue(outerFilter.getInput().getRead().getCommon().hasRelAnchor());
    assertTrue(outerField.hasOuterReference());
    assertTrue(outerField.getOuterReference().hasRelReference());
    assertEquals(
        outerFilter.getInput().getRead().getCommon().getRelAnchor(),
        outerField.getOuterReference().getRelReference());
    assertEquals(1, outerField.getDirectReference().getStructField().getField());
    assertTrue(outerField.getDirectReference().getStructField().hasChild());
    assertEquals(
        0, outerField.getDirectReference().getStructField().getChild().getStructField().getField());
    assertTrue(
        innerFilter
            .getCondition()
            .getScalarFunction()
            .getArguments(0)
            .getValue()
            .getSelection()
            .hasRootReference());

    assertEquals(
        "Nested field access in outer references is not yet supported",
        assertThrows(
                UnsupportedOperationException.class,
                () -> new ProtoPlanConverter(extensions).from(plan))
            .getMessage());
    assertEquals(
        "Nested field access in outer references is not yet supported",
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                    new SubstraitToCalcite(converterProvider, catalog)
                        .convert(pojo.getRoots().get(0)))
            .getMessage());
  }

  @Test
  void existsCorrelatedSubquery() throws SqlParseException {
    SqlToSubstrait s = new SqlToSubstrait();
    Plan plan =
        toProto(
            s.convert(
                "select l_partkey from lineitem where exists (select o_orderdate from orders where o_orderkey = l_orderkey)",
                TPCH_CATALOG));

    Expression.Subquery subquery =
        plan.getRelations(0)
            .getRoot()
            .getInput()
            .getProject()
            .getInput()
            .getFilter()
            .getCondition()
            .getSubquery();

    assertTrue(subquery.hasSetPredicate());
    assertSame(PredicateOp.PREDICATE_OP_EXISTS, subquery.getSetPredicate().getPredicateOp());

    FilterRel setPredicateFilter =
        subquery
            .getSetPredicate()
            .getTuples()
            .getFilter(); // exits (select ... from orders where o_orderkey = l_orderkey)

    Expression.FieldReference correlatedCol =
        setPredicateFilter
            .getCondition()
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSelection(); // l_orderkey

    assertEquals(0, correlatedCol.getDirectReference().getStructField().getField());
    // Correlated references are now emitted in the id-based form (rel_reference) rather than
    // steps_out; see OuterReferenceConverter.
    assertTrue(correlatedCol.getOuterReference().hasRelReference());
  }

  @Test
  void uniqueCorrelatedSubquery() throws IOException, SqlParseException {
    SqlToSubstrait s = new SqlToSubstrait();
    Plan plan =
        toProto(
            s.convert(
                "select l_partkey from lineitem where unique (select o_orderdate from orders where o_orderkey = l_orderkey)",
                TPCH_CATALOG));

    Expression.Subquery subquery =
        plan.getRelations(0)
            .getRoot()
            .getInput()
            .getProject()
            .getInput()
            .getFilter()
            .getCondition()
            .getSubquery();

    assertTrue(subquery.hasSetPredicate());
    FilterRel setPredicateFilter =
        subquery
            .getSetPredicate()
            .getTuples()
            .getProject()
            .getInput()
            .getFilter(); // unique (select ... from orders where o_orderkey = l_orderkey)

    assertTrue(subquery.hasSetPredicate());
    assertSame(PredicateOp.PREDICATE_OP_UNIQUE, subquery.getSetPredicate().getPredicateOp());

    Expression.FieldReference correlatedCol =
        setPredicateFilter
            .getCondition()
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSelection(); // l_orderkey

    assertEquals(0, correlatedCol.getDirectReference().getStructField().getField());
    // Correlated references are now emitted in the id-based form (rel_reference) rather than
    // steps_out; see OuterReferenceConverter.
    assertTrue(correlatedCol.getOuterReference().hasRelReference());
  }

  @Test
  void inPredicateCorrelatedSubQuery() throws IOException, SqlParseException {
    SqlToSubstrait s = new SqlToSubstrait();
    String sql =
        "select l_orderkey from lineitem where l_partkey in (select p_partkey from part where p_partkey = l_partkey)";
    Plan plan = toProto(s.convert(sql, TPCH_CATALOG));

    Expression.Subquery subquery =
        plan.getRelations(0)
            .getRoot()
            .getInput()
            .getProject()
            .getInput()
            .getFilter()
            .getCondition()
            .getSubquery();

    assertTrue(subquery.hasInPredicate());
    FilterRel insubqueryFilter =
        subquery
            .getInPredicate()
            .getHaystack()
            .getProject()
            .getInput()
            .getFilter(); // p_partkey = l_partkey

    Expression.FieldReference correlatedCol =
        insubqueryFilter
            .getCondition()
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSelection(); // l_partkey

    assertEquals(1, correlatedCol.getDirectReference().getStructField().getField());
    // Correlated references are now emitted in the id-based form (rel_reference) rather than
    // steps_out; see OuterReferenceConverter.
    assertTrue(correlatedCol.getOuterReference().hasRelReference());
  }

  @Test
  void notInPredicateCorrelatedSubquery() throws IOException, SqlParseException {
    SqlToSubstrait s = new SqlToSubstrait();
    String sql =
        "select l_orderkey from lineitem where l_partkey not in (select p_partkey from part where p_partkey = l_partkey)";
    Plan plan = toProto(s.convert(sql, TPCH_CATALOG));
    Expression.Subquery subquery =
        plan.getRelations(0)
            .getRoot()
            .getInput()
            .getProject()
            .getInput()
            .getFilter()
            .getCondition()
            .getScalarFunction()
            .getArguments(0)
            .getValue()
            .getSubquery();

    assertTrue(subquery.hasInPredicate());
    FilterRel insubqueryFilter =
        subquery
            .getInPredicate()
            .getHaystack()
            .getProject()
            .getInput()
            .getFilter(); // p_partkey = l_partkey

    Expression.FieldReference correlatedCol =
        insubqueryFilter
            .getCondition()
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSelection(); // l_partkey

    assertEquals(1, correlatedCol.getDirectReference().getStructField().getField());
    // Correlated references are now emitted in the id-based form (rel_reference) rather than
    // steps_out; see OuterReferenceConverter.
    assertTrue(correlatedCol.getOuterReference().hasRelReference());
  }

  @Test
  void existsNestedCorrelatedSubquery() throws IOException, SqlParseException {
    SqlToSubstrait s = new SqlToSubstrait();
    String sql =
        "SELECT p_partkey\n"
            + "FROM part p\n"
            + "WHERE EXISTS\n"
            + "    (SELECT *\n"
            + "     FROM lineitem l\n"
            + "     WHERE l.l_partkey = p.p_partkey\n"
            + "       AND UNIQUE\n"
            + "         (SELECT *\n"
            + "          FROM partsupp ps\n"
            + "          WHERE ps.ps_partkey = p.p_partkey\n"
            + "          AND   PS.ps_suppkey = l.l_suppkey))";
    Plan plan = toProto(s.convert(sql, TPCH_CATALOG));

    Expression.Subquery outer_subquery =
        plan.getRelations(0)
            .getRoot()
            .getInput()
            .getProject()
            .getInput()
            .getFilter()
            .getCondition() // exists( select ...)
            .getSubquery();

    assertTrue(outer_subquery.hasSetPredicate());
    assertSame(PredicateOp.PREDICATE_OP_EXISTS, outer_subquery.getSetPredicate().getPredicateOp());

    FilterRel exists_filter =
        outer_subquery
            .getSetPredicate()
            .getTuples()
            .getFilter(); // l.l_partkey = p.p_partkey and unique (...)

    Expression.Subquery inner_subquery =
        exists_filter.getCondition().getScalarFunction().getArguments(1).getValue().getSubquery();
    assertTrue(inner_subquery.hasSetPredicate());

    assertSame(PredicateOp.PREDICATE_OP_UNIQUE, inner_subquery.getSetPredicate().getPredicateOp());

    Expression inner_subquery_condition =
        inner_subquery.getSetPredicate().getTuples().getFilter().getCondition();

    Expression inner_subquery_cond1 =
        inner_subquery_condition
            .getScalarFunction()
            .getArguments(0)
            .getValue(); // ps.ps_partkey = p.p_partkey
    Expression inner_subquery_cond2 =
        inner_subquery_condition
            .getScalarFunction()
            .getArguments(1)
            .getValue(); // PS.ps_suppkey = l.l_suppkey

    Expression.FieldReference correlatedCol1 =
        inner_subquery_cond1
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSelection(); // p.p_partkey
    assertEquals(0, correlatedCol1.getDirectReference().getStructField().getField());
    assertTrue(correlatedCol1.getOuterReference().hasRelReference());

    Expression.FieldReference correlatedCol2 =
        inner_subquery_cond2
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSelection(); // l.l_suppkey
    assertEquals(2, correlatedCol2.getDirectReference().getStructField().getField());
    // The two correlated columns reference different outer relations, so distinct rel anchors.
    assertTrue(correlatedCol2.getOuterReference().hasRelReference());
    assertNotEquals(
        correlatedCol1.getOuterReference().getRelReference(),
        correlatedCol2.getOuterReference().getRelReference());
  }

  @Test
  void nestedScalarCorrelatedSubquery() throws IOException, SqlParseException {
    SqlToSubstrait s = new SqlToSubstrait();
    String sql = asString("subquery/nested_scalar_subquery_in_filter.sql");
    Plan plan = toProto(s.convert(sql, TPCH_CATALOG));
    String planText = JsonFormat.printer().includingDefaultValueFields().print(plan);

    System.out.println(planText);

    Expression.Subquery outer_subquery =
        plan.getRelations(0)
            .getRoot()
            .getInput()
            .getProject()
            .getInput()
            .getFilter()
            .getCondition() // p_size < ( select ...)
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSubquery();

    assertTrue(outer_subquery.hasScalar());

    Expression.Subquery inner_subquery =
        outer_subquery
            .getScalar()
            .getInput()
            .getAggregate()
            .getInput()
            .getProject()
            .getInput()
            .getFilter()
            .getCondition()
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSubquery();

    Expression inner_subquery_condition =
        inner_subquery.getScalar().getInput().getAggregate().getInput().getFilter().getCondition();

    Expression inner_subquery_cond1 =
        inner_subquery_condition
            .getScalarFunction()
            .getArguments(0)
            .getValue(); // ps.ps_partkey = p.p_partkey
    Expression inner_subquery_cond2 =
        inner_subquery_condition
            .getScalarFunction()
            .getArguments(1)
            .getValue(); // PS.ps_suppkey = l.l_suppkey

    Expression.FieldReference correlatedCol1 =
        inner_subquery_cond1
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSelection(); // p.p_partkey
    assertEquals(0, correlatedCol1.getDirectReference().getStructField().getField());
    assertTrue(correlatedCol1.getOuterReference().hasRelReference());

    Expression.FieldReference correlatedCol2 =
        inner_subquery_cond2
            .getScalarFunction()
            .getArguments(1)
            .getValue()
            .getSelection(); // l.l_suppkey
    assertEquals(2, correlatedCol2.getDirectReference().getStructField().getField());
    // The two correlated columns reference different outer relations, so distinct rel anchors.
    assertTrue(correlatedCol2.getOuterReference().hasRelReference());
    assertNotEquals(
        correlatedCol1.getOuterReference().getRelReference(),
        correlatedCol2.getOuterReference().getRelReference());
  }

  @Test
  void correlatedScalarSubQueryInSelect() throws Exception {
    String sql = asString("subquery/nested_scalar_subquery_in_select.sql");
    assertSqlSubstraitRelRoundTrip(sql);
  }

  /**
   * A converter built without a relation visitor converts expressions that stand alone -- an
   * extended expression among them -- so a subquery cannot be converted on it. No SQL reaches this
   * guard today, so the converter is pinned directly.
   */
  @Test
  void aSubqueryIsRejectedWhereThereIsNoRelationVisitor() {
    RexSubQuery subQuery = RexSubQuery.scalar(builder.values(new String[] {"a"}, 1).build());

    UnsupportedOperationException rejected =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                ConverterProvider.DEFAULT.getRexExpressionConverter(null).visitSubQuery(subQuery));
    assertTrue(rejected.getMessage().contains("no relation visitor"), rejected.getMessage());
  }

  /** The same for an outer reference, which is bound by a relation there is none of here. */
  @Test
  void anOuterReferenceIsRejectedWhereThereIsNoRelationVisitor() {
    RexBuilder rexBuilder = builder.getRexBuilder();
    RexFieldAccess fieldAccess =
        (RexFieldAccess)
            rexBuilder.makeFieldAccess(
                rexBuilder.makeCorrel(
                    builder.values(new String[] {"a"}, 1).build().getRowType(),
                    new CorrelationId(0)),
                0);

    UnsupportedOperationException rejected =
        assertThrows(
            UnsupportedOperationException.class,
            () ->
                ConverterProvider.DEFAULT
                    .getRexExpressionConverter(null)
                    .visitFieldAccess(fieldAccess));
    assertTrue(rejected.getMessage().contains("no relation visitor"), rejected.getMessage());
  }

  /**
   * The message for a call this converter cannot convert names its operands' types, and reading
   * them off the nodes is what keeps it about the call: converting an operand again would report
   * that operand's own failure -- a subquery where there is no relation visitor -- in place of it.
   */
  @Test
  void anUnconvertibleCallWithASubqueryOperandReportsTheCall() {
    RexBuilder rexBuilder = builder.getRexBuilder();
    RexNode subQuery = RexSubQuery.scalar(builder.values(new String[] {"a"}, 1).build());
    RexNode call =
        rexBuilder.makeCall(
            subQuery.getType(),
            SqlStdOperatorTable.TRUNCATE,
            java.util.List.of(subQuery, subQuery));

    IllegalArgumentException reported =
        assertThrows(
            IllegalArgumentException.class,
            () -> call.accept(ConverterProvider.DEFAULT.getRexExpressionConverter(null)));
    assertTrue(reported.getMessage().startsWith("Unable to convert call"), reported.getMessage());
  }

  /**
   * The same for a windowed call: three of the four {@link RexExpressionConverter} constructors
   * leave the window function converter null, and a converter built by one of them names what is
   * missing rather than dereferencing it.
   */
  @Test
  void aWindowedCallIsRejectedWhereThereIsNoWindowFunctionConverter() {
    builder.values(new String[] {"a"}, 1);
    RexNode over =
        builder
            .aggregateCall(SqlStdOperatorTable.ROW_NUMBER)
            .over()
            .orderBy(builder.field("a"))
            .rowsUnbounded()
            .toRex();

    UnsupportedOperationException rejected =
        assertThrows(
            UnsupportedOperationException.class, () -> over.accept(new RexExpressionConverter()));
    assertTrue(
        rejected.getMessage().contains("no window function converter"), rejected.getMessage());
  }
}
