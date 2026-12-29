package io.substrait.extendedexpression;

import io.substrait.TestBase;
import io.substrait.dsl.SubstraitBuilder;
import io.substrait.expression.AggregateFunctionInvocation;
import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FieldReference;
import io.substrait.expression.FunctionOption;
import io.substrait.expression.ImmutableFieldReference;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.SimpleExtension;
import io.substrait.relation.Aggregate;
import io.substrait.type.NamedStruct;
import io.substrait.type.Type;
import io.substrait.type.TypeCreator;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class ExtendedExpressionRoundTripTest extends TestBase {

  private static Stream<Arguments> expressionReferenceProvider() {
    return Stream.of(
        Arguments.of(getI32LiteralExpression()),
        Arguments.of(getFieldReferenceExpression()),
        Arguments.of(getScalarFunctionExpression()),
        Arguments.of(getAggregateFunctionReference()));
  }

  @ParameterizedTest
  @MethodSource("expressionReferenceProvider")
  void testRoundTrip(ExtendedExpression.ExpressionReferenceBase expressionReference) {
    List<ExtendedExpression.ExpressionReferenceBase> expressionReferences = new ArrayList<>();
    expressionReferences.add(expressionReference);
    NamedStruct namedStruct = getImmutableNamedStruct();
    assertExtendedExpressionOperation(expressionReferences, namedStruct);
  }

  @Test
  void preservesAggregateOrderingAndFunctionsUsedOnlyInSorts() {
    FieldReference value = FieldReference.newRootStructReference(0, R.STRING);
    FieldReference sortKey = FieldReference.newRootStructReference(1, R.I64);
    AggregateFunctionInvocation function =
        AggregateFunctionInvocation.builder()
            .declaration(
                extensions.getAggregateFunction(
                    SimpleExtension.FunctionAnchor.of(
                        DefaultExtensionCatalog.FUNCTIONS_STRING, "string_agg:str_str")))
            .addArguments(value, ExpressionCreator.string(false, ","))
            .outputType(R.STRING)
            .aggregationPhase(Expression.AggregationPhase.INITIAL_TO_RESULT)
            .invocation(Expression.AggregationInvocation.ALL)
            .addSort(
                Expression.SortField.builder()
                    .expr(sb.add(sortKey, sb.i64(1)))
                    .direction(Expression.SortDirection.DESC_NULLS_LAST)
                    .build(),
                Expression.SortField.builder()
                    .expr(value)
                    .direction(Expression.SortDirection.ASC_NULLS_FIRST)
                    .build(),
                Expression.SortField.builder()
                    .expr(sortKey)
                    .comparisonFunction(
                        extensions.getScalarFunction(
                            SimpleExtension.FunctionAnchor.of(
                                DefaultExtensionCatalog.FUNCTIONS_COMPARISON, "nullif:any_any")))
                    .build())
            .build();

    assertExtendedExpressionOperation(
        List.of(
            ImmutableAggregateFunctionReference.builder()
                .measure(Aggregate.Measure.builder().function(function).build())
                .addOutputNames("concatenated")
                .build()),
        NamedStruct.of(List.of("value", "sort_key"), R.struct(R.STRING, R.I64)));
  }

  @Test
  void preservesAggregateOptionPreferences() {
    AggregateFunctionInvocation function =
        AggregateFunctionInvocation.builder()
            .from(sb.sum(FieldReference.newRootStructReference(0, R.I64)).getFunction())
            .addOptions(
                FunctionOption.builder().name("overflow").addValues("SATURATE", "ERROR").build())
            .build();

    assertExtendedExpressionOperation(
        List.of(
            ImmutableAggregateFunctionReference.builder()
                .measure(Aggregate.Measure.builder().function(function).build())
                .addOutputNames("total")
                .build()),
        NamedStruct.of(List.of("value"), R.struct(R.I64)));
  }

  @Test
  void preservesAnInlineScalarSubquery() {
    assertExtendedExpressionOperation(
        List.of(
            ImmutableExpressionReference.builder()
                .expression(
                    sb.scalarSubquery(
                        sb.filter(
                            input -> sb.equal(sb.fieldReference(input, 0), sb.i32(7)),
                            sb.namedScan(List.of("t"), List.of("a"), List.of(R.I32))),
                        R.I32))
                .addOutputNames("result")
                .build()),
        NamedStruct.of(List.of(), R.struct()));
  }

  @Test
  void getNoExpressionDefined() {
    IllegalStateException illegalStateException =
        Assertions.assertThrows(
            IllegalStateException.class,
            () -> ImmutableExpressionReference.builder().addOutputNames("new-column").build());
    Assertions.assertTrue(
        illegalStateException
            .getMessage()
            .contains(
                "Cannot build ExpressionReference, some of required attributes are not set [expression]"));
  }

  @Test
  void getNoAggregateFunctionDefined() {
    IllegalStateException illegalStateException =
        Assertions.assertThrows(
            IllegalStateException.class,
            () ->
                ImmutableAggregateFunctionReference.builder().addOutputNames("new-column").build());
    Assertions.assertTrue(
        illegalStateException
            .getMessage()
            .contains(
                "Cannot build AggregateFunctionReference, some of required attributes are not set [measure]"));
  }

  private static ImmutableExpressionReference getI32LiteralExpression() {
    return io.substrait.extendedexpression.ImmutableExpressionReference.builder()
        .expression(ExpressionCreator.i32(false, 76))
        .addOutputNames("new-column")
        .build();
  }

  private static ImmutableExpressionReference getFieldReferenceExpression() {
    return io.substrait.extendedexpression.ImmutableExpressionReference.builder()
        .expression(
            ImmutableFieldReference.builder()
                .addSegments(FieldReference.StructField.of(0))
                .type(TypeCreator.REQUIRED.decimal(10, 2))
                .build())
        .addOutputNames("new-column")
        .build();
  }

  private static ImmutableExpressionReference getScalarFunctionExpression() {
    Expression.ScalarFunctionInvocation scalarFunctionInvocation =
        new SubstraitBuilder(DefaultExtensionCatalog.DEFAULT_COLLECTION)
            .scalarFn(
                DefaultExtensionCatalog.FUNCTIONS_ARITHMETIC_DECIMAL,
                "add:dec_dec",
                TypeCreator.REQUIRED.BOOLEAN,
                ImmutableFieldReference.builder()
                    .addSegments(FieldReference.StructField.of(0))
                    .type(TypeCreator.REQUIRED.decimal(10, 2))
                    .build(),
                ExpressionCreator.i32(false, 183));

    return io.substrait.extendedexpression.ImmutableExpressionReference.builder()
        .expression(scalarFunctionInvocation)
        .addOutputNames("new-column")
        .build();
  }

  private static ImmutableAggregateFunctionReference getAggregateFunctionReference() {
    Aggregate.Measure measure =
        Aggregate.Measure.builder()
            .function(
                AggregateFunctionInvocation.builder()
                    .arguments(Collections.emptyList())
                    .declaration(
                        DefaultExtensionCatalog.DEFAULT_COLLECTION.aggregateFunctions().get(0))
                    .outputType(R.I64)
                    .aggregationPhase(Expression.AggregationPhase.INITIAL_TO_RESULT)
                    .invocation(Expression.AggregationInvocation.ALL)
                    .build())
            .build();

    return ImmutableAggregateFunctionReference.builder()
        .measure(measure)
        .addOutputNames("new-column")
        .build();
  }

  private static NamedStruct getImmutableNamedStruct() {
    return NamedStruct.builder()
        .addNames("N_NATIONKEY", "N_NAME", "N_REGIONKEY", "N_COMMENT")
        .struct(
            Type.Struct.builder()
                .nullable(false)
                .addFields(
                    TypeCreator.REQUIRED.decimal(10, 2),
                    TypeCreator.REQUIRED.STRING,
                    TypeCreator.REQUIRED.decimal(10, 2),
                    TypeCreator.REQUIRED.STRING)
                .build())
        .build();
  }

  private static void assertExtendedExpressionOperation(
      List<ExtendedExpression.ExpressionReferenceBase> expressionReferences,
      NamedStruct namedStruct) {

    // initial pojo
    ExtendedExpression extendedExpressionPojoInitial =
        ImmutableExtendedExpression.builder()
            .referredExpressions(expressionReferences)
            .baseSchema(namedStruct)
            .build();

    // proto
    io.substrait.proto.ExtendedExpression extendedExpressionProto =
        new ExtendedExpressionProtoConverter().toProto(extendedExpressionPojoInitial);

    // get pojo from proto
    ExtendedExpression extendedExpressionPojoFinal =
        new ProtoExtendedExpressionConverter().from(extendedExpressionProto);

    Assertions.assertEquals(extendedExpressionPojoInitial, extendedExpressionPojoFinal);
  }
}
