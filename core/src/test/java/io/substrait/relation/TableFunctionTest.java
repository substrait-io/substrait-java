package io.substrait.relation;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.TestBase;
import io.substrait.expression.Expression;
import io.substrait.expression.FieldReference;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.SimpleExtension;
import io.substrait.hint.Hint;
import io.substrait.proto.TableFunctionRel;
import io.substrait.util.EmptyVisitationContext;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class TableFunctionTest extends TestBase {

  private static final String URN = "extension:test:table_functions";

  private static final SimpleExtension.ExtensionCollection EXTENSIONS =
      SimpleExtension.load(
          "urn: "
              + URN
              + "\n"
              + "table_functions:\n"
              + "  - name: repeat_value\n"
              + "    impls:\n"
              + "      - args:\n"
              + "          - name: value\n"
              + "            value: any1\n"
              + "          - name: count\n"
              + "            value: i64\n"
              + "        options:\n"
              + "          order:\n"
              + "            values: [STABLE, ANY]\n"
              + "        schema: struct<any1>\n"
              + "  - name: parse_records\n"
              + "    impls:\n"
              + "      - args:\n"
              + "          - name: payload\n"
              + "            value: string\n"
              + "  - name: no_columns\n"
              + "    impls:\n"
              + "      - args: []\n");

  TableFunctionTest() {
    super(EXTENSIONS);
  }

  private SimpleExtension.TableFunctionVariant declaration(String key) {
    return extensions.getTableFunction(SimpleExtension.FunctionAnchor.of(URN, key));
  }

  private TableFunction repeatValue() {
    return TableFunction.builder()
        .declaration(declaration("repeat_value:any_i64"))
        .addArguments(sb.i32(7), sb.i64(3))
        .addOptions(FunctionOption.builder().name("order").addValues("STABLE").build())
        .schema(R.struct(R.I32))
        .build();
  }

  private TableFunction parseRecords() {
    return TableFunction.builder()
        .declaration(declaration("parse_records:str"))
        .addArguments(sb.str("a,1"))
        .schema(R.struct(R.STRING, N.I64))
        .build();
  }

  @Test
  void derivedSchemaCallRoundTrips() {
    TableFunction call = repeatValue();

    io.substrait.proto.Rel proto = relProtoConverter.toProto(call);

    assertEquals(io.substrait.proto.Rel.RelTypeCase.TABLE_FUNCTION, proto.getRelTypeCase());
    io.substrait.proto.TableFunction function = proto.getTableFunction().getFunction();
    assertEquals(
        functionCollector.getFunctionReference(call.getDeclaration()),
        function.getFunctionReference());
    assertEquals(2, function.getArgumentsCount());
    assertEquals(7, function.getArguments(0).getValue().getLiteral().getI32());
    assertEquals(3, function.getArguments(1).getValue().getLiteral().getI64());
    assertEquals("order", function.getOptions(0).getName());
    assertEquals(List.of("STABLE"), function.getOptions(0).getPreferenceList());
    assertEquals(1, function.getSchema().getTypesCount());
    assertTrue(function.getSchema().getTypes(0).hasI32());
    verifyRoundTrip(call);
  }

  @Test
  void producerResolvedCallRoundTripsWithItsOwnSchema() {
    TableFunction call = parseRecords();

    io.substrait.proto.TableFunction function =
        relProtoConverter.toProto(call).getTableFunction().getFunction();

    assertEquals(2, function.getSchema().getTypesCount());
    verifyRoundTrip(call);
    assertEquals(call.getSchema(), call.getRecordType());
  }

  @Test
  void emptySchemaRoundTrips() {
    TableFunction call =
        TableFunction.builder().declaration(declaration("no_columns:")).schema(R.struct()).build();

    verifyRoundTrip(call);
    assertEquals(0, call.getRecordType().fields().size());
  }

  @Test
  void emitAndOutputNamesRoundTrip() {
    Rel call =
        TableFunction.builder()
            .from(parseRecords())
            .remap(Rel.Remap.of(Arrays.asList(1, 0)))
            .hint(Hint.builder().addAllOutputNames(Arrays.asList("id", "payload")).build())
            .build();

    assertEquals(R.struct(N.I64, R.STRING), call.getRecordType());
    verifyRoundTrip(call);
  }

  @Test
  void lateralJoinArgumentCanReferenceLeftRow() {
    int anchor = 1;
    Rel left = sb.namedScan(List.of("t"), List.of("n"), List.of(R.I64));
    FieldReference outerRef =
        FieldReference.newRootStructOuterReferenceByRelReference(0, left.getRecordType(), anchor);
    TableFunction right =
        TableFunction.builder()
            .from(repeatValue())
            .arguments(Arrays.asList(sb.i32(7), outerRef))
            .build();
    LateralJoin join =
        LateralJoin.builder()
            .left(left)
            .right(right)
            .joinType(Join.JoinType.INNER)
            .relAnchor(anchor)
            .build();

    verifyRoundTrip(join);
    assertEquals(R.struct(R.I64, R.I32), join.getRecordType());
  }

  @Test
  void copyOnWriteRewritesArguments() {
    RelCopyOnWriteVisitor<RuntimeException> visitor =
        new RelCopyOnWriteVisitor<RuntimeException>(
            rel ->
                new ExpressionCopyOnWriteVisitor<RuntimeException>(rel) {
                  @Override
                  public Optional<Expression> visit(
                      Expression.I64Literal expr, EmptyVisitationContext context) {
                    return Optional.of(sb.i64(expr.value() + 1));
                  }
                });
    TableFunction call = repeatValue();

    Rel rewritten = call.accept(visitor, EmptyVisitationContext.INSTANCE).get();

    TableFunction expected =
        TableFunction.builder().from(call).arguments(Arrays.asList(sb.i32(7), sb.i64(4))).build();
    assertEquals(expected, rewritten);
  }

  @Test
  void readingUnknownFunctionReferenceFails() {
    io.substrait.proto.Rel proto = relProtoConverter.toProto(parseRecords());
    io.substrait.proto.Rel unknown =
        proto.toBuilder()
            .setTableFunction(
                proto.getTableFunction().toBuilder()
                    .setFunction(
                        proto.getTableFunction().getFunction().toBuilder()
                            .setFunctionReference(9999)))
            .build();

    assertThrows(IllegalArgumentException.class, () -> protoRelConverter.from(unknown));
  }

  @Test
  void nullableSchemaIsRejectedWhenBuildingAndReading() {
    assertThrows(
        IllegalArgumentException.class,
        () -> TableFunction.builder().from(parseRecords()).schema(N.struct(R.STRING)).build());

    io.substrait.proto.Rel proto = relProtoConverter.toProto(parseRecords());
    TableFunctionRel rel = proto.getTableFunction();
    io.substrait.proto.Rel nullable =
        proto.toBuilder()
            .setTableFunction(
                rel.toBuilder()
                    .setFunction(
                        rel.getFunction().toBuilder()
                            .setSchema(
                                rel.getFunction().getSchema().toBuilder()
                                    .setNullability(
                                        io.substrait.proto.Type.Nullability.NULLABILITY_NULLABLE))))
            .build();

    assertThrows(IllegalArgumentException.class, () -> protoRelConverter.from(nullable));
  }
}
