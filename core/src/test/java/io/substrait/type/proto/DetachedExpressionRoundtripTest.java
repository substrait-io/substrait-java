package io.substrait.type.proto;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.expression.FieldReference;
import io.substrait.expression.LambdaBuilder;
import io.substrait.expression.proto.DetachedSubtrees;
import io.substrait.expression.proto.NestingDetacher;
import io.substrait.expression.proto.ProtoExpressionConverter;
import io.substrait.extendedexpression.ExtendedExpression;
import io.substrait.extendedexpression.ExtendedExpressionProtoConverter;
import io.substrait.extendedexpression.ImmutableExpressionReference;
import io.substrait.extendedexpression.ImmutableExtendedExpression;
import io.substrait.extendedexpression.ProtoExtendedExpressionConverter;
import io.substrait.extension.AdvancedExtension;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.ExtensionLookup;
import io.substrait.extension.ExtensionProtoConverter;
import io.substrait.extension.ProtoExtensionConverter;
import io.substrait.plan.Plan;
import io.substrait.plan.PlanProtoConverter;
import io.substrait.plan.ProtoPlanConverter;
import io.substrait.proto.FilterRel;
import io.substrait.proto.PlanRel;
import io.substrait.relation.Extension;
import io.substrait.relation.Filter;
import io.substrait.relation.NamedScan;
import io.substrait.relation.ProtoRelConverter;
import io.substrait.relation.Rel;
import io.substrait.relation.Rel.Remap;
import io.substrait.type.NamedStruct;
import io.substrait.type.Type;
import io.substrait.utils.RelSamples;
import io.substrait.utils.StringHolder;
import io.substrait.utils.StringHolderHandlingProtoRelConverter;
import io.substrait.utils.StringHolderHandlingRelProtoConverter;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies detached expression subtrees (spec v0.105.0): the writer moves expressions into {@code
 * detached_expressions} only when they nest too deeply, the reader resolves the ordinals back into
 * the same expressions, and the reader enforces the rules the spec places on the references.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DetachedExpressionRoundtripTest extends StringHolderRoundtripTestBase {

  static final NestingDetacher DETACH_ALL = NestingDetacher.everyExpression();

  /** Deep enough that the nested additions exceed protobuf-java's parse recursion limit. */
  static final int DEEP = 200;

  final Map<Class<? extends Rel>, Rel> relSamples = new RelSamples(sb, extensions).samples();

  final NamedScan scan = sb.namedScan(List.of("t"), List.of("a"), List.of(R.I32));

  final Rel orders =
      sb.namedScan(List.of("orders"), List.of("o_orderkey", "o_custkey"), List.of(R.I64, R.I64));

  final Rel customer =
      sb.namedScan(List.of("customer"), List.of("c_custkey", "c_nationkey"), List.of(R.I64, R.I64));

  Stream<Arguments> samples() {
    return relSamples.entrySet().stream()
        .flatMap(
            sample -> {
              String name = sample.getKey().getSimpleName();
              Rel rel = sample.getValue();
              return Stream.of(Arguments.of(name, rel, false), Arguments.of(name, rel, true));
            });
  }

  @ParameterizedTest(name = "{0}, detach relations = {2}")
  @MethodSource("samples")
  void everyRelationRoundtripsWithDetachedSubtrees(
      String relationType, Rel rel, boolean detachRelations) {
    io.substrait.proto.Rel protoRel =
        new StringHolderHandlingRelProtoConverter(functionCollector).toProto(rel);
    NestingDetacher detacher = detachRelations ? NestingDetacher.everySubtree() : DETACH_ALL;
    PlanRel detached =
        detacher.detach(
            PlanRel.newBuilder()
                .setRoot(io.substrait.proto.RelRoot.newBuilder().setInput(protoRel))
                .build());

    assertEquals(detachRelations, detached.getRoot().getInput().hasDetachedRelOrdinal());
    assertEquals(
        detachRelations ? count(protoRel, io.substrait.proto.Rel.class) : 0,
        detached.getDetachedRelsCount());
    assertEquals(
        count(protoRel, io.substrait.proto.Expression.class),
        detached.getDetachedExpressionsCount());
    if (detached.getDetachedExpressionsCount() > 0) {
      assertNotEquals(protoRel, detached.getRoot().getInput());
    }
    Rel returned =
        new StringHolderHandlingProtoRelConverter(functionCollector, extensions)
            .from(detached)
            .getInput();
    assertEquals(rel, returned);
  }

  @Test
  void aShallowPlanIsLeftUnchanged() {
    Plan plan = sb.plan(sb.root(sb.project(input -> List.of(nestedAdditions(input, 3)), scan)));
    io.substrait.proto.Plan proto = new PlanProtoConverter().toProto(plan);
    assertEquals(0, proto.getRelations(0).getDetachedExpressionsCount());
    assertEquals(proto, planConverter(NestingDetacher.disabled()).toProto(plan));
  }

  @Test
  void aDeepPlanIsDetachedToParseWithDefaultLimits() throws InvalidProtocolBufferException {
    Plan plan = sb.plan(sb.root(sb.project(input -> List.of(nestedAdditions(input, DEEP)), scan)));

    byte[] undetached = planConverter(NestingDetacher.disabled()).toProto(plan).toByteArray();
    assertThrows(
        InvalidProtocolBufferException.class, () -> io.substrait.proto.Plan.parseFrom(undetached));

    io.substrait.proto.Plan proto =
        io.substrait.proto.Plan.parseFrom(new PlanProtoConverter().toProto(plan).toByteArray());
    assertTrue(proto.getRelations(0).getDetachedExpressionsCount() > 0);
    assertTrue(depth(proto) <= NestingDetacher.DEFAULT_MAX_DEPTH, () -> "depth " + depth(proto));
    assertEquals(plan, new ProtoPlanConverter().from(proto));
  }

  @Test
  void aDeepExtendedExpressionIsDetachedToParseWithDefaultLimits()
      throws InvalidProtocolBufferException {
    ExtendedExpression extendedExpression =
        ImmutableExtendedExpression.builder()
            .baseSchema(NamedStruct.of(List.of("a"), R.struct(R.I32)))
            .addReferredExpressions(
                ImmutableExpressionReference.builder()
                    .expression(nestedAdditions(scan, DEEP))
                    .addOutputNames("deep")
                    .build())
            .build();

    io.substrait.proto.ExtendedExpression proto =
        io.substrait.proto.ExtendedExpression.parseFrom(
            new ExtendedExpressionProtoConverter().toProto(extendedExpression).toByteArray());
    assertTrue(proto.getDetachedExpressionsCount() > 0);
    assertTrue(depth(proto) <= NestingDetacher.DEFAULT_MAX_DEPTH, () -> "depth " + depth(proto));
    assertEquals(extendedExpression, new ProtoExtendedExpressionConverter().from(proto));

    io.substrait.proto.ExtendedExpression all =
        new ExtendedExpressionProtoConverter(DETACH_ALL).toProto(extendedExpression);
    assertEquals(extendedExpression, new ProtoExtendedExpressionConverter().from(all));
  }

  @Test
  void aContainerWithinTheLimitIsReturnedAsIs() {
    PlanRel planRel =
        PlanRel.newBuilder()
            .setRoot(
                io.substrait.proto.RelRoot.newBuilder()
                    .setInput(relProtoConverter.toProto(filterOn(sb.bool(true)))))
            .build();
    assertSame(planRel, NestingDetacher.defaultDetacher().detach(planRel));
  }

  @Test
  void anUnreferencedEntryIsNeitherConvertedNorValidated() {
    PlanRel planRel =
        DETACH_ALL.detach(planRel(filterOn(sb.equal(sb.fieldReference(scan, 0), sb.i32(1)))));
    PlanRel withUnreachable =
        planRel.toBuilder()
            .addDetachedExpressions(ordinal(0))
            .addDetachedExpressions(io.substrait.proto.Expression.getDefaultInstance())
            .build();
    assertEquals(protoRelConverter.from(planRel), protoRelConverter.from(withUnreachable));
  }

  @Test
  void anOrdinalOutOfRangeIsRejected() {
    assertRejected("out of range", condition(ordinal(1)), List.of(literal()));
    assertRejected("out of range", condition(ordinal(0)), List.of());
  }

  @Test
  void anEntryReferencedTwiceIsRejected() {
    assertRejected(
        "referenced more than once", condition(equal(ordinal(0), ordinal(0))), List.of(literal()));
  }

  @Test
  void aCycleIsRejected() {
    assertRejected(
        "cycle",
        condition(ordinal(0)),
        List.of(equal(ordinal(1), literal()), equal(ordinal(0), literal())));
  }

  @Test
  void anEntryThatIsItselfAnOrdinalIsRejected() {
    assertRejected(
        "itself a detached expression ordinal",
        condition(ordinal(0)),
        List.of(ordinal(1), literal()));
  }

  @Test
  void anOrdinalOutsideAContainerIsRejected() {
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class, () -> protoRelConverter.from(condition(ordinal(0))));
    assertTrue(error.getMessage().contains("outside a PlanRel"), error.getMessage());
  }

  @Test
  void aShallowSubqueryOverALongChainIsDetachedByTheFallback()
      throws InvalidProtocolBufferException {
    Rel subquery = filters(scan, 28);
    Rel project =
        sb.project(
            input -> List.of(sb.scalarSubquery(subquery, R.I32)), Remap.of(List.of(1)), scan);
    Plan plan = sb.plan(sb.root(filters(project, 18)));

    io.substrait.proto.Plan undetached = planConverter(NestingDetacher.disabled()).toProto(plan);
    assertTrue(depth(undetached) > NestingDetacher.DEFAULT_MAX_DEPTH);
    io.substrait.proto.Plan proto =
        io.substrait.proto.Plan.parseFrom(new PlanProtoConverter().toProto(plan).toByteArray());
    assertTrue(depth(proto) <= NestingDetacher.DEFAULT_MAX_DEPTH, () -> "depth " + depth(proto));
    assertEquals(plan, new ProtoPlanConverter().from(proto));
  }

  @Test
  void aContainerThatCannotBeMadeToFitIsReturnedAsIs() {
    Type type = R.I32;
    for (int i = 0; i < 60; i++) {
      type = R.list(type);
    }
    PlanRel planRel = planRel(sb.namedScan(List.of("t"), List.of("nested"), List.of(type)));
    assertTrue(depth(planRel) > NestingDetacher.DEFAULT_MAX_DEPTH);
    assertSame(planRel, NestingDetacher.defaultDetacher().detach(planRel));
  }

  @Test
  void detachingRaisesAnEarlierDeclaredVersion() {
    Plan.Version earlier =
        Plan.Version.builder()
            .major(0)
            .minor(90)
            .patch(0)
            .gitHash(Optional.of("0123abc"))
            .producer(Optional.of("a producer"))
            .build();
    Plan deep =
        Plan.builder()
            .from(sb.plan(sb.root(sb.project(in -> List.of(nestedAdditions(in, DEEP)), scan))))
            .version(earlier)
            .build();
    io.substrait.proto.Version written = new PlanProtoConverter().toProto(deep).getVersion();
    assertEquals(
        List.of(0, 105, 0),
        List.of(written.getMajorNumber(), written.getMinorNumber(), written.getPatchNumber()));
    assertEquals("", written.getGitHash());
    assertEquals("a producer", written.getProducer());

    Plan shallow =
        Plan.builder()
            .from(sb.plan(sb.root(sb.project(in -> List.of(nestedAdditions(in, 3)), scan))))
            .version(earlier)
            .build();
    io.substrait.proto.Version unchanged = new PlanProtoConverter().toProto(shallow).getVersion();
    assertEquals(90, unchanged.getMinorNumber());
    assertEquals("0123abc", unchanged.getGitHash());
  }

  @Test
  void anOpaqueAdvancedExtensionKeepsItsDetachedTargets() {
    io.substrait.proto.ExtendedExpression shallow =
        new ExtendedExpressionProtoConverter()
            .toProto(
                ImmutableExtendedExpression.builder()
                    .baseSchema(NamedStruct.of(List.of("a"), R.struct(R.I32)))
                    .addReferredExpressions(
                        ImmutableExpressionReference.builder()
                            .expression(sb.equal(sb.fieldReference(scan, 0), sb.i32(1)))
                            .addOutputNames("eq")
                            .build())
                    .build());
    io.substrait.proto.Expression payloadTarget = literal();
    // The payload names entry 0; the referred expression names entry 1, which is resolved.
    io.substrait.proto.ExtendedExpression withPayload =
        shallow.toBuilder()
            .setReferredExpr(0, shallow.getReferredExpr(0).toBuilder().setExpression(ordinal(1)))
            .addDetachedExpressions(payloadTarget)
            .addDetachedExpressions(shallow.getReferredExpr(0).getExpression())
            .setAdvancedExtensions(
                io.substrait.proto.AdvancedExtension.newBuilder()
                    .setEnhancement(com.google.protobuf.Any.pack(ordinal(0))))
            .build();

    ExtendedExpression read = new ProtoExtendedExpressionConverter().from(withPayload);
    assertEquals(List.of(payloadTarget), read.getRetainedDetachedExpressions());

    io.substrait.proto.ExtendedExpression written =
        new ExtendedExpressionProtoConverter().toProto(read);
    assertEquals(List.of(payloadTarget), written.getDetachedExpressionsList());
    assertEquals(read, new ProtoExtendedExpressionConverter().from(written));

    io.substrait.proto.ExtendedExpression allDetached =
        new ExtendedExpressionProtoConverter(DETACH_ALL).toProto(read);
    assertEquals(payloadTarget, allDetached.getDetachedExpressions(0));
    assertEquals(read, new ProtoExtendedExpressionConverter().from(allDetached));
  }

  @Test
  void aBarePlanRelIsReadWithItsDetachedSubtrees() {
    Rel rel = filterOn(sb.equal(sb.fieldReference(scan, 0), sb.i32(1)));
    PlanRel detached =
        DETACH_ALL.detach(PlanRel.newBuilder().setRel(relProtoConverter.toProto(rel)).build());
    assertTrue(detached.getDetachedExpressionsCount() > 0);
    assertEquals(rel, protoRelConverter.fromRel(detached));
    assertThrows(IllegalArgumentException.class, () -> protoRelConverter.from(detached));
  }

  @Test
  void rootAndBareRelationsResolveAgainstTheirOwnContainers() {
    io.substrait.proto.Rel target = relProtoConverter.toProto(scan);
    PlanRel root =
        PlanRel.newBuilder()
            .setRoot(io.substrait.proto.RelRoot.newBuilder().setInput(relOrdinal(0)).addNames("a"))
            .addDetachedRels(target)
            .build();
    assertEquals(scan, protoRelConverter.from(root).getInput());
    assertEquals(
        orders,
        protoRelConverter.fromRel(
            PlanRel.newBuilder()
                .setRel(relOrdinal(0))
                .addDetachedRels(relProtoConverter.toProto(orders))
                .build()));
    assertThrows(IllegalArgumentException.class, () -> protoRelConverter.from(relOrdinal(0)));
  }

  @Test
  void rejectsInvalidReachableRelationOrdinals() {
    io.substrait.proto.Rel target = relProtoConverter.toProto(scan);
    assertRejectedRelation("out of range", relOrdinal(-1), List.of(target));
    assertRejectedRelation(
        "itself a detached relation ordinal", relOrdinal(0), List.of(relOrdinal(1), target));
    io.substrait.proto.Rel twice =
        io.substrait.proto.Rel.newBuilder()
            .setCross(
                io.substrait.proto.CrossRel.newBuilder()
                    .setLeft(relOrdinal(0))
                    .setRight(relOrdinal(0)))
            .build();
    assertRejectedRelation("referenced more than once", twice, List.of(target));
    // Resolving relation 0 needs expression 0, whose scalar subquery points back to relation 0.
    PlanRel cycle =
        PlanRel.newBuilder()
            .setRel(relOrdinal(0))
            .addDetachedRels(condition(ordinal(0)))
            .addDetachedExpressions(subqueryOn(relOrdinal(0)))
            .build();
    assertTrue(
        assertThrows(IllegalArgumentException.class, () -> protoRelConverter.fromRel(cycle))
            .getMessage()
            .contains("cycle"));
  }

  @Test
  void extendedScalarSubqueryResolvesBothTablesAtTheReferenceSite() {
    io.substrait.proto.Rel filter = condition(ordinal(0));
    io.substrait.proto.ExtendedExpression wire =
        io.substrait.proto.ExtendedExpression.newBuilder()
            .setBaseSchema(planRel(scan).getRoot().getInput().getRead().getBaseSchema())
            .addReferredExpr(
                io.substrait.proto.ExpressionReference.newBuilder()
                    .setExpression(subqueryOn(relOrdinal(0)))
                    .addOutputNames("answer"))
            .addDetachedRels(
                filter.toBuilder()
                    .setFilter(filter.getFilter().toBuilder().setInput(relOrdinal(1))))
            .addDetachedRels(relProtoConverter.toProto(scan))
            .addDetachedExpressions(expressionProtoConverter.toProto(sb.bool(true)))
            .build();
    ExtendedExpression read = new ProtoExtendedExpressionConverter().from(wire);
    io.substrait.proto.ExtendedExpression written =
        new ExtendedExpressionProtoConverter().toProto(read);
    assertEquals(
        subqueryOn(relProtoConverter.toProto(filterOn(sb.bool(true)))),
        written.getReferredExpr(0).getExpression());
    assertEquals(0, written.getDetachedRelsCount());
    assertEquals(read, new ProtoExtendedExpressionConverter().from(written));
  }

  @Test
  void extendedSubqueryUsesOverriddenProtoRelConverterForAdvancedExtensions() {
    io.substrait.proto.Rel enhancedScan =
        relProtoConverter.toProto(scan).toBuilder()
            .setRead(
                relProtoConverter.toProto(scan).getRead().toBuilder()
                    .setCommon(
                        io.substrait.proto.RelCommon.newBuilder()
                            .setAdvancedExtension(
                                io.substrait.proto.AdvancedExtension.newBuilder()
                                    .setEnhancement(Any.pack(literal())))))
            .build();
    io.substrait.proto.ExtendedExpression wire =
        io.substrait.proto.ExtendedExpression.newBuilder()
            .setBaseSchema(planRel(scan).getRoot().getInput().getRead().getBaseSchema())
            .addReferredExpr(
                io.substrait.proto.ExpressionReference.newBuilder()
                    .setExpression(subqueryOn(relOrdinal(0)))
                    .addOutputNames("answer"))
            .addDetachedRels(enhancedScan)
            .build();

    assertThrows(
        UnsupportedOperationException.class,
        () -> new ProtoExtendedExpressionConverter().from(wire));

    ProtoExtensionConverter customExtensionConverter =
        new ProtoExtensionConverter() {
          @Override
          protected AdvancedExtension.Enhancement enhancementFromAdvancedExtension(Any any) {
            return new StringHolder(any.getTypeUrl());
          }
        };
    ProtoExtendedExpressionConverter customConverter =
        new ProtoExtendedExpressionConverter() {
          @Override
          protected ProtoRelConverter getProtoRelConverter(ExtensionLookup functionLookup) {
            return new ProtoRelConverter(
                functionLookup, extensionCollection, customExtensionConverter);
          }
        };
    ExtendedExpression read = customConverter.from(wire);
    ExtendedExpression.ExpressionReference ref =
        (ExtendedExpression.ExpressionReference) read.getReferredExpressions().get(0);
    Expression.ScalarSubquery subquery = (Expression.ScalarSubquery) ref.getExpression();
    assertTrue(subquery.input().getCommonExtension().isPresent());
    assertEquals(
        new StringHolder(Any.pack(literal()).getTypeUrl()),
        subquery.input().getCommonExtension().get().getEnhancement().orElseThrow());
  }

  @Test
  void detachedResolutionDepthIsCappedAcrossBothTables() throws InvalidProtocolBufferException {
    int limit = DetachedSubtrees.MAX_RESOLUTION_DEPTH;
    io.substrait.proto.Rel leaf = relProtoConverter.toProto(scan);

    // At the limit, a chain of detached relations resolves cleanly.
    PlanRel.Builder atLimit = PlanRel.newBuilder().setRel(relOrdinal(0));
    for (int i = 0; i < limit - 1; i++) {
      atLimit.addDetachedRels(filterWithInput(relOrdinal(i + 1)));
    }
    atLimit.addDetachedRels(leaf);
    Rel resolved = protoRelConverter.fromRel(PlanRel.parseFrom(atLimit.build().toByteArray()));
    assertTrue(resolved instanceof Filter);

    // A long chain of detached relations (deep enough to overflow a 1 MB stack without a cap)
    // is rejected with IllegalArgumentException.
    PlanRel.Builder tooDeepRels = PlanRel.newBuilder().setRel(relOrdinal(0));
    for (int i = 0; i < 700; i++) {
      tooDeepRels.addDetachedRels(filterWithInput(relOrdinal(i + 1)));
    }
    tooDeepRels.addDetachedRels(leaf);
    PlanRel parsedRels = PlanRel.parseFrom(tooDeepRels.build().toByteArray());
    IllegalArgumentException relError =
        assertThrows(IllegalArgumentException.class, () -> protoRelConverter.fromRel(parsedRels));
    assertTrue(relError.getMessage().contains("depth"), relError.getMessage());

    // A chain of detached expressions exceeding the limit is also rejected.
    PlanRel.Builder tooDeepExprs = PlanRel.newBuilder().setRel(condition(ordinal(0)));
    for (int i = 0; i < limit; i++) {
      tooDeepExprs.addDetachedExpressions(equal(ordinal(i + 1), literal()));
    }
    tooDeepExprs.addDetachedExpressions(literal());
    PlanRel parsedExprs = PlanRel.parseFrom(tooDeepExprs.build().toByteArray());
    IllegalArgumentException exprError =
        assertThrows(IllegalArgumentException.class, () -> protoRelConverter.fromRel(parsedExprs));
    assertTrue(exprError.getMessage().contains("depth"), exprError.getMessage());

    // Alternating across detached_rels and detached_expressions shares the same depth cap.
    int half = limit / 2;
    PlanRel.Builder mixed = PlanRel.newBuilder().setRel(relOrdinal(0));
    for (int i = 0; i < half; i++) {
      mixed.addDetachedRels(condition(ordinal(i)));
      mixed.addDetachedExpressions(subqueryOn(relOrdinal(i + 1)));
    }
    mixed.addDetachedRels(leaf);
    PlanRel parsedMixed = PlanRel.parseFrom(mixed.build().toByteArray());
    IllegalArgumentException mixedError =
        assertThrows(IllegalArgumentException.class, () -> protoRelConverter.fromRel(parsedMixed));
    assertTrue(mixedError.getMessage().contains("depth"), mixedError.getMessage());
  }

  private io.substrait.proto.Rel filterWithInput(io.substrait.proto.Rel input) {
    io.substrait.proto.Rel rel = relProtoConverter.toProto(filterOn(sb.bool(true)));
    return rel.toBuilder().setFilter(rel.getFilter().toBuilder().setInput(input)).build();
  }

  @Test
  void aCustomPlanRelDetailCannotLoseItsDetachedTargets() {
    ProtoRelConverter reader =
        new ProtoRelConverter(functionCollector, extensions) {
          @Override
          protected Extension.LeafRelDetail detailFromExtensionLeafRel(Any any) {
            return new StringHolder("") {
              @Override
              public Any toProto(io.substrait.relation.RelProtoConverter converter) {
                return any;
              }
            };
          }
        };
    io.substrait.proto.Rel leaf =
        io.substrait.proto.Rel.newBuilder()
            .setExtensionLeaf(
                io.substrait.proto.ExtensionLeafRel.newBuilder().setDetail(Any.pack(relOrdinal(1))))
            .build();
    PlanRel wire =
        PlanRel.newBuilder()
            .setRel(relOrdinal(0))
            .addDetachedRels(leaf)
            .addDetachedRels(relProtoConverter.toProto(scan))
            .build();
    assertTrue(
        assertThrows(UnsupportedOperationException.class, () -> reader.fromRel(wire))
            .getMessage()
            .contains("opaque payload"));
    assertEquals(scan, reader.fromRel(wire.toBuilder().setRel(relOrdinal(1)).build()));
  }

  @Test
  void anOpaqueEnhancementKeepsItsRelationOrdinalAndFunctionBinding() {
    io.substrait.proto.ExtendedExpression declared = declaredEquality();
    io.substrait.proto.ExtendedExpression wire =
        declared.toBuilder()
            .setVersion(
                io.substrait.proto.Version.newBuilder().setMinorNumber(108).setProducer("test"))
            .setReferredExpr(0, declared.getReferredExpr(0).toBuilder().setExpression(literal()))
            .addDetachedRels(relProtoConverter.toProto(scan))
            .addDetachedRels(condition(declared.getReferredExpr(0).getExpression()))
            .setAdvancedExtensions(
                io.substrait.proto.AdvancedExtension.newBuilder()
                    .setEnhancement(com.google.protobuf.Any.pack(relOrdinal(1))))
            .build();
    ExtendedExpression read = new ProtoExtendedExpressionConverter().from(wire);
    assertEquals(
        Plan.Version.builder().major(0).minor(108).patch(0).producer("test").build(),
        read.getVersion());
    io.substrait.proto.ExtendedExpression written =
        new ExtendedExpressionProtoConverter().toProto(read);
    assertEquals(wire.getVersion(), written.getVersion());
    assertEquals(wire.getDetachedRelsList(), written.getDetachedRelsList());
    assertEquals(wire.getAdvancedExtensions(), written.getAdvancedExtensions());
    assertEquals(wire.getExtensionUrnsList(), written.getExtensionUrnsList());
    assertEquals(wire.getExtensionsList(), written.getExtensionsList());

    ExtendedExpression unversioned =
        new ProtoExtendedExpressionConverter().from(wire.toBuilder().clearVersion().build());
    assertEquals(
        Plan.Version.DEFAULT_VERSION.getMinor(),
        new ExtendedExpressionProtoConverter().toProto(unversioned).getVersion().getMinorNumber());
    io.substrait.proto.Version oldVersion =
        wire.getVersion().toBuilder().setMinorNumber(104).setGitHash("old").build();
    io.substrait.proto.ExtendedExpression expressionOnly =
        new ExtendedExpressionProtoConverter(DETACH_ALL)
            .toProto(
                new ProtoExtendedExpressionConverter()
                    .from(declared.toBuilder().setVersion(oldVersion).build()));
    assertTrue(expressionOnly.getDetachedExpressionsCount() > 0);
    assertEquals(
        oldVersion.toBuilder().setMinorNumber(105).clearGitHash().build(),
        expressionOnly.getVersion());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 7, Integer.MIN_VALUE})
  void anOpaqueSubtreeAndAReferredExpressionShareTheProducersAnchors(int anchor) {
    io.substrait.proto.ExtendedExpression.Builder wire = declaredEquality().toBuilder();
    wire.getReferredExprBuilder(0)
        .getExpressionBuilder()
        .getScalarFunctionBuilder()
        .setFunctionReference(anchor);
    wire.getExtensionsBuilder(0)
        .getExtensionFunctionBuilder()
        .setFunctionAnchor(anchor)
        .setExtensionUrnReference(5);
    wire.getExtensionUrnsBuilder(0).setExtensionUrnAnchor(5);
    wire.addDetachedRels(condition(wire.getReferredExpr(0).getExpression()));
    wire.getAdvancedExtensionsBuilder().setEnhancement(Any.pack(relOrdinal(0)));

    ProtoExtendedExpressionConverter reader = new ProtoExtendedExpressionConverter();
    ExtendedExpressionProtoConverter writer = new ExtendedExpressionProtoConverter();
    ExtendedExpression read = reader.from(wire.build());
    assertEquals(wire.build(), writer.toProto(read));

    ExtendedExpression edited =
        ExtendedExpression.builder()
            .from(read)
            .addReferredExpressions(
                ImmutableExpressionReference.builder()
                    .expression(sb.add(sb.i32(1), sb.i32(2)))
                    .build())
            .build();
    io.substrait.proto.ExtendedExpression written = writer.toProto(edited);
    assertEquals(wire.getExtensions(0), written.getExtensions(0));
    assertEquals(anchor + 1, written.getExtensions(1).getExtensionFunction().getFunctionAnchor());
    assertEquals(6, written.getExtensionUrns(1).getExtensionUrnAnchor());
    assertEquals(edited.getReferredExpressions(), reader.from(written).getReferredExpressions());
  }

  private io.substrait.proto.ExtendedExpression declaredEquality() {
    return new ExtendedExpressionProtoConverter()
        .toProto(
            ExtendedExpression.builder()
                .baseSchema(scan.getInitialSchema())
                .addReferredExpressions(
                    ImmutableExpressionReference.builder()
                        .expression(sb.equal(sb.fieldReference(scan, 0), sb.i32(1)))
                        .build())
                .build());
  }

  private void assertRejectedRelation(
      String message, io.substrait.proto.Rel rel, List<io.substrait.proto.Rel> entries) {
    PlanRel container = PlanRel.newBuilder().setRel(rel).addAllDetachedRels(entries).build();
    IllegalArgumentException error =
        assertThrows(IllegalArgumentException.class, () -> protoRelConverter.fromRel(container));
    assertTrue(error.getMessage().contains(message), error.getMessage());
  }

  private static io.substrait.proto.Rel relOrdinal(int ordinal) {
    return io.substrait.proto.Rel.newBuilder().setDetachedRelOrdinal(ordinal).build();
  }

  private static io.substrait.proto.Expression subqueryOn(io.substrait.proto.Rel input) {
    return io.substrait.proto.Expression.newBuilder()
        .setSubquery(
            io.substrait.proto.Expression.Subquery.newBuilder()
                .setScalar(
                    io.substrait.proto.Expression.Subquery.Scalar.newBuilder().setInput(input)))
        .build();
  }

  @Test
  void anExpressionConverterBuiltBeforeTheConversionResolvesAgainstIt() {
    ProtoRelConverter reader =
        new ProtoRelConverter(functionCollector, extensions) {
          // Built before any PlanRel is converted, as a subclass field would be.
          final ProtoExpressionConverter early =
              new ProtoExpressionConverter(
                  functionCollector, extensions, scan.getRecordType(), this);

          @Override
          protected Filter newFilter(FilterRel rel) {
            return Filter.builder()
                .input(from(rel.getInput()))
                .condition(early.from(rel.getCondition()))
                .build();
          }
        };
    Rel rel = filterOn(sb.equal(sb.fieldReference(scan, 0), sb.i32(1)));
    assertEquals(rel, reader.from(DETACH_ALL.detach(planRel(rel))).getInput());
  }

  @Test
  void aPlanRelWithoutARootIsRejected() {
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                protoRelConverter.from(
                    PlanRel.newBuilder().setRel(relProtoConverter.toProto(scan)).build()));
    assertTrue(error.getMessage().contains("Only PlanRel roots"), error.getMessage());
  }

  @Test
  void aLambdaBodyResolvesInTheLambdaScope() {
    LambdaBuilder lb = new LambdaBuilder();
    Rel input = sb.namedScan(List.of("t"), List.of("xs", "k"), List.of(R.list(R.I64), R.I64));
    assertDetachedRoundTrip(
        sb.project(
            in ->
                List.of(
                    sb.scalarFn(
                        DefaultExtensionCatalog.FUNCTIONS_LIST,
                        "transform:list_func",
                        R.list(R.I64),
                        sb.fieldReference(in, 0),
                        lb.lambda(
                            List.of(R.I64),
                            p -> sb.add(sb.add(p.ref(0), sb.fieldReference(in, 1)), sb.i64(1))))),
            Remap.of(List.of(2)),
            input));
  }

  @Test
  void aNestedLambdaBodyResolvesInItsOwnScope() {
    LambdaBuilder lb = new LambdaBuilder();
    Rel input = sb.namedScan(List.of("t"), List.of("xs"), List.of(R.list(R.list(R.I64))));
    assertDetachedRoundTrip(
        sb.project(
            in ->
                List.of(
                    sb.scalarFn(
                        DefaultExtensionCatalog.FUNCTIONS_LIST,
                        "transform:list_func",
                        R.list(R.list(R.I64)),
                        sb.fieldReference(in, 0),
                        lb.lambda(
                            List.of(R.list(R.I64)),
                            outer ->
                                sb.scalarFn(
                                    DefaultExtensionCatalog.FUNCTIONS_LIST,
                                    "transform:list_func",
                                    R.list(R.I64),
                                    outer.ref(0),
                                    lb.lambda(
                                        List.of(R.I64),
                                        inner -> sb.add(inner.ref(0), sb.i64(1))))))),
            Remap.of(List.of(1)),
            input));
  }

  @Test
  void aStepsOutReferenceResolvesAgainstTheEnclosingQuery() {
    Rel subquery =
        correlated(FieldReference.newRootStructOuterReference(1, orders.getRecordType(), 1));
    Rel rel =
        sb.project(
            input -> List.of(sb.fieldReference(input, 0), sb.scalarSubquery(subquery, R.I64)),
            Remap.of(List.of(2, 3)),
            orders);
    assertDetachedRoundTrip(rel);

    io.substrait.proto.Rel protoRel = relProtoConverter.toProto(rel);
    PlanRel detached =
        NestingDetacher.everySubtree().detach(PlanRel.newBuilder().setRel(protoRel).build());
    assertTrue(detached.getRel().hasDetachedRelOrdinal());
    assertEquals(count(protoRel, io.substrait.proto.Rel.class), detached.getDetachedRelsCount());
    assertEquals(rel, protoRelConverter.fromRel(detached));
  }

  @Test
  void aRelReferenceResolvesAgainstTheAnchoredRelation() {
    Rel anchored = orders.withRelAnchor(1);
    Rel subquery =
        correlated(
            FieldReference.newRootStructOuterReferenceByRelReference(
                1, anchored.getRecordType(), 1));
    assertDetachedRoundTrip(
        sb.project(
            input -> List.of(sb.fieldReference(input, 0), sb.scalarSubquery(subquery, R.I64)),
            Remap.of(List.of(2, 3)),
            anchored));
  }

  @Test
  void inPredicateNeedlesAndACorrelatedHaystackResolveInTheirScopes() {
    Rel haystack =
        sb.project(
            input -> List.of(sb.fieldReference(input, 0)),
            Remap.of(List.of(2)),
            sb.filter(
                input ->
                    sb.equal(
                        sb.fieldReference(input, 1),
                        FieldReference.newRootStructOuterReference(1, orders.getRecordType(), 1)),
                customer));
    assertDetachedRoundTrip(
        sb.filter(
            input ->
                sb.inPredicate(
                    haystack,
                    sb.add(sb.fieldReference(input, 0), sb.i64(1)),
                    sb.fieldReference(input, 1)),
            orders));
  }

  /** Round-trips {@code rel} as a plan with every expression detached. */
  private void assertDetachedRoundTrip(Rel rel) {
    Plan plan = sb.plan(sb.root(rel));
    io.substrait.proto.Plan proto = planConverter(DETACH_ALL).toProto(plan);
    assertTrue(proto.getRelations(0).getDetachedExpressionsCount() > 0);
    assertEquals(plan, new ProtoPlanConverter().from(proto));
  }

  /** A subquery over customer whose filter compares c_custkey with the given outer reference. */
  private Rel correlated(FieldReference outerReference) {
    return sb.project(
        input -> List.of(sb.fieldReference(input, 1)),
        Remap.of(List.of(2)),
        sb.filter(input -> sb.equal(sb.fieldReference(input, 0), outerReference), customer));
  }

  private void assertRejected(
      String message,
      io.substrait.proto.Rel rel,
      List<io.substrait.proto.Expression> detachedExpressions) {
    IllegalArgumentException error =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                protoRelConverter.from(
                    PlanRel.newBuilder()
                        .setRoot(io.substrait.proto.RelRoot.newBuilder().setInput(rel))
                        .addAllDetachedExpressions(detachedExpressions)
                        .build()));
    assertTrue(error.getMessage().contains(message), error.getMessage());
  }

  /** {@code count} filters stacked on {@code input}. */
  private Rel filters(Rel input, int count) {
    Rel rel = input;
    for (int i = 0; i < count; i++) {
      int value = i;
      rel = sb.filter(in -> sb.equal(sb.fieldReference(in, 0), sb.i32(value)), rel);
    }
    return rel;
  }

  private Rel filterOn(Expression condition) {
    return sb.filter(input -> condition, scan);
  }

  private PlanRel planRel(Rel rel) {
    return PlanRel.newBuilder()
        .setRoot(io.substrait.proto.RelRoot.newBuilder().setInput(relProtoConverter.toProto(rel)))
        .build();
  }

  /** A filter over {@link #scan} with the given proto condition. */
  private io.substrait.proto.Rel condition(io.substrait.proto.Expression condition) {
    io.substrait.proto.Rel rel = relProtoConverter.toProto(filterOn(sb.bool(true)));
    return rel.toBuilder().setFilter(rel.getFilter().toBuilder().setCondition(condition)).build();
  }

  /** An {@code equal:any_any} of the two proto operands, shaped as the writer emits it. */
  private io.substrait.proto.Expression equal(
      io.substrait.proto.Expression left, io.substrait.proto.Expression right) {
    io.substrait.proto.Expression template =
        expressionProtoConverter.toProto(sb.equal(sb.i32(1), sb.i32(1)));
    io.substrait.proto.Expression.ScalarFunction.Builder function =
        template.getScalarFunction().toBuilder();
    function.getArgumentsBuilder(0).setValue(left);
    function.getArgumentsBuilder(1).setValue(right);
    return template.toBuilder().setScalarFunction(function).build();
  }

  private io.substrait.proto.Expression literal() {
    return expressionProtoConverter.toProto(sb.i32(1));
  }

  private static io.substrait.proto.Expression ordinal(int ordinal) {
    return io.substrait.proto.Expression.newBuilder().setDetachedExpressionOrdinal(ordinal).build();
  }

  private Expression nestedAdditions(Rel input, int depth) {
    Expression expression = sb.fieldReference(input, 0);
    for (int i = 0; i < depth; i++) {
      expression = sb.add(expression, ExpressionCreator.i32(false, i));
    }
    return expression;
  }

  private static PlanProtoConverter planConverter(NestingDetacher detacher) {
    return new PlanProtoConverter(
        DefaultExtensionCatalog.DEFAULT_COLLECTION, new ExtensionProtoConverter<>(), detacher);
  }

  private static int count(Message message, Class<? extends Message> type) {
    return (type.isInstance(message) ? 1 : 0)
        + children(message).mapToInt(child -> count(child, type)).sum();
  }

  /** Returns how many levels of messages nest below {@code message}, as a parser counts them. */
  private static int depth(Message message) {
    return children(message).mapToInt(child -> 1 + depth(child)).max().orElse(0);
  }

  private static Stream<Message> children(Message message) {
    return message.getAllFields().entrySet().stream()
        .filter(field -> field.getKey().getJavaType() == FieldDescriptor.JavaType.MESSAGE)
        .flatMap(
            field ->
                field.getKey().isRepeated()
                    ? ((List<?>) field.getValue()).stream().map(Message.class::cast)
                    : Stream.of((Message) field.getValue()));
  }
}
