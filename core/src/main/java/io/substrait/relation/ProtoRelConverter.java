package io.substrait.relation;

import io.substrait.expression.Expression;
import io.substrait.expression.FieldReference;
import io.substrait.expression.FunctionArg;
import io.substrait.expression.MaskExpression;
import io.substrait.expression.proto.DetachedSubtrees;
import io.substrait.expression.proto.ProtoExpressionConverter;
import io.substrait.expression.proto.ProtoMaskExpressionConverter;
import io.substrait.extension.AdvancedExtension;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.ExtensionLookup;
import io.substrait.extension.ProtoExtensionConverter;
import io.substrait.extension.SimpleExtension;
import io.substrait.extension.SimpleExtension.ExtensionCollection;
import io.substrait.hint.Hint;
import io.substrait.hint.Hint.ComputationType;
import io.substrait.hint.Hint.LoadedComputation;
import io.substrait.hint.Hint.RuntimeConstraint;
import io.substrait.hint.Hint.SavedComputation;
import io.substrait.hint.Hint.Stats;
import io.substrait.plan.Plan;
import io.substrait.proto.AggregateRel;
import io.substrait.proto.ConsistentPartitionWindowRel;
import io.substrait.proto.CrossRel;
import io.substrait.proto.DdlRel;
import io.substrait.proto.ExchangeRel;
import io.substrait.proto.ExpandRel;
import io.substrait.proto.ExtensionLeafRel;
import io.substrait.proto.ExtensionMultiRel;
import io.substrait.proto.ExtensionSingleRel;
import io.substrait.proto.FetchRel;
import io.substrait.proto.FilterRel;
import io.substrait.proto.HashJoinRel;
import io.substrait.proto.JoinRel;
import io.substrait.proto.LateralJoinRel;
import io.substrait.proto.MergeJoinRel;
import io.substrait.proto.NestedLoopJoinRel;
import io.substrait.proto.ProjectRel;
import io.substrait.proto.ReadRel;
import io.substrait.proto.SetRel;
import io.substrait.proto.SortRel;
import io.substrait.proto.TableFunctionRel;
import io.substrait.proto.TopNRel;
import io.substrait.proto.UpdateRel;
import io.substrait.proto.WriteRel;
import io.substrait.relation.extensions.EmptyDetail;
import io.substrait.relation.files.FileFormat;
import io.substrait.relation.files.FileOrFiles;
import io.substrait.relation.physical.AbstractExchangeRel;
import io.substrait.relation.physical.BroadcastExchange;
import io.substrait.relation.physical.ComparisonJoinKey;
import io.substrait.relation.physical.HashJoin;
import io.substrait.relation.physical.ImmutableBroadcastExchange;
import io.substrait.relation.physical.ImmutableExchangeTarget;
import io.substrait.relation.physical.ImmutableMultiBucketExchange;
import io.substrait.relation.physical.ImmutableRoundRobinExchange;
import io.substrait.relation.physical.ImmutableScatterExchange;
import io.substrait.relation.physical.ImmutableSingleBucketExchange;
import io.substrait.relation.physical.ImmutableTopN;
import io.substrait.relation.physical.MergeJoin;
import io.substrait.relation.physical.MultiBucketExchange;
import io.substrait.relation.physical.NestedLoopJoin;
import io.substrait.relation.physical.RoundRobinExchange;
import io.substrait.relation.physical.ScatterExchange;
import io.substrait.relation.physical.SingleBucketExchange;
import io.substrait.relation.physical.TargetType;
import io.substrait.relation.physical.TopN;
import io.substrait.type.NamedStruct;
import io.substrait.type.Type;
import io.substrait.type.proto.ProtoTypeConverter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.jspecify.annotations.NonNull;

/** Converts from {@link io.substrait.proto.Rel} to {@link io.substrait.relation.Rel} */
public class ProtoRelConverter {

  /** Resolves function and type references to their declarations. */
  @NonNull protected final ExtensionLookup lookup;

  /** The extension collection providing function and type definitions. */
  @NonNull protected final ExtensionCollection extensions;

  /** Converts proto types to their POJO representation. */
  @NonNull protected final ProtoTypeConverter protoTypeConverter;

  /** Converts advanced extension information from proto. */
  @NonNull protected final ProtoExtensionConverter protoExtensionConverter;

  /**
   * Enclosing correlation scopes encountered while converting nested relations, innermost last. A
   * scope is pushed at each subquery boundary (see {@link #fromSubqueryRel}); an offset-based outer
   * reference ({@code steps_out=N}) is typed against the entry {@code N} from the end.
   */
  private final List<Type.Struct> outerScopeStack = new ArrayList<>();

  /**
   * The correlation-scope schema exposed by each {@code rel_anchor} seen so far, keyed by anchor.
   * An id-based outer reference ({@code rel_reference}) is typed against the matching entry. Rel
   * anchors are plan-wide unique, so entries do not collide within a single plan.
   */
  private final Map<Integer, Type.Struct> anchorScopes = new HashMap<>();

  /** The detached subtrees of the {@code PlanRel} being converted, if any. */
  private DetachedSubtrees detachedSubtrees = DetachedSubtrees.none();

  /**
   * Constructor with custom {@link ExtensionLookup}.
   *
   * @param lookup the custom {@link ExtensionLookup} to use, must not be null
   */
  public ProtoRelConverter(@NonNull final ExtensionLookup lookup) {
    this(lookup, DefaultExtensionCatalog.DEFAULT_COLLECTION);
  }

  /**
   * Constructor with custom {@link ExtensionLookup} and {@link ExtensionCollection}.
   *
   * @param lookup custom {@link ExtensionLookup} to use, must not be null
   * @param extensions custom {@link ExtensionCollection} to use, must not be null
   */
  public ProtoRelConverter(
      @NonNull final ExtensionLookup lookup, @NonNull final ExtensionCollection extensions) {
    this(lookup, extensions, new ProtoExtensionConverter());
  }

  /**
   * Constructor with custom {@link ExtensionLookup} and {@link ProtoExtensionConverter}.
   *
   * @param lookup custom {@link ExtensionLookup} to use, must not be null
   * @param protoExtensionConverter custom {@link ProtoExtensionConverter} to use, must not be null
   */
  public ProtoRelConverter(
      @NonNull final ExtensionLookup lookup,
      @NonNull final ProtoExtensionConverter protoExtensionConverter) {
    this(lookup, DefaultExtensionCatalog.DEFAULT_COLLECTION, protoExtensionConverter);
  }

  /**
   * Constructor with custom {@link ExtensionLookup}, {@link ExtensionCollection} and {@link
   * ProtoExtensionConverter}.
   *
   * @param lookup custom {@link ExtensionLookup} to use, must not be null
   * @param extensions custom {@link ExtensionCollection} to use, must not be null
   * @param protoExtensionConverter custom {@link ProtoExtensionConverter} to use, must not be null
   */
  public ProtoRelConverter(
      @NonNull final ExtensionLookup lookup,
      @NonNull final ExtensionCollection extensions,
      @NonNull final ProtoExtensionConverter protoExtensionConverter) {
    if (lookup == null) {
      throw new IllegalArgumentException("ExtensionLookup is required");
    }
    if (extensions == null) {
      throw new IllegalArgumentException("ExtensionCollection is required");
    }
    if (protoExtensionConverter == null) {
      throw new IllegalArgumentException("ProtoExtensionConverter is required");
    }
    this.lookup = lookup;
    this.extensions = extensions;
    this.protoTypeConverter = new ProtoTypeConverter(lookup, extensions);
    this.protoExtensionConverter = protoExtensionConverter;
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  public Plan.Root from(io.substrait.proto.RelRoot rel) {
    return Plan.Root.builder().input(from(rel.getInput())).addAllNames(rel.getNamesList()).build();
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  public Rel from(io.substrait.proto.Rel rel) {
    Rel converted = dispatch(rel);
    // Track the correlation scope each rel_anchor exposes so that id-based outer references
    // (rel_reference) nested deeper in the plan are typed against the correct enclosing schema
    // rather than the schema of the relation that lexically hosts them.
    converted
        .getRelAnchor()
        .ifPresent(anchor -> anchorScopes.put(anchor, outerReferenceScope(converted)));
    return converted;
  }

  /**
   * Converts the root of a {@code PlanRel}, resolving the detached ordinals in it against that
   * {@code PlanRel}'s detached subtrees.
   *
   * @param planRel the protobuf {@code PlanRel} to convert, which must hold a root
   * @return the converted root
   * @throws IllegalArgumentException if {@code planRel} holds a bare relation rather than a root
   */
  public Plan.Root from(io.substrait.proto.PlanRel planRel) {
    if (!planRel.hasRoot()) {
      throw new IllegalArgumentException(
          "Only PlanRel roots are supported, got " + planRel.getRelTypeCase());
    }
    DetachedSubtrees enclosing = enter(planRel);
    try {
      return from(planRel.getRoot());
    } finally {
      this.detachedSubtrees = enclosing;
    }
  }

  /**
   * Converts the bare relation of a {@code PlanRel}, resolving the detached ordinals in it against
   * that {@code PlanRel}'s detached subtrees.
   *
   * @param planRel the protobuf {@code PlanRel} to convert, which must hold a bare relation
   * @return the converted relation
   * @throws IllegalArgumentException if {@code planRel} holds a root rather than a bare relation
   */
  public Rel fromRel(io.substrait.proto.PlanRel planRel) {
    if (!planRel.hasRel()) {
      throw new IllegalArgumentException(
          "Expected a PlanRel holding a bare relation, got " + planRel.getRelTypeCase());
    }
    DetachedSubtrees enclosing = enter(planRel);
    try {
      return from(planRel.getRel());
    } finally {
      this.detachedSubtrees = enclosing;
    }
  }

  /**
   * Resolves ordinals against {@code planRel} from now on, returning what they resolved against.
   */
  private DetachedSubtrees enter(io.substrait.proto.PlanRel planRel) {
    DetachedSubtrees enclosing = this.detachedSubtrees;
    this.detachedSubtrees = DetachedSubtrees.of(planRel);
    return enclosing;
  }

  /**
   * Returns the detached subtrees that expressions converted for the current relation resolve their
   * ordinals against: those of the {@code PlanRel} being converted by {@link
   * #from(io.substrait.proto.PlanRel)} or {@link #fromRel(io.substrait.proto.PlanRel)}, or a
   * resolver that rejects every ordinal outside such a conversion.
   *
   * <p>The resolver records each entry it resolves so that it can reject a second reference to it,
   * so it is meant for the expression converters of the current conversion only: resolving an
   * ordinal through it from elsewhere makes the conversion's own reference to that entry fail.
   *
   * @return the current detached subtrees
   */
  public DetachedSubtrees detachedSubtrees() {
    return detachedSubtrees;
  }

  private Rel dispatch(io.substrait.proto.Rel rel) {
    io.substrait.proto.Rel.RelTypeCase relType = rel.getRelTypeCase();
    switch (relType) {
      case READ:
        return newRead(rel.getRead());
      case FILTER:
        return newFilter(rel.getFilter());
      case FETCH:
        return newFetch(rel.getFetch());
      case AGGREGATE:
        return newAggregate(rel.getAggregate());
      case SORT:
        return newSort(rel.getSort());
      case JOIN:
        return newJoin(rel.getJoin());
      case LATERAL_JOIN:
        return newLateralJoin(rel.getLateralJoin());
      case SET:
        return newSet(rel.getSet());
      case PROJECT:
        return newProject(rel.getProject());
      case EXPAND:
        return newExpand(rel.getExpand());
      case CROSS:
        return newCross(rel.getCross());
      case EXTENSION_LEAF:
        return newExtensionLeaf(rel.getExtensionLeaf());
      case EXTENSION_SINGLE:
        return newExtensionSingle(rel.getExtensionSingle());
      case EXTENSION_MULTI:
        return newExtensionMulti(rel.getExtensionMulti());
      case HASH_JOIN:
        return newHashJoin(rel.getHashJoin());
      case MERGE_JOIN:
        return newMergeJoin(rel.getMergeJoin());
      case NESTED_LOOP_JOIN:
        return newNestedLoopJoin(rel.getNestedLoopJoin());
      case WINDOW:
        return newConsistentPartitionWindow(rel.getWindow());
      case WRITE:
        return newWrite(rel.getWrite());
      case DDL:
        return newDdl(rel.getDdl());
      case UPDATE:
        return newUpdate(rel.getUpdate());
      case EXCHANGE:
        return newExchange(rel.getExchange());
      case TOP_N:
        return newTopN(rel.getTopN());
      case TABLE_FUNCTION:
        return newTableFunction(rel.getTableFunction());
      default:
        throw new UnsupportedOperationException("Unsupported RelTypeCase of " + relType);
    }
  }

  /**
   * Returns the schema an outer reference sees when it resolves to {@code rel} via {@code rel}'s
   * {@link Rel#getRelAnchor() rel anchor}. This is {@code rel}'s own record type for every relation
   * except a {@link LateralJoin}, whose right input references only the current left row and so
   * sees the left input's schema rather than the joined output.
   *
   * @param rel the relation carrying the anchor
   * @return the correlation-scope schema exposed by that anchor
   */
  private static Type.Struct outerReferenceScope(Rel rel) {
    if (rel instanceof LateralJoin) {
      return ((LateralJoin) rel).getLeft().getRecordType();
    }
    return rel.getRecordType();
  }

  /**
   * Converts a subquery's input relation, tracking {@code outerScope} (the hosting relation's
   * schema) as a new enclosing correlation scope for the duration of the conversion. This lets
   * offset-based outer references ({@code steps_out}) nested inside the subquery resolve to the
   * correct enclosing type.
   *
   * @param rel the subquery input relation to convert
   * @param outerScope the schema of the relation hosting the subquery
   * @return the converted relation
   */
  public Rel fromSubqueryRel(io.substrait.proto.Rel rel, Type.Struct outerScope) {
    outerScopeStack.add(outerScope);
    try {
      return from(rel);
    } finally {
      outerScopeStack.remove(outerScopeStack.size() - 1);
    }
  }

  /**
   * Resolves the enclosing schema that an offset-based outer reference ({@code steps_out}) is typed
   * against. Falls back to {@code fallback} when the reference does not resolve to a tracked
   * enclosing scope, e.g. an expression converted standalone rather than within its relation tree.
   *
   * @param stepsOut the number of subquery boundaries the reference steps out
   * @param fallback the schema to use when no enclosing scope is tracked
   * @return the resolved enclosing schema, or {@code fallback}
   */
  public Type.Struct outerScopeForStepsOut(int stepsOut, Type.Struct fallback) {
    int index = outerScopeStack.size() - stepsOut;
    if (index < 0 || index >= outerScopeStack.size()) {
      return fallback;
    }
    return outerScopeStack.get(index);
  }

  /**
   * Resolves the enclosing schema that an id-based outer reference ({@code rel_reference}) is typed
   * against. Falls back to {@code fallback} when the referenced anchor has not been seen, e.g. an
   * expression converted standalone or a reference to an out-of-scope anchor.
   *
   * @param relReference the {@code rel_anchor} the reference resolves to
   * @param fallback the schema to use when the anchor is unknown
   * @return the resolved enclosing schema, or {@code fallback}
   */
  public Type.Struct outerScopeForRelReference(int relReference, Type.Struct fallback) {
    return anchorScopes.getOrDefault(relReference, fallback);
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newRead(ReadRel rel) {
    if (rel.hasVirtualTable()) {
      return newVirtualTable(rel);
    } else if (rel.hasNamedTable()) {
      return newNamedScan(rel);
    } else if (rel.hasLocalFiles()) {
      return newLocalFiles(rel);
    } else if (rel.hasExtensionTable()) {
      return newExtensionTable(rel);
    }
    throw new IllegalArgumentException(
        "ReadRel must have one of: NamedTable, LocalFiles, ExtensionTable, or VirtualTable");
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newWrite(final WriteRel rel) {
    final WriteRel.WriteTypeCase relType = rel.getWriteTypeCase();
    switch (relType) {
      case NAMED_TABLE:
        return newNamedWrite(rel);
      case EXTENSION_TABLE:
        return newExtensionWrite(rel);
      default:
        throw new UnsupportedOperationException("Unsupported WriteTypeCase of " + relType);
    }
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected NamedWrite newNamedWrite(final WriteRel rel) {
    final Rel input = from(rel.getInput());
    final ImmutableNamedWrite.Builder builder =
        NamedWrite.builder()
            .input(input)
            .names(rel.getNamedTable().getNamesList())
            .tableSchema(newNamedStruct(rel.getTableSchema()))
            .createMode(NamedWrite.CreateMode.fromProto(rel.getCreateMode()))
            .outputMode(NamedWrite.OutputMode.fromProto(rel.getOutput()))
            .operation(NamedWrite.WriteOp.fromProto(rel.getOp()));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newExtensionWrite(final WriteRel rel) {
    final Rel input = from(rel.getInput());
    final Extension.WriteExtensionObject detail =
        detailFromWriteExtensionObject(rel.getExtensionTable().getDetail());
    final ImmutableExtensionWrite.Builder builder =
        ExtensionWrite.builder()
            .input(input)
            .detail(detail)
            .tableSchema(newNamedStruct(rel.getTableSchema()))
            .createMode(NamedWrite.CreateMode.fromProto(rel.getCreateMode()))
            .outputMode(NamedWrite.OutputMode.fromProto(rel.getOutput()))
            .operation(NamedWrite.WriteOp.fromProto(rel.getOp()));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newDdl(final DdlRel rel) {
    final DdlRel.WriteTypeCase relType = rel.getWriteTypeCase();
    switch (relType) {
      case NAMED_OBJECT:
        return newNamedDdl(rel);
      case EXTENSION_OBJECT:
        return newExtensionDdl(rel);
      default:
        throw new UnsupportedOperationException("Unsupported WriteTypeCase of " + relType);
    }
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected NamedDdl newNamedDdl(final DdlRel rel) {
    final NamedStruct tableSchema = newNamedStruct(rel.getTableSchema());
    final ImmutableNamedDdl.Builder builder =
        NamedDdl.builder()
            .names(rel.getNamedObject().getNamesList())
            .tableSchema(tableSchema)
            .tableDefaults(tableDefaults(rel.getTableDefaults(), tableSchema))
            .operation(NamedDdl.DdlOp.fromProto(rel.getOp()))
            .object(NamedDdl.DdlObject.fromProto(rel.getObject()))
            .viewDefinition(optionalViewDefinition(rel));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }

    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected ExtensionDdl newExtensionDdl(final DdlRel rel) {
    final Extension.DdlExtensionObject detail =
        detailFromDdlExtensionObject(rel.getExtensionObject().getDetail());
    final NamedStruct tableSchema = newNamedStruct(rel.getTableSchema());
    final ImmutableExtensionDdl.Builder builder =
        ExtensionDdl.builder()
            .detail(detail)
            .tableSchema(newNamedStruct(rel.getTableSchema()))
            .tableDefaults(tableDefaults(rel.getTableDefaults(), tableSchema))
            .operation(ExtensionDdl.DdlOp.fromProto(rel.getOp()))
            .object(ExtensionDdl.DdlObject.fromProto(rel.getObject()))
            .viewDefinition(optionalViewDefinition(rel));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }

    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Optional<Rel> optionalViewDefinition(DdlRel rel) {
    return Optional.ofNullable(rel.hasViewDefinition() ? from(rel.getViewDefinition()) : null);
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param struct the protobuf value to convert
   * @param tableSchema the protobuf value to convert
   * @return the converted result
   */
  protected Expression.StructLiteral tableDefaults(
      io.substrait.proto.Expression.Literal.Struct struct, NamedStruct tableSchema) {
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, tableSchema.struct(), this);
    return Expression.StructLiteral.builder()
        .fields(
            struct.getFieldsList().stream()
                .map(converter::from)
                .collect(java.util.stream.Collectors.toList()))
        .build();
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newUpdate(UpdateRel rel) {
    UpdateRel.UpdateTypeCase relType = rel.getUpdateTypeCase();
    switch (relType) {
      case NAMED_TABLE:
        return newNamedUpdate(rel);
      default:
        throw new UnsupportedOperationException("Unsupported UpdateTypeCase of " + relType);
    }
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newNamedUpdate(UpdateRel rel) {
    NamedStruct tableSchema = newNamedStruct(rel.getTableSchema());
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, tableSchema.struct(), this);
    optionalRelAnchor(rel.getCommon())
        .ifPresent(anchor -> anchorScopes.put(anchor, tableSchema.struct()));
    List<NamedUpdate.TransformExpression> transformations =
        new ArrayList<>(rel.getTransformationsCount());
    for (UpdateRel.TransformExpression transformation : rel.getTransformationsList()) {
      transformations.add(
          NamedUpdate.TransformExpression.builder()
              .transformation(converter.from(transformation.getTransformation()))
              .columnTarget(transformation.getColumnTarget())
              .build());
    }
    ImmutableNamedUpdate.Builder builder =
        NamedUpdate.builder()
            .names(rel.getNamedTable().getNamesList())
            .tableSchema(tableSchema)
            .addAllTransformations(transformations)
            .condition(converter.from(rel.getCondition()));
    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Filter newFilter(FilterRel rel) {
    Rel input = from(rel.getInput());
    ImmutableFilter.Builder builder =
        Filter.builder()
            .input(input)
            .condition(
                new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this)
                    .from(rel.getCondition()));
    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected NamedStruct newNamedStruct(ReadRel rel) {
    return newNamedStruct(rel.getBaseSchema());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param namedStruct the protobuf value to convert
   * @return the converted result
   */
  protected NamedStruct newNamedStruct(io.substrait.proto.NamedStruct namedStruct) {
    io.substrait.proto.Type.Struct struct = namedStruct.getStruct();
    return NamedStruct.builder()
        .names(namedStruct.getNamesList())
        .struct(
            Type.Struct.builder()
                .fields(
                    struct.getTypesList().stream()
                        .map(protoTypeConverter::from)
                        .collect(java.util.stream.Collectors.toList()))
                .nullable(ProtoTypeConverter.isNullable(struct.getNullability()))
                .build())
        .build();
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected ExtensionLeaf newExtensionLeaf(ExtensionLeafRel rel) {
    Extension.LeafRelDetail detail = detailFromExtensionLeafRel(rel.getDetail());
    return applyRelCommon(ExtensionLeaf.from(detail).build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected ExtensionSingle newExtensionSingle(ExtensionSingleRel rel) {
    Extension.SingleRelDetail detail = detailFromExtensionSingleRel(rel.getDetail());
    Rel input = from(rel.getInput());
    return applyRelCommon(ExtensionSingle.from(detail, input).build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected ExtensionMulti newExtensionMulti(ExtensionMultiRel rel) {
    Extension.MultiRelDetail detail = detailFromExtensionMultiRel(rel.getDetail());
    List<Rel> inputs = rel.getInputsList().stream().map(this::from).collect(Collectors.toList());
    return applyRelCommon(ExtensionMulti.from(detail, inputs).build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected NamedScan newNamedScan(ReadRel rel) {
    NamedStruct namedStruct = newNamedStruct(rel);
    ImmutableNamedScan.Builder builder =
        NamedScan.builder()
            .initialSchema(namedStruct)
            .names(rel.getNamedTable().getNamesList())
            .bestEffortFilter(
                Optional.ofNullable(
                    rel.hasBestEffortFilter()
                        ? new ProtoExpressionConverter(
                                lookup, extensions, namedStruct.struct(), this)
                            .from(rel.getBestEffortFilter())
                        : null))
            .filter(
                Optional.ofNullable(
                    rel.hasFilter()
                        ? new ProtoExpressionConverter(
                                lookup, extensions, namedStruct.struct(), this)
                            .from(rel.getFilter())
                        : null))
            .projection(optionalMaskExpression(rel));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected ExtensionTable newExtensionTable(final ReadRel rel) {
    final NamedStruct namedStruct = newNamedStruct(rel);
    final Extension.ExtensionTableDetail detail =
        detailFromExtensionTable(rel.getExtensionTable().getDetail());
    final ImmutableExtensionTable.Builder builder =
        ExtensionTable.from(detail).initialSchema(namedStruct);

    builder.projection(optionalMaskExpression(rel));
    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected LocalFiles newLocalFiles(ReadRel rel) {
    NamedStruct namedStruct = newNamedStruct(rel);

    ImmutableLocalFiles.Builder builder =
        LocalFiles.builder()
            .initialSchema(namedStruct)
            .addAllItems(
                rel.getLocalFiles().getItemsList().stream()
                    .map(this::newFileOrFiles)
                    .collect(java.util.stream.Collectors.toList()))
            .bestEffortFilter(
                Optional.ofNullable(
                    rel.hasBestEffortFilter()
                        ? new ProtoExpressionConverter(
                                lookup, extensions, namedStruct.struct(), this)
                            .from(rel.getBestEffortFilter())
                        : null))
            .filter(
                Optional.ofNullable(
                    rel.hasFilter()
                        ? new ProtoExpressionConverter(
                                lookup, extensions, namedStruct.struct(), this)
                            .from(rel.getFilter())
                        : null))
            .projection(optionalMaskExpression(rel));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param file the protobuf value to convert
   * @return the converted result
   */
  protected FileOrFiles newFileOrFiles(ReadRel.LocalFiles.FileOrFiles file) {
    io.substrait.relation.files.ImmutableFileOrFiles.Builder builder =
        FileOrFiles.builder()
            .partitionIndex(file.getPartitionIndex())
            .start(file.getStart())
            .length(file.getLength());
    if (file.hasParquet()) {
      builder.fileFormat(FileFormat.ParquetReadOptions.builder().build());
    } else if (file.hasOrc()) {
      builder.fileFormat(FileFormat.OrcReadOptions.builder().build());
    } else if (file.hasArrow()) {
      builder.fileFormat(FileFormat.ArrowReadOptions.builder().build());
    } else if (file.hasDwrf()) {
      builder.fileFormat(FileFormat.DwrfReadOptions.builder().build());
    } else if (file.hasText()) {
      io.substrait.relation.files.ImmutableFileFormat.DelimiterSeparatedTextReadOptions.Builder
          ffBuilder =
              FileFormat.DelimiterSeparatedTextReadOptions.builder()
                  .fieldDelimiter(file.getText().getFieldDelimiter())
                  .maxLineSize(file.getText().getMaxLineSize())
                  .quote(file.getText().getQuote())
                  .headerLinesToSkip(file.getText().getHeaderLinesToSkip())
                  .escape(file.getText().getEscape());
      if (file.getText().hasValueTreatedAsNull()) {
        ffBuilder.valueTreatedAsNull(file.getText().getValueTreatedAsNull());
      }
      builder.fileFormat(ffBuilder.build());
    } else if (file.hasExtension()) {
      builder.fileFormat(FileFormat.Extension.builder().extension(file.getExtension()).build());
    }
    if (file.hasUriFile()) {
      builder.pathType(FileOrFiles.PathType.URI_FILE).path(file.getUriFile());
    } else if (file.hasUriFolder()) {
      builder.pathType(FileOrFiles.PathType.URI_FOLDER).path(file.getUriFolder());
    } else if (file.hasUriPath()) {
      builder.pathType(FileOrFiles.PathType.URI_PATH).path(file.getUriPath());
    } else if (file.hasUriPathGlob()) {
      builder.pathType(FileOrFiles.PathType.URI_PATH_GLOB).path(file.getUriPathGlob());
    }
    return builder.build();
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected VirtualTableScan newVirtualTable(ReadRel rel) {
    ReadRel.VirtualTable virtualTable = rel.getVirtualTable();
    NamedStruct virtualTableSchema = newNamedStruct(rel);
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, virtualTableSchema.struct(), this);

    List<Expression.NestedStruct> expressions = new ArrayList<>(virtualTable.getExpressionsCount());
    for (io.substrait.proto.Expression.Nested.Struct expr : virtualTable.getExpressionsList()) {
      expressions.add(converter.from(expr));
    }

    ImmutableVirtualTableScan.Builder builder =
        VirtualTableScan.builder()
            .bestEffortFilter(
                Optional.ofNullable(
                    rel.hasBestEffortFilter() ? converter.from(rel.getBestEffortFilter()) : null))
            .filter(Optional.ofNullable(rel.hasFilter() ? converter.from(rel.getFilter()) : null))
            .initialSchema(NamedStruct.fromProto(rel.getBaseSchema(), protoTypeConverter))
            .rows(expressions)
            .projection(optionalMaskExpression(rel));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Fetch newFetch(FetchRel rel) {
    Rel input = from(rel.getInput());
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);
    ImmutableFetch.Builder builder = Fetch.builder().input(input);
    if (rel.hasOffsetExpr()) {
      builder.offset(converter.from(rel.getOffsetExpr()));
    }
    if (rel.hasCountExpr()) {
      // An unset count signals LIMIT ALL.
      builder.count(converter.from(rel.getCountExpr()));
    }

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Project newProject(ProjectRel rel) {
    Rel input = from(rel.getInput());
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);
    ImmutableProject.Builder builder =
        Project.builder()
            .input(input)
            .expressions(
                rel.getExpressionsList().stream()
                    .map(converter::from)
                    .collect(java.util.stream.Collectors.toList()));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Expand newExpand(ExpandRel rel) {
    Rel input = from(rel.getInput());
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);
    ImmutableExpand.Builder builder =
        Expand.builder()
            .input(input)
            .fields(
                rel.getFieldsList().stream()
                    .map(
                        expandField -> {
                          switch (expandField.getFieldTypeCase()) {
                            case CONSISTENT_FIELD:
                              return Expand.ConsistentField.builder()
                                  .expression(converter.from(expandField.getConsistentField()))
                                  .build();
                            case SWITCHING_FIELD:
                              return Expand.SwitchingField.builder()
                                  .duplicates(
                                      expandField.getSwitchingField().getDuplicatesList().stream()
                                          .map(converter::from)
                                          .collect(java.util.stream.Collectors.toList()))
                                  .build();
                            case FIELDTYPE_NOT_SET:
                            default:
                              throw new UnsupportedOperationException("Expand fields not set");
                          }
                        })
                    .collect(java.util.stream.Collectors.toList()));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Aggregate newAggregate(AggregateRel rel) {
    Rel input = from(rel.getInput());
    ProtoExpressionConverter protoExprConverter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);
    ProtoAggregateFunctionConverter protoAggrFuncConverter =
        new ProtoAggregateFunctionConverter(lookup, extensions, protoExprConverter);

    List<Aggregate.Grouping> groupings = new ArrayList<>(rel.getGroupingsCount());

    // Convert grouping expressions from the aggregate-level grouping_expressions list
    // Each grouping references expressions by index into this list
    List<Expression> allGroupingExpressions =
        rel.getGroupingExpressionsList().stream()
            .map(protoExprConverter::from)
            .collect(java.util.stream.Collectors.toList());

    for (AggregateRel.Grouping grouping : rel.getGroupingsList()) {
      List<Integer> references = grouping.getExpressionReferencesList();
      List<Expression> groupExpressions = new ArrayList<>();
      for (int ref : references) {
        groupExpressions.add(allGroupingExpressions.get(ref));
      }
      groupings.add(Aggregate.Grouping.builder().addAllExpressions(groupExpressions).build());
    }

    List<Aggregate.Measure> measures = new ArrayList<>(rel.getMeasuresCount());
    for (AggregateRel.Measure measure : rel.getMeasuresList()) {
      measures.add(
          Aggregate.Measure.builder()
              .function(protoAggrFuncConverter.from(measure.getMeasure()))
              .preMeasureFilter(
                  Optional.ofNullable(
                      measure.hasFilter() ? protoExprConverter.from(measure.getFilter()) : null))
              .build());
    }
    ImmutableAggregate.Builder builder =
        Aggregate.builder().input(input).groupings(groupings).measures(measures);

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Sort newSort(SortRel rel) {
    Rel input = from(rel.getInput());
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);
    ImmutableSort.Builder builder =
        Sort.builder()
            .input(input)
            .sortFields(
                rel.getSortsList().stream()
                    .map(converter::fromSortField)
                    .collect(java.util.stream.Collectors.toList()));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected TopN newTopN(TopNRel rel) {
    Rel input = from(rel.getInput());
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);
    ImmutableTopN.Builder builder =
        TopN.builder()
            .input(input)
            .sortFields(
                rel.getSortsList().stream()
                    .map(converter::fromSortField)
                    .collect(Collectors.toList()))
            .mode(TopN.Mode.fromProto(rel.getMode()));
    if (rel.hasOffset()) {
      builder.offset(converter.from(rel.getOffset()));
    }
    if (rel.hasCount()) {
      builder.count(converter.from(rel.getCount()));
    }

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected TableFunction newTableFunction(TableFunctionRel rel) {
    io.substrait.proto.TableFunction function = rel.getFunction();
    SimpleExtension.TableFunctionVariant declaration =
        lookup.getTableFunction(function.getFunctionReference(), extensions);
    // The relation has no input row, so a field reference in an argument can only be an outer one.
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, ProtoExpressionConverter.EMPTY_TYPE, this);
    FunctionArg.ProtoFrom protoFrom = new FunctionArg.ProtoFrom(converter, protoTypeConverter);
    ImmutableTableFunction.Builder builder =
        TableFunction.builder()
            .declaration(declaration)
            .arguments(
                IntStream.range(0, function.getArgumentsCount())
                    .mapToObj(i -> protoFrom.convert(declaration, i, function.getArguments(i)))
                    .collect(Collectors.toList()))
            .options(
                function.getOptionsList().stream()
                    .map(ProtoExpressionConverter::fromFunctionOption)
                    .collect(Collectors.toList()))
            .schema(
                (Type.Struct)
                    protoTypeConverter.from(
                        io.substrait.proto.Type.newBuilder()
                            .setStruct(function.getSchema())
                            .build()));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Join newJoin(JoinRel rel) {
    Rel left = from(rel.getLeft());
    Rel right = from(rel.getRight());
    Type.Struct leftStruct = left.getRecordType();
    Type.Struct rightStruct = right.getRecordType();
    Type.Struct unionedStruct = Type.Struct.builder().from(leftStruct).from(rightStruct).build();
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, unionedStruct, this);
    Join.JoinType joinType = Join.JoinType.fromProto(rel.getType());
    ImmutableJoin.Builder builder =
        Join.builder()
            .left(left)
            .right(right)
            .condition(converter.from(rel.getExpression()))
            .joinType(joinType);

    if (rel.hasPostJoinFilter()) {
      ProtoExpressionConverter outputConverter =
          new ProtoExpressionConverter(
              lookup, extensions, Join.deriveRecordType(joinType, left, right), this);
      builder.postJoinFilter(outputConverter.from(rel.getPostJoinFilter()));
    }

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newLateralJoin(LateralJoinRel rel) {
    Rel left = from(rel.getLeft());
    Optional<Integer> relAnchor = optionalRelAnchor(rel.getCommon());
    // The right input's outer references resolve to the current left row via this join's anchor, so
    // register that scope before converting the right input (which is where those references live).
    relAnchor.ifPresent(anchor -> anchorScopes.put(anchor, left.getRecordType()));
    Rel right = from(rel.getRight());
    Type.Struct leftStruct = left.getRecordType();
    Type.Struct rightStruct = right.getRecordType();
    Type.Struct unionedStruct = Type.Struct.builder().from(leftStruct).from(rightStruct).build();
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, unionedStruct, this);
    ImmutableLateralJoin.Builder builder =
        LateralJoin.builder()
            .left(left)
            .right(right)
            .condition(
                Optional.ofNullable(
                    rel.hasExpression() ? converter.from(rel.getExpression()) : null))
            .joinType(Join.JoinType.fromProto(rel.getType()))
            // A lateral join validates that it carries an anchor at construction time, so the
            // anchor has to be set here rather than being left to applyRelCommon, which only runs
            // after build() (it then sees the same value and skips it).
            .relAnchor(relAnchor);

    if (rel.hasPostJoinFilter()) {
      ProtoExpressionConverter outputConverter =
          new ProtoExpressionConverter(lookup, extensions, builder.build().getRecordType(), this);
      builder.postJoinFilter(outputConverter.from(rel.getPostJoinFilter()));
    }

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newCross(CrossRel rel) {
    Rel left = from(rel.getLeft());
    Rel right = from(rel.getRight());
    ImmutableCross.Builder builder = Cross.builder().left(left).right(right);

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Set newSet(SetRel rel) {
    List<Rel> inputs =
        rel.getInputsList().stream()
            .map(inputRel -> from(inputRel))
            .collect(java.util.stream.Collectors.toList());
    ImmutableSet.Builder builder =
        Set.builder().inputs(inputs).setOp(Set.SetOp.fromProto(rel.getOp()));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newHashJoin(HashJoinRel rel) {
    Rel left = from(rel.getLeft());
    Rel right = from(rel.getRight());

    Type.Struct leftStruct = left.getRecordType();
    Type.Struct rightStruct = right.getRecordType();
    Type.Struct unionedStruct = Type.Struct.builder().from(leftStruct).from(rightStruct).build();
    ProtoExpressionConverter leftConverter =
        new ProtoExpressionConverter(lookup, extensions, leftStruct, this);
    ProtoExpressionConverter rightConverter =
        new ProtoExpressionConverter(lookup, extensions, rightStruct, this);
    ProtoExpressionConverter unionConverter =
        new ProtoExpressionConverter(lookup, extensions, unionedStruct, this);
    io.substrait.relation.physical.ImmutableHashJoin.Builder builder =
        HashJoin.builder()
            .left(left)
            .right(right)
            .keys(comparisonJoinKeys(rel.getKeysList(), leftConverter, rightConverter))
            .joinType(HashJoin.JoinType.fromProto(rel.getType()))
            .residualExpression(
                Optional.ofNullable(
                    rel.hasResidualExpression()
                        ? unionConverter.from(rel.getResidualExpression())
                        : null));
    if (rel.hasPostJoinFilter()) {
      ProtoExpressionConverter outputConverter =
          new ProtoExpressionConverter(lookup, extensions, builder.build().getRecordType(), this);
      builder.postJoinFilter(outputConverter.from(rel.getPostJoinFilter()));
    }
    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Rel newMergeJoin(MergeJoinRel rel) {
    Rel left = from(rel.getLeft());
    Rel right = from(rel.getRight());

    Type.Struct leftStruct = left.getRecordType();
    Type.Struct rightStruct = right.getRecordType();
    Type.Struct unionedStruct = Type.Struct.builder().from(leftStruct).from(rightStruct).build();
    ProtoExpressionConverter leftConverter =
        new ProtoExpressionConverter(lookup, extensions, leftStruct, this);
    ProtoExpressionConverter rightConverter =
        new ProtoExpressionConverter(lookup, extensions, rightStruct, this);
    ProtoExpressionConverter unionConverter =
        new ProtoExpressionConverter(lookup, extensions, unionedStruct, this);
    io.substrait.relation.physical.ImmutableMergeJoin.Builder builder =
        MergeJoin.builder()
            .left(left)
            .right(right)
            .keys(comparisonJoinKeys(rel.getKeysList(), leftConverter, rightConverter))
            .joinType(MergeJoin.JoinType.fromProto(rel.getType()))
            .residualExpression(
                Optional.ofNullable(
                    rel.hasResidualExpression()
                        ? unionConverter.from(rel.getResidualExpression())
                        : null));

    if (rel.hasPostJoinFilter()) {
      ProtoExpressionConverter outputConverter =
          new ProtoExpressionConverter(lookup, extensions, builder.build().getRecordType(), this);
      builder.postJoinFilter(outputConverter.from(rel.getPostJoinFilter()));
    }

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Builds the {@link ComparisonJoinKey} list for a hash/merge join, preferring the {@code keys}
   * field. The deprecated {@code left_keys}/{@code right_keys} fields are only consulted when
   * {@code keys} is empty, in which case they are paired up with a {@link
   * ComparisonJoinKey.SimpleComparisonType#EQ} comparison.
   */
  private List<ComparisonJoinKey> comparisonJoinKeys(
      List<io.substrait.proto.ComparisonJoinKey> keys,
      ProtoExpressionConverter leftConverter,
      ProtoExpressionConverter rightConverter) {
    return keys.stream()
        .map(key -> comparisonJoinKey(key, leftConverter, rightConverter))
        .collect(Collectors.toList());
  }

  private ComparisonJoinKey comparisonJoinKey(
      io.substrait.proto.ComparisonJoinKey key,
      ProtoExpressionConverter leftConverter,
      ProtoExpressionConverter rightConverter) {
    io.substrait.proto.ComparisonJoinKey.ComparisonType comparison = key.getComparison();
    final ComparisonJoinKey.ComparisonType comparisonType;
    switch (comparison.getInnerTypeCase()) {
      case SIMPLE:
        comparisonType =
            ComparisonJoinKey.SimpleComparison.of(
                ComparisonJoinKey.SimpleComparisonType.fromProto(comparison.getSimple()));
        break;
      case CUSTOM_FUNCTION_REFERENCE:
        comparisonType =
            ComparisonJoinKey.CustomComparison.of(
                lookup.getScalarFunction(comparison.getCustomFunctionReference(), extensions));
        break;
      default:
        throw new IllegalArgumentException(
            "Unsupported comparison type: " + comparison.getInnerTypeCase());
    }
    return ComparisonJoinKey.builder()
        .left(leftConverter.from(key.getLeft()))
        .right(rightConverter.from(key.getRight()))
        .comparison(comparisonType)
        .build();
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected NestedLoopJoin newNestedLoopJoin(NestedLoopJoinRel rel) {
    Rel left = from(rel.getLeft());
    Rel right = from(rel.getRight());
    Type.Struct leftStruct = left.getRecordType();
    Type.Struct rightStruct = right.getRecordType();
    Type.Struct unionedStruct = Type.Struct.builder().from(leftStruct).from(rightStruct).build();
    ProtoExpressionConverter converter =
        new ProtoExpressionConverter(lookup, extensions, unionedStruct, this);
    io.substrait.relation.physical.ImmutableNestedLoopJoin.Builder builder =
        NestedLoopJoin.builder()
            .left(left)
            .right(right)
            .condition(
                // defaults to true (aka cartesian join) if the join expression is missing
                rel.hasExpression()
                    ? converter.from(rel.getExpression())
                    : Expression.BoolLiteral.builder().value(true).build())
            .joinType(NestedLoopJoin.JoinType.fromProto(rel.getType()));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected ConsistentPartitionWindow newConsistentPartitionWindow(
      ConsistentPartitionWindowRel rel) {

    Rel input = from(rel.getInput());
    ProtoExpressionConverter protoExpressionConverter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);

    List<Expression> partitionExprs =
        rel.getPartitionExpressionsList().stream()
            .map(protoExpressionConverter::from)
            .collect(Collectors.toList());
    List<Expression.SortField> sortFields =
        rel.getSortsList().stream()
            .map(protoExpressionConverter::fromSortField)
            .collect(Collectors.toList());
    List<ConsistentPartitionWindow.WindowRelFunctionInvocation> windowRelFunctions =
        rel.getWindowFunctionsList().stream()
            .map(protoExpressionConverter::fromWindowRelFunction)
            .collect(Collectors.toList());

    ImmutableConsistentPartitionWindow.Builder builder =
        ConsistentPartitionWindow.builder()
            .input(input)
            .partitionExpressions(partitionExprs)
            .sorts(sortFields)
            .windowFunctions(windowRelFunctions);

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected AbstractExchangeRel newExchange(ExchangeRel rel) {
    ExchangeRel.ExchangeKindCase exchangeKind = rel.getExchangeKindCase();
    switch (exchangeKind) {
      case SCATTER_BY_FIELDS:
        return newScatterExchange(rel);
      case SINGLE_TARGET:
        return newSingleBucketExchange(rel);
      case MULTI_TARGET:
        return newMultiBucketExchange(rel);
      case BROADCAST:
        return newBroadcastExchange(rel);
      case ROUND_ROBIN:
        return newRoundRobinExchange(rel);
      default:
        throw new UnsupportedOperationException("Unsupported ExchangeKindCase of " + exchangeKind);
    }
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected ScatterExchange newScatterExchange(ExchangeRel rel) {
    Rel input = from(rel.getInput());
    List<AbstractExchangeRel.ExchangeTarget> targets =
        rel.getTargetsList().stream().map(this::newExchangeTarget).collect(Collectors.toList());

    ProtoExpressionConverter protoExprConverter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);
    List<FieldReference> fieldReferences =
        rel.getScatterByFields().getFieldsList().stream()
            .map(protoExprConverter::from)
            .collect(Collectors.toList());

    ImmutableScatterExchange.Builder builder =
        ScatterExchange.builder()
            .input(input)
            .addAllFields(fieldReferences)
            .partitionCount(rel.getPartitionCount())
            .targets(targets);

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected SingleBucketExchange newSingleBucketExchange(ExchangeRel rel) {
    Rel input = from(rel.getInput());
    List<AbstractExchangeRel.ExchangeTarget> targets =
        rel.getTargetsList().stream().map(this::newExchangeTarget).collect(Collectors.toList());
    ProtoExpressionConverter protoExprConverter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);

    ImmutableSingleBucketExchange.Builder builder =
        SingleBucketExchange.builder()
            .input(input)
            .partitionCount(rel.getPartitionCount())
            .targets(targets)
            .expression(protoExprConverter.from(rel.getSingleTarget().getExpression()));

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected MultiBucketExchange newMultiBucketExchange(ExchangeRel rel) {
    Rel input = from(rel.getInput());
    List<AbstractExchangeRel.ExchangeTarget> targets =
        rel.getTargetsList().stream().map(this::newExchangeTarget).collect(Collectors.toList());
    ProtoExpressionConverter protoExprConverter =
        new ProtoExpressionConverter(lookup, extensions, input.getRecordType(), this);

    ImmutableMultiBucketExchange.Builder builder =
        MultiBucketExchange.builder()
            .input(input)
            .partitionCount(rel.getPartitionCount())
            .targets(targets)
            .expression(protoExprConverter.from(rel.getMultiTarget().getExpression()))
            .constrainedToCount(rel.getMultiTarget().getConstrainedToCount());

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected RoundRobinExchange newRoundRobinExchange(ExchangeRel rel) {
    Rel input = from(rel.getInput());
    List<AbstractExchangeRel.ExchangeTarget> targets =
        rel.getTargetsList().stream().map(this::newExchangeTarget).collect(Collectors.toList());

    ImmutableRoundRobinExchange.Builder builder =
        RoundRobinExchange.builder()
            .input(input)
            .partitionCount(rel.getPartitionCount())
            .targets(targets)
            .exact(rel.getRoundRobin().getExact());

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected BroadcastExchange newBroadcastExchange(ExchangeRel rel) {
    Rel input = from(rel.getInput());
    List<AbstractExchangeRel.ExchangeTarget> targets =
        rel.getTargetsList().stream().map(this::newExchangeTarget).collect(Collectors.toList());

    ImmutableBroadcastExchange.Builder builder =
        BroadcastExchange.builder()
            .input(input)
            .partitionCount(rel.getPartitionCount())
            .targets(targets);

    if (rel.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(rel.getAdvancedExtension()));
    }
    return applyRelCommon(builder.build(), rel.getCommon());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param target the protobuf value to convert
   * @return the converted result
   */
  protected AbstractExchangeRel.ExchangeTarget newExchangeTarget(
      ExchangeRel.ExchangeTarget target) {
    ImmutableExchangeTarget.Builder builder = AbstractExchangeRel.ExchangeTarget.builder();
    builder.addAllPartitionIds(target.getPartitionIdList());
    switch (target.getTargetTypeCase()) {
      case URI:
        builder.type(TargetType.Uri.builder().uri(target.getUri()).build());
        break;
      case EXTENDED:
        builder.type(TargetType.Extended.builder().extended(target.getExtended()).build());
        break;
      default:
        throw new UnsupportedOperationException(
            "Unsupported TargetTypeCase of " + target.getTargetTypeCase());
    }
    return builder.build();
  }

  /**
   * Copies every {@link io.substrait.proto.RelCommon} field that the POJO model represents — the
   * {@link Rel#getRemap() emit mapping}, the {@link Rel#getCommonExtension() common extension}, the
   * {@link Rel#getHint() hint} and the {@link Rel#getRelAnchor() relation anchor} — onto a freshly
   * converted relation.
   *
   * <p>This is the proto → POJO counterpart of {@link RelProtoConverter}'s {@code
   * common(io.substrait.relation.Rel)} and exists so that adding a {@code RelCommon} field means
   * touching one method rather than every {@code newXxx} converter. Every {@code newXxx} method
   * whose protobuf message carries a {@code common} field must route its result through here.
   *
   * <p>Each field is only copied when the protobuf message actually carries it, and then only when
   * the converted value differs from what {@code rel} already holds. That keeps this method a true
   * no-op for a {@code common { direct {} }} message — including for custom, non-Immutables {@link
   * Rel} implementations, which inherit {@code Rel}'s throwing {@code withXxx} defaults and would
   * otherwise fail on a relation that carries no common data at all. Gating on presence rather than
   * on inequality alone also means a relation that derives one of these fields from its input (a
   * delegating wrapper) is never asked to clear it.
   *
   * <p>Note that the {@code newXxx} method has already called {@code build()} by the time this
   * runs, so a {@code @Value.Check} that requires one of these fields (see {@link LateralJoin})
   * cannot be satisfied here — such a relation must also set that field on its builder.
   *
   * @param <R> the relation type, preserved so callers keep their concrete return type
   * @param rel the relation to copy the common fields onto
   * @param relCommon the protobuf value to convert
   * @return a copy of {@code rel} carrying the converted common fields, or {@code rel} itself when
   *     the message carries none of them or it already carries them
   */
  @SuppressWarnings("unchecked")
  protected <R extends Rel> R applyRelCommon(R rel, io.substrait.proto.RelCommon relCommon) {
    // Every Immutables-generated withXxx returns the concrete relation type, so R is preserved.
    Rel result = rel;
    if (relCommon.hasRelAnchor()) {
      Optional<Integer> relAnchor = optionalRelAnchor(relCommon);
      if (!relAnchor.equals(result.getRelAnchor())) {
        result = result.withRelAnchor(relAnchor);
      }
    }
    if (relCommon.hasEmit()) {
      Optional<Rel.Remap> remap = optionalRelmap(relCommon);
      if (!remap.equals(result.getRemap())) {
        result = result.withRemap(remap);
      }
    }
    if (relCommon.hasAdvancedExtension()) {
      Optional<AdvancedExtension> commonExtension = optionalAdvancedExtension(relCommon);
      if (!commonExtension.equals(result.getCommonExtension())) {
        result = result.withCommonExtension(commonExtension);
      }
    }
    if (relCommon.hasHint()) {
      Optional<Hint> hint = optionalHint(relCommon);
      if (!hint.equals(result.getHint())) {
        result = result.withHint(hint);
      }
    }
    // A custom Rel may return its delegate rather than a re-wrapped copy from one of the withXxx
    // methods above; blame that override rather than failing the caller's assignment with a bare
    // ClassCastException.
    if (!rel.getClass().isInstance(result)) {
      throw new IllegalStateException(
          String.format(
              "%s returned %s from a RelCommon copy method; withRelAnchor/withRemap/withHint/"
                  + "withCommonExtension must return the same relation type",
              rel.getClass().getName(), result.getClass().getName()));
    }
    return (R) result;
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param relCommon the protobuf value to convert
   * @return the converted result
   */
  protected static Optional<Rel.Remap> optionalRelmap(io.substrait.proto.RelCommon relCommon) {
    return Optional.ofNullable(
        relCommon.hasEmit() ? Rel.Remap.of(relCommon.getEmit().getOutputMappingList()) : null);
  }

  /**
   * Converts the {@link io.substrait.proto.RelCommon#getRelAnchor()} field to its POJO
   * representation.
   *
   * @param relCommon the protobuf value to convert
   * @return the converted result
   */
  protected static Optional<Integer> optionalRelAnchor(io.substrait.proto.RelCommon relCommon) {
    return relCommon.hasRelAnchor() ? Optional.of(relCommon.getRelAnchor()) : Optional.empty();
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param relCommon the protobuf value to convert
   * @return the converted result
   */
  protected Optional<Hint> optionalHint(io.substrait.proto.RelCommon relCommon) {
    if (!relCommon.hasHint()) return Optional.empty();
    io.substrait.proto.RelCommon.Hint hint = relCommon.getHint();
    io.substrait.hint.ImmutableHint.Builder builder =
        Hint.builder().addAllOutputNames(hint.getOutputNamesList());
    if (!hint.getAlias().isEmpty()) {
      builder.alias(hint.getAlias());
    }
    if (hint.hasAdvancedExtension()) {
      builder.extension(protoExtensionConverter.fromProto(hint.getAdvancedExtension()));
    }
    if (hint.hasStats()) {
      io.substrait.proto.RelCommon.Hint.Stats stats = hint.getStats();
      io.substrait.hint.ImmutableStats.Builder statsBuilder = Stats.builder();
      statsBuilder.recordSize(stats.getRecordSize()).rowCount(stats.getRowCount());
      if (stats.hasAdvancedExtension()) {
        statsBuilder.extension(protoExtensionConverter.fromProto(stats.getAdvancedExtension()));
      }
      builder.stats(statsBuilder.build());
    }
    if (hint.hasConstraint()) {
      io.substrait.proto.RelCommon.Hint.RuntimeConstraint constraint = hint.getConstraint();
      io.substrait.hint.ImmutableRuntimeConstraint.Builder constraintBuilder =
          RuntimeConstraint.builder();
      if (constraint.hasAdvancedExtension()) {
        constraintBuilder.extension(
            protoExtensionConverter.fromProto(constraint.getAdvancedExtension()));
      }
      builder.runtimeConstraint(constraintBuilder.build());
    }

    hint.getLoadedComputationsList()
        .forEach(
            loadedComp ->
                builder.addLoadedComputations(
                    LoadedComputation.builder()
                        .computationId(loadedComp.getComputationIdReference())
                        .computationType(ComputationType.fromProto(loadedComp.getType()))
                        .build()));
    hint.getSavedComputationsList()
        .forEach(
            savedComp ->
                builder.addSavedComputations(
                    SavedComputation.builder()
                        .computationId(savedComp.getComputationId())
                        .computationType(ComputationType.fromProto(savedComp.getType()))
                        .build()));

    return Optional.of(builder.build());
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param relCommon the protobuf value to convert
   * @return the converted result
   */
  protected Optional<AdvancedExtension> optionalAdvancedExtension(
      io.substrait.proto.RelCommon relCommon) {
    return Optional.ofNullable(
        relCommon.hasAdvancedExtension()
            ? protoExtensionConverter.fromProto(relCommon.getAdvancedExtension())
            : null);
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param rel the protobuf value to convert
   * @return the converted result
   */
  protected Optional<MaskExpression> optionalMaskExpression(ReadRel rel) {
    return Optional.ofNullable(
        rel.hasProjection() ? ProtoMaskExpressionConverter.fromProto(rel.getProjection()) : null);
  }

  /** Override to provide a custom converter for {@link ExtensionLeafRel#getDetail()} data */
  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param any the protobuf value to convert
   * @return the converted result
   */
  protected Extension.LeafRelDetail detailFromExtensionLeafRel(com.google.protobuf.Any any) {
    return emptyDetail();
  }

  /** Override to provide a custom converter for {@link ExtensionSingleRel#getDetail()} data */
  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param any the protobuf value to convert
   * @return the converted result
   */
  protected Extension.SingleRelDetail detailFromExtensionSingleRel(com.google.protobuf.Any any) {
    return emptyDetail();
  }

  /** Override to provide a custom converter for {@link ExtensionMultiRel#getDetail()} data */
  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param any the protobuf value to convert
   * @return the converted result
   */
  protected Extension.MultiRelDetail detailFromExtensionMultiRel(com.google.protobuf.Any any) {
    return emptyDetail();
  }

  /**
   * Override to provide a custom converter for {@link
   * io.substrait.proto.ReadRel.ExtensionTable#getDetail()} data
   */
  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param any the protobuf value to convert
   * @return the converted result
   */
  protected Extension.ExtensionTableDetail detailFromExtensionTable(com.google.protobuf.Any any) {
    return emptyDetail();
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param any the protobuf value to convert
   * @return the converted result
   */
  protected Extension.WriteExtensionObject detailFromWriteExtensionObject(
      com.google.protobuf.Any any) {
    return emptyDetail();
  }

  /**
   * Converts the corresponding protobuf message to its POJO representation.
   *
   * @param any the protobuf value to convert
   * @return the converted result
   */
  protected Extension.DdlExtensionObject detailFromDdlExtensionObject(com.google.protobuf.Any any) {
    return emptyDetail();
  }

  private EmptyDetail emptyDetail() {
    return new EmptyDetail();
  }
}
