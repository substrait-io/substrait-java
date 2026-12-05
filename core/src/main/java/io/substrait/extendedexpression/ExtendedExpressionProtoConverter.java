package io.substrait.extendedexpression;

import io.substrait.expression.proto.ExpressionProtoConverter;
import io.substrait.expression.proto.NestingDetacher;
import io.substrait.extension.ExtensionCollector;
import io.substrait.plan.Plan;
import io.substrait.proto.ExpressionReference;
import io.substrait.proto.ExtendedExpression;
import io.substrait.proto.Version;
import io.substrait.relation.AggregateFunctionProtoConverter;
import io.substrait.relation.RelProtoConverter;
import io.substrait.type.proto.TypeProtoConverter;
import io.substrait.util.EmptyVisitationContext;

/**
 * Converts from {@link io.substrait.extendedexpression.ExtendedExpression} to {@link
 * io.substrait.proto.ExtendedExpression}
 */
public class ExtendedExpressionProtoConverter {
  private final NestingDetacher nestingDetacher;

  /**
   * Creates a converter that uses {@link NestingDetacher#defaultDetacher()}, which leaves an
   * extended expression unchanged unless its expressions nest too deeply for protobuf parsers with
   * default limits. Callers targeting consumers that support {@code detached_rels} can opt in with
   * {@link NestingDetacher#withDetachedRelations()}.
   */
  public ExtendedExpressionProtoConverter() {
    this(NestingDetacher.defaultDetacher());
  }

  /**
   * Creates a converter that bounds the nesting depth of its output with the given detacher.
   *
   * @param nestingDetacher bounds the nesting depth of each {@link ExtendedExpression}, must not be
   *     null
   */
  public ExtendedExpressionProtoConverter(NestingDetacher nestingDetacher) {
    if (nestingDetacher == null) {
      throw new IllegalArgumentException("NestingDetacher is required");
    }
    this.nestingDetacher = nestingDetacher;
  }

  /**
   * Converts an {@link io.substrait.extendedexpression.ExtendedExpression} into its protobuf
   * representation.
   *
   * @param extendedExpression the extended expression to convert
   * @return the protobuf {@link ExtendedExpression} representation
   */
  public ExtendedExpression toProto(
      io.substrait.extendedexpression.ExtendedExpression extendedExpression) {

    ExtendedExpression.Builder builder = ExtendedExpression.newBuilder();
    ExtensionCollector functionCollector =
        new ExtensionCollector(
            extendedExpression.getRetainedExtensionUrns(),
            extendedExpression.getRetainedExtensions());

    RelProtoConverter relConverter = new RelProtoConverter(functionCollector);
    final ExpressionProtoConverter expressionProtoConverter =
        relConverter.getExpressionProtoConverter();
    final TypeProtoConverter typeProtoConverter = relConverter.getTypeProtoConverter();
    final AggregateFunctionProtoConverter aggregateFunctionProtoConverter =
        new AggregateFunctionProtoConverter(
            functionCollector, expressionProtoConverter, typeProtoConverter);

    for (io.substrait.extendedexpression.ExtendedExpression.ExpressionReferenceBase
        expressionReference : extendedExpression.getReferredExpressions()) {
      if (expressionReference
          instanceof io.substrait.extendedexpression.ExtendedExpression.ExpressionReference) {
        io.substrait.extendedexpression.ExtendedExpression.ExpressionReference et =
            (io.substrait.extendedexpression.ExtendedExpression.ExpressionReference)
                expressionReference;
        io.substrait.proto.Expression expressionProto =
            et.getExpression().accept(expressionProtoConverter, EmptyVisitationContext.INSTANCE);
        ExpressionReference.Builder expressionReferenceBuilder =
            ExpressionReference.newBuilder()
                .setExpression(expressionProto)
                .addAllOutputNames(expressionReference.getOutputNames());
        builder.addReferredExpr(expressionReferenceBuilder);
      } else if (expressionReference
          instanceof
          io.substrait.extendedexpression.ExtendedExpression.AggregateFunctionReference) {
        io.substrait.extendedexpression.ExtendedExpression.AggregateFunctionReference aft =
            (io.substrait.extendedexpression.ExtendedExpression.AggregateFunctionReference)
                expressionReference;
        ExpressionReference.Builder expressionReferenceBuilder =
            ExpressionReference.newBuilder()
                .setMeasure(aggregateFunctionProtoConverter.toProto(aft.getMeasure()))
                .addAllOutputNames(expressionReference.getOutputNames());
        builder.addReferredExpr(expressionReferenceBuilder);
      } else {
        throw new UnsupportedOperationException(
            "Only Expression or Aggregate Function type are supported in conversion to proto Extended Expressions");
      }
    }
    builder.setBaseSchema(extendedExpression.getBaseSchema().toProto(typeProtoConverter));

    functionCollector.addExtensionsToExtendedExpression(builder);
    builder.addAllExpectedTypeUrls(extendedExpression.getExpectedTypeUrls());
    if (extendedExpression.getAdvancedExtension().isPresent()) {
      builder.setAdvancedExtensions(extendedExpression.getAdvancedExtension().get());
    }
    Plan.Version declaredVersion = extendedExpression.getVersion();
    Version.Builder versionBuilder =
        Version.newBuilder()
            .setMajorNumber(declaredVersion.getMajor())
            .setMinorNumber(declaredVersion.getMinor())
            .setPatchNumber(declaredVersion.getPatch());
    declaredVersion.getGitHash().ifPresent(versionBuilder::setGitHash);
    declaredVersion.getProducer().ifPresent(versionBuilder::setProducer);
    builder.setVersion(versionBuilder.build());
    // Retain existing ordinals before appending any newly detached subtrees.
    builder.addAllDetachedExpressions(extendedExpression.getRetainedDetachedExpressions());
    builder.addAllDetachedRels(extendedExpression.getRetainedDetachedRelations());
    ExtendedExpression bounded = nestingDetacher.detach(builder.build());
    Version version =
        NestingDetacher.versionForTables(
            bounded.getVersion(),
            bounded.getDetachedExpressionsCount(),
            bounded.getDetachedRelsCount());
    return version == bounded.getVersion()
        ? bounded
        : bounded.toBuilder().setVersion(version).build();
  }
}
