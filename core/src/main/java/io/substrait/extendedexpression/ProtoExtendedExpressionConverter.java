package io.substrait.extendedexpression;

import io.substrait.expression.Expression;
import io.substrait.expression.proto.DetachedSubtrees;
import io.substrait.expression.proto.ProtoExpressionConverter;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.extension.ExtensionLookup;
import io.substrait.extension.ImmutableExtensionLookup;
import io.substrait.extension.SimpleExtension;
import io.substrait.plan.ImmutableVersion;
import io.substrait.plan.Plan;
import io.substrait.proto.ExpressionReference;
import io.substrait.proto.NamedStruct;
import io.substrait.relation.ProtoAggregateFunctionConverter;
import io.substrait.relation.ProtoRelConverter;
import io.substrait.type.proto.ProtoTypeConverter;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** Converts from {@link io.substrait.proto.ExtendedExpression} to {@link ExtendedExpression} */
public class ProtoExtendedExpressionConverter {
  /** Collection of extensions used to resolve function and type references. */
  protected final SimpleExtension.ExtensionCollection extensionCollection;

  /** Creates a converter using the default extension collection. */
  public ProtoExtendedExpressionConverter() {
    this(DefaultExtensionCatalog.DEFAULT_COLLECTION);
  }

  /**
   * Creates a converter using the given extension collection.
   *
   * @param extensionCollection the extension collection to resolve functions and types against,
   *     must not be null
   */
  public ProtoExtendedExpressionConverter(SimpleExtension.ExtensionCollection extensionCollection) {
    if (extensionCollection == null) {
      throw new IllegalArgumentException("ExtensionCollection is required");
    }
    this.extensionCollection = extensionCollection;
  }

  /**
   * Override hook for providing custom {@link ProtoRelConverter} implementations when converting
   * subqueries inside an extended expression.
   *
   * @param functionLookup lookup used to resolve function references while converting relations
   * @return the {@link ProtoRelConverter} to use
   */
  protected ProtoRelConverter getProtoRelConverter(final ExtensionLookup functionLookup) {
    return new ProtoRelConverter(functionLookup, this.extensionCollection);
  }

  /**
   * Converts a proto {@link io.substrait.proto.ExtendedExpression} into its POJO {@link
   * ExtendedExpression}.
   *
   * @param extendedExpression the proto extended expression to convert
   * @return the converted extended expression
   */
  public ExtendedExpression from(io.substrait.proto.ExtendedExpression extendedExpression) {
    // fill in simple extension information through a discovery in the current proto-extended
    // expression
    ExtensionLookup functionLookup =
        ImmutableExtensionLookup.builder().from(extendedExpression).build();

    NamedStruct baseSchemaProto = extendedExpression.getBaseSchema();

    io.substrait.type.NamedStruct namedStruct =
        io.substrait.type.NamedStruct.fromProto(
            baseSchemaProto, new ProtoTypeConverter(functionLookup, extensionCollection));

    ProtoRelConverter relConverter = getProtoRelConverter(functionLookup);
    DetachedSubtrees detachedSubtrees = DetachedSubtrees.of(extendedExpression);
    return relConverter.withDetachedSubtrees(
        detachedSubtrees,
        () -> {
          ProtoExpressionConverter protoExpressionConverter =
              new ProtoExpressionConverter(
                  functionLookup, this.extensionCollection, namedStruct.struct(), relConverter);

          List<ExtendedExpression.ExpressionReferenceBase> expressionReferences = new ArrayList<>();

          for (ExpressionReference expressionReference : extendedExpression.getReferredExprList()) {

            switch (expressionReference.getExprTypeCase()) {
              case EXPRESSION:
                Expression expressionPojo =
                    protoExpressionConverter.from(expressionReference.getExpression());
                ImmutableExpressionReference buildExpression =
                    ImmutableExpressionReference.builder()
                        .expression(expressionPojo)
                        .addAllOutputNames(expressionReference.getOutputNamesList())
                        .build();
                expressionReferences.add(buildExpression);
                break;
              case MEASURE:
                io.substrait.relation.Aggregate.Measure measure =
                    io.substrait.relation.Aggregate.Measure.builder()
                        .function(
                            new ProtoAggregateFunctionConverter(
                                    functionLookup, extensionCollection, protoExpressionConverter)
                                .from(expressionReference.getMeasure()))
                        .build();
                ImmutableAggregateFunctionReference buildMeasure =
                    ImmutableAggregateFunctionReference.builder()
                        .measure(measure)
                        .addAllOutputNames(expressionReference.getOutputNamesList())
                        .build();
                expressionReferences.add(buildMeasure);
                break;
              case EXPRTYPE_NOT_SET:
                throw new UnsupportedOperationException(
                    "You must specify the expression type in conversion from proto to pojo Extended Expressions: Expression or Aggregate Function.");
              default:
                throw new UnsupportedOperationException(
                    "Only Expression or Aggregate Function type are supported in conversion from proto to pojo Extended Expressions.");
            }
          }

          ImmutableExtendedExpression.Builder builder =
              ImmutableExtendedExpression.builder()
                  .referredExpressions(expressionReferences)
                  .expectedTypeUrls(extendedExpression.getExpectedTypeUrlsList())
                  .advancedExtension(
                      Optional.ofNullable(
                          extendedExpression.hasAdvancedExtensions()
                              ? extendedExpression.getAdvancedExtensions()
                              : null))
                  .baseSchema(namedStruct);
          if (extendedExpression.hasVersion()) {
            io.substrait.proto.Version version = extendedExpression.getVersion();
            ImmutableVersion.Builder versionBuilder =
                Plan.Version.builder()
                    .major(version.getMajorNumber())
                    .minor(version.getMinorNumber())
                    .patch(version.getPatchNumber());
            if (!version.getGitHash().isEmpty()) {
              versionBuilder.gitHash(Optional.of(version.getGitHash()));
            }
            if (!version.getProducer().isEmpty()) {
              versionBuilder.producer(Optional.of(version.getProducer()));
            }
            builder.version(versionBuilder.build());
          }
          if (detachedSubtrees.needsRetainedEntries()) {
            builder.retainedDetachedExpressions(detachedSubtrees.unresolvedPrefix());
            builder.retainedDetachedRelations(detachedSubtrees.unresolvedRelationPrefix());
            builder.retainedExtensionUrns(extendedExpression.getExtensionUrnsList());
            builder.retainedExtensions(extendedExpression.getExtensionsList());
          }

          return builder.build();
        });
  }
}
