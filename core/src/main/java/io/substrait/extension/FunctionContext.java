package io.substrait.extension;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.BeanDescription;
import com.fasterxml.jackson.databind.BeanProperty;
import com.fasterxml.jackson.databind.DeserializationConfig;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.Module;
import com.fasterxml.jackson.databind.deser.BeanDeserializerModifier;
import com.fasterxml.jackson.databind.deser.std.DelegatingDeserializer;
import com.fasterxml.jackson.databind.module.SimpleModule;
import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Passes a function's name, description, metadata and deprecation status down to its impls during
 * extension YAML deserialization so that each impl is built directly with all fields it requires.
 *
 * <p>A function's fields are published as per-call attributes of the {@link DeserializationContext}
 * before its impls are read, and impls receive them through {@link
 * com.fasterxml.jackson.annotation.JacksonInject}.
 */
final class FunctionContext {
  static final String NAME = "io.substrait.extension.function.name";
  static final String DESCRIPTION = "io.substrait.extension.function.description";
  static final String METADATA = "io.substrait.extension.function.metadata";
  static final String DEPRECATION_STATUS = "io.substrait.extension.function.deprecation_status";

  // Specifies the generated classes whose deserialization provides a FunctionContext to their
  // impls. Only the generated classes are listed, to avoid also wrapping their nested Json classes.
  private static final Set<Class<?>> TARGET_CLASSES =
      new HashSet<>(
          Arrays.asList(
              ImmutableSimpleExtension.ScalarFunction.class,
              ImmutableSimpleExtension.AggregateFunction.class,
              ImmutableSimpleExtension.WindowFunction.class,
              ImmutableSimpleExtension.TableFunction.class));

  private FunctionContext() {}

  /** Returns a module that publishes each function's fields before its impls are read. */
  static Module module() {
    return new SimpleModule()
        .setDeserializerModifier(
            new BeanDeserializerModifier() {
              @Override
              public JsonDeserializer<?> modifyDeserializer(
                  DeserializationConfig config,
                  BeanDescription beanDesc,
                  JsonDeserializer<?> deserializer) {
                return TARGET_CLASSES.contains(beanDesc.getBeanClass())
                    ? new FunctionDeserializer(deserializer)
                    : deserializer;
              }
            });
  }

  /**
   * Injectable values that look each value up in the attributes of the current deserialization
   * context. Attributes are set by {@link FunctionDeserializer} and {@link SimpleExtension#load}.
   */
  static final InjectableValues INJECTABLE_VALUES =
      new InjectableValues() {
        @Override
        public Object findInjectableValue(
            Object valueId,
            DeserializationContext ctxt,
            BeanProperty forProperty,
            Object beanInstance) {
          return ctxt.getAttribute(valueId);
        }
      };

  private static final class FunctionDeserializer extends DelegatingDeserializer {
    private static final long serialVersionUID = 1L;

    private static final List<String> FUNCTION_ONLY_FIELDS =
        Arrays.asList("name", "urn", "metadata");

    FunctionDeserializer(JsonDeserializer<?> delegatee) {
      super(delegatee);
    }

    @Override
    protected JsonDeserializer<?> newDelegatingInstance(JsonDeserializer<?> newDelegatee) {
      return new FunctionDeserializer(newDelegatee);
    }

    @Override
    public Object deserialize(JsonParser p, DeserializationContext ctxt) throws IOException {
      // As YAML does not guarantee field orderings, we need to read the whole function first to
      // ensure that attributes needed to populate the impls are set
      JsonNode node = ctxt.readTree(p);
      rejectFunctionOnlyFieldsInImpls(node, ctxt);
      ctxt.setAttribute(NAME, text(node.get("name")));
      ctxt.setAttribute(DESCRIPTION, text(node.get("description")));
      ctxt.setAttribute(
          METADATA,
          node.hasNonNull("metadata")
              ? Optional.of(ctxt.readTreeAsValue(node.get("metadata"), Map.class))
              : Optional.empty());
      ctxt.setAttribute(
          DEPRECATION_STATUS,
          node.hasNonNull("deprecated")
              ? Optional.of(
                  ctxt.readTreeAsValue(
                      node.get("deprecated"), SimpleExtension.DeprecationStatus.class))
              : Optional.empty());

      JsonParser treeParser = node.traverse(p.getCodec());
      treeParser.nextToken();
      try {
        return super.deserialize(treeParser, ctxt);
      } finally {
        // As the ctxt object is shared for the whole deserialization, we reset the field values
        // here to avoid accidental leakage across functions
        ctxt.setAttribute(NAME, null);
        ctxt.setAttribute(DESCRIPTION, null);
        ctxt.setAttribute(METADATA, null);
        ctxt.setAttribute(DEPRECATION_STATUS, null);
      }
    }

    /**
     * Rejects impls that set fields the spec only defines above the impl level. Impls receive these
     * values from the enclosing function and extension instead.
     */
    private void rejectFunctionOnlyFieldsInImpls(JsonNode function, DeserializationContext ctxt)
        throws IOException {
      JsonNode impls = function.get("impls");
      // Malformed impls are left for the delegate deserializer to report.
      if (impls == null || !impls.isArray()) {
        return;
      }
      for (JsonNode impl : impls) {
        for (String field : FUNCTION_ONLY_FIELDS) {
          if (impl.has(field)) {
            ctxt.reportInputMismatch(
                this,
                "Impl of function '%s' sets '%s', which is only allowed at the function level",
                text(function.get("name")),
                field);
          }
        }
      }
    }

    private static String text(JsonNode node) {
      return node == null || node.isNull() ? null : node.asText();
    }
  }
}
