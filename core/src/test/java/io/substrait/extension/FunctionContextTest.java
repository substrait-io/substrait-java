package io.substrait.extension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Verifies that function impls inherit the function fields during deserialization. */
class FunctionContextTest {

  private static final String URN = "extension:test:function_context";

  @Test
  void implsListedBeforeFunctionFieldsInheritThem() {
    SimpleExtension.ExtensionCollection collection =
        SimpleExtension.load(
            "urn: "
                + URN
                + "\n"
                + "scalar_functions:\n"
                + "  - impls:\n"
                + "      - args:\n"
                + "          - value: i64\n"
                + "        return: i64\n"
                + "    name: f\n"
                + "    description: function description\n"
                + "    metadata:\n"
                + "      k: v\n"
                + "    deprecated:\n"
                + "      since: 1.0.0\n");

    SimpleExtension.ScalarFunctionVariant fn = collection.scalarFunctions().get(0);
    assertEquals("f", fn.name());
    assertEquals(URN, fn.urn());
    assertEquals("f:i64", fn.key());
    assertEquals("function description", fn.description());
    assertEquals("v", fn.metadata().get().get("k"));
    assertEquals("1.0.0", fn.deprecated().get().since());
  }

  @Test
  void explicitNullFunctionFieldsAreTreatedAsAbsent() {
    SimpleExtension.ExtensionCollection collection =
        SimpleExtension.load(
            "urn: "
                + URN
                + "\n"
                + "scalar_functions:\n"
                + "  - name: f\n"
                + "    metadata: null\n"
                + "    deprecated: null\n"
                + "    impls:\n"
                + "      - args:\n"
                + "          - value: i64\n"
                + "        return: i64\n");

    SimpleExtension.ScalarFunctionVariant fn = collection.scalarFunctions().get(0);
    assertFalse(fn.metadata().isPresent());
    assertFalse(fn.deprecated().isPresent());
  }

  @ParameterizedTest
  @ValueSource(strings = {"name: g", "urn: extension:test:other", "metadata: {k: v}"})
  void implsSettingFunctionOnlyFieldsAreRejected(String implField) {
    String yaml =
        "urn: "
            + URN
            + "\n"
            + "scalar_functions:\n"
            + "  - name: f\n"
            + "    impls:\n"
            + "      - "
            + implField
            + "\n"
            + "        args:\n"
            + "          - value: i64\n"
            + "        return: i64\n";

    String field = implField.substring(0, implField.indexOf(':'));
    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> SimpleExtension.load(yaml));
    assertTrue(
        e.getMessage()
            .contains(
                "Impl of function 'f' sets '"
                    + field
                    + "', which is only allowed at the function level"),
        e.getMessage());
  }

  @Test
  void singleObjectImplsAreRejected() {
    String yaml =
        "urn: "
            + URN
            + "\n"
            + "scalar_functions:\n"
            + "  - name: f\n"
            + "    impls:\n"
            + "      deprecated:\n"
            + "        since: 1.0.0\n"
            + "        metadata:\n"
            + "          k: v\n"
            + "      args:\n"
            + "        - value: i64\n"
            + "      return: i64\n";

    IllegalStateException e =
        assertThrows(IllegalStateException.class, () -> SimpleExtension.load(yaml));
    assertInstanceOf(MismatchedInputException.class, e.getCause());
    assertFalse(e.getMessage().contains("only allowed at the function level"), e.getMessage());
  }

  @Test
  void explicitNullImplFieldsInheritFunctionFields() {
    SimpleExtension.ExtensionCollection collection =
        SimpleExtension.load(
            "urn: "
                + URN
                + "\n"
                + "scalar_functions:\n"
                + "  - name: f\n"
                + "    description: function description\n"
                + "    deprecated:\n"
                + "      since: 1.0.0\n"
                + "    impls:\n"
                + "      - description: null\n"
                + "        deprecated: null\n"
                + "        args:\n"
                + "          - value: i64\n"
                + "        return: i64\n");

    SimpleExtension.ScalarFunctionVariant fn = collection.scalarFunctions().get(0);
    assertEquals("function description", fn.description());
    assertEquals("1.0.0", fn.deprecated().get().since());
  }

  @Test
  void nonNullImplFieldsOverrideFunctionFields() {
    SimpleExtension.ExtensionCollection collection =
        SimpleExtension.load(
            "urn: "
                + URN
                + "\n"
                + "scalar_functions:\n"
                + "  - name: f\n"
                + "    description: function description\n"
                + "    deprecated:\n"
                + "      since: 1.0.0\n"
                + "    impls:\n"
                + "      - description: impl description\n"
                + "        deprecated:\n"
                + "          since: 2.0.0\n"
                + "        args:\n"
                + "          - value: i64\n"
                + "        return: i64\n");

    SimpleExtension.ScalarFunctionVariant fn = collection.scalarFunctions().get(0);
    assertEquals("impl description", fn.description());
    assertEquals("2.0.0", fn.deprecated().get().since());
  }
}
