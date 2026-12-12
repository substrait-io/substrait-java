package io.substrait.extension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;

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
}
