package io.substrait.extension;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.substrait.function.ParameterizedType;
import io.substrait.type.TypeCreator;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Tests loading of {@code table_functions} from extension YAML. */
class TableFunctionExtensionTest {

  private static final String TEST_URN = "extension:test:table_functions";

  private static final String TEST_YAML =
      extensionYaml(
          "table_functions:\n"
              + "  - name: sequence\n"
              + "    description: Produces the integers from start to stop.\n"
              + "    impls:\n"
              + "      - args:\n"
              + "          - name: start\n"
              + "            value: i64\n"
              + "          - name: stop\n"
              + "            value: i64\n"
              + "        schema: struct<i64>\n");

  private static String extensionYaml(String body) {
    return "urn: " + TEST_URN + "\n" + body;
  }

  @Test
  void concreteSchemaImplIsLoaded() {
    SimpleExtension.ExtensionCollection collection = SimpleExtension.load(TEST_YAML);

    assertEquals(1, collection.tableFunctions().size());
    SimpleExtension.TableFunctionVariant fn = collection.tableFunctions().get(0);
    assertEquals("sequence", fn.name());
    assertEquals(TEST_URN, fn.urn());
    assertEquals("sequence:i64_i64", fn.key());
    assertEquals("Produces the integers from start to stop.", fn.description());
    assertEquals(2, fn.args().size());
    assertEquals(TypeCreator.REQUIRED.struct(TypeCreator.REQUIRED.I64), fn.schema().get());
  }

  @Test
  void derivedSchemaImplIsLoaded() {
    SimpleExtension.ExtensionCollection collection =
        SimpleExtension.load(
            extensionYaml(
                "table_functions:\n"
                    + "  - name: repeat_value\n"
                    + "    impls:\n"
                    + "      - args:\n"
                    + "          - name: value\n"
                    + "            value: any1\n"
                    + "        schema: struct<any1>\n"));

    SimpleExtension.TableFunctionVariant fn = collection.tableFunctions().get(0);
    // struct<any1> mentions a type parameter, so it parses as a parameterized (not concrete) type
    assertTrue(fn.schema().get() instanceof ParameterizedType.Struct);
    assertFalse(((ParameterizedType.Struct) fn.schema().get()).nullable());
  }

  @Test
  void implWithoutSchemaIsLoaded() {
    SimpleExtension.ExtensionCollection collection =
        SimpleExtension.load(
            extensionYaml(
                "table_functions:\n"
                    + "  - name: parse_records\n"
                    + "    impls:\n"
                    + "      - args:\n"
                    + "          - name: payload\n"
                    + "            value: string\n"));

    SimpleExtension.TableFunctionVariant fn = collection.tableFunctions().get(0);
    assertEquals("parse_records:str", fn.key());
    assertFalse(fn.schema().isPresent());
  }

  @Test
  void variadicOptionsMetadataAndImplDescriptionAreLoaded() {
    SimpleExtension.ExtensionCollection collection =
        SimpleExtension.load(
            extensionYaml(
                "table_functions:\n"
                    + "  - name: f\n"
                    + "    description: parent\n"
                    + "    metadata:\n"
                    + "      k: v\n"
                    + "    impls:\n"
                    + "      - description: overload\n"
                    + "        args:\n"
                    + "          - value: i32\n"
                    + "        variadic:\n"
                    + "          min: 1\n"
                    + "        options:\n"
                    + "          mode:\n"
                    + "            values: [A, B]\n"
                    + "      - args:\n"
                    + "          - value: string\n"));

    List<SimpleExtension.TableFunctionVariant> fns = collection.tableFunctions();
    assertEquals(2, fns.size());
    SimpleExtension.TableFunctionVariant first = fns.get(0);
    assertEquals("overload", first.description());
    assertEquals(1, first.variadic().get().getMin());
    assertEquals(List.of("A", "B"), first.options().get("mode").getValues());
    assertEquals("v", first.metadata().get().get("k"));
    assertEquals("parent", fns.get(1).description());
  }

  @Test
  void anchorLookupFindsTableFunction() {
    SimpleExtension.ExtensionCollection collection = SimpleExtension.load(TEST_YAML);

    SimpleExtension.TableFunctionVariant fn =
        collection.getTableFunction(
            SimpleExtension.FunctionAnchor.of(TEST_URN, "sequence:i64_i64"));
    assertEquals("sequence", fn.name());
    assertEquals(fn.getAnchor(), SimpleExtension.FunctionAnchor.of(TEST_URN, fn.key()));
  }

  @Test
  void anchorLookupDistinguishesUnknownKeyFromUnloadedUrn() {
    SimpleExtension.ExtensionCollection collection = SimpleExtension.load(TEST_YAML);

    IllegalArgumentException unknownKey =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                collection.getTableFunction(
                    SimpleExtension.FunctionAnchor.of(TEST_URN, "nope:i64")));
    assertTrue(unknownKey.getMessage().contains("no table function with this key"));

    IllegalArgumentException unloaded =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                collection.getTableFunction(
                    SimpleExtension.FunctionAnchor.of("extension:other:x", "nope:i64")));
    assertTrue(unloaded.getMessage().contains("not currently loaded"));
  }

  @Test
  void mergeKeepsTableFunctionsFromBothCollections() {
    SimpleExtension.ExtensionCollection other =
        SimpleExtension.load(
            extensionYaml(
                "table_functions:\n"
                    + "  - name: parse_records\n"
                    + "    impls:\n"
                    + "      - args:\n"
                    + "          - name: payload\n"
                    + "            value: string\n"));
    SimpleExtension.ExtensionCollection merged = SimpleExtension.load(TEST_YAML).merge(other);

    assertEquals(2, merged.tableFunctions().size());
    assertEquals(
        "sequence",
        merged
            .getTableFunction(SimpleExtension.FunctionAnchor.of(TEST_URN, "sequence:i64_i64"))
            .name());
    assertEquals(
        "parse_records",
        merged
            .getTableFunction(SimpleExtension.FunctionAnchor.of(TEST_URN, "parse_records:str"))
            .name());
  }
}
