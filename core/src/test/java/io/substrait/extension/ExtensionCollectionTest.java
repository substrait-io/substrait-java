package io.substrait.extension;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Verifies how {@link SimpleExtension.ExtensionCollection} reports failed lookups. */
class ExtensionCollectionTest {

  private static final String TYPES_ONLY_URN = "extension:test:types_only";

  private static final SimpleExtension.ExtensionCollection TYPES_ONLY =
      SimpleExtension.load("urn: " + TYPES_ONLY_URN + "\ntypes:\n  - name: point\n");

  @Test
  void unknownTypeInLoadedTypesOnlyExtensionReportsMissingType() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> TYPES_ONLY.getType(SimpleExtension.TypeAnchor.of(TYPES_ONLY_URN, "line")));
    assertTrue(e.getMessage().contains("is loaded but no type"), e.getMessage());
  }

  @Test
  void unknownFunctionInLoadedTypesOnlyExtensionReportsMissingFunction() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                TYPES_ONLY.getScalarFunction(
                    SimpleExtension.FunctionAnchor.of(TYPES_ONLY_URN, "f:i64")));
    assertTrue(e.getMessage().contains("is loaded but no scalar function"), e.getMessage());
  }

  @Test
  void typeInUnloadedExtensionReportsUnloadedExtension() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                TYPES_ONLY.getType(SimpleExtension.TypeAnchor.of("extension:test:other", "point")));
    assertTrue(e.getMessage().contains("not currently loaded"), e.getMessage());
  }

  @Test
  void typesOnlyExtensionUrnIsContained() {
    assertTrue(TYPES_ONLY.containsUrn(TYPES_ONLY_URN));
  }
}
