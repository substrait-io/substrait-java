package io.substrait.isthmus;

import io.substrait.isthmus.calcite.SubstraitTable;
import io.substrait.relation.NamedScan;
import io.substrait.relation.NamedUpdate;
import io.substrait.relation.NamedWrite;
import io.substrait.relation.Rel;
import io.substrait.relation.RelCopyOnWriteVisitor;
import io.substrait.type.NamedStruct;
import io.substrait.util.EmptyVisitationContext;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.jspecify.annotations.NonNull;

/** For use in generating {@link CalciteSchema}s from Substrait {@link Rel}s */
public class SchemaCollector {

  private static final boolean CASE_SENSITIVE = false;

  private final RelDataTypeFactory typeFactory;
  private final TypeConverter typeConverter;

  /**
   * Creates a new {@code SchemaCollector} with the specified type factory and type converter.
   *
   * @param typeFactory Calcite {@link RelDataTypeFactory} used for creating relational types
   * @param typeConverter converter for mapping between Calcite and Substrait types
   */
  @Deprecated
  public SchemaCollector(RelDataTypeFactory typeFactory, TypeConverter typeConverter) {
    this.typeFactory = typeFactory;
    this.typeConverter = typeConverter;
  }

  /**
   * Creates a SchemaCollector using configuration from the provider.
   *
   * @param converterProvider the converter provider containing type factory and type converter
   */
  public SchemaCollector(ConverterProvider converterProvider) {
    this.typeFactory = converterProvider.getTypeFactory();
    this.typeConverter = converterProvider.getTypeConverter();
  }

  /**
   * Returns a {@link CalciteSchema} containing all tables and schemas defined in {@link NamedScan}s
   * and {@link NamedWrite}s within the provided relation operation tree.
   *
   * @param rel the relation operation tree to gather the tables and schemas from, must not be null
   * @return the {@link CalciteSchema} containing the discovered tables and schemas
   */
  public CalciteSchema toSchema(@NonNull final Rel rel) {
    // Create the root schema under which all tables and schemas will be nested.
    CalciteSchema rootSchema = CalciteSchema.createRootSchema(false, false);

    for (Map.Entry<List<String>, NamedStruct> entry : TableGatherer.gatherTables(rel).entrySet()) {
      List<String> names = entry.getKey();
      NamedStruct namedStruct = entry.getValue();

      // The last name in names is the table name. All others are schema names.
      String tableName = names.get(names.size() - 1);

      CalciteSchema schema =
          Utils.createCalciteSchemaFromNames(rootSchema, names.subList(0, names.size() - 1));

      // Create the table if it is not present
      CalciteSchema.TableEntry table = schema.getTable(tableName, CASE_SENSITIVE);
      if (table == null) {
        // A relation's row type says what its columns are, not whether a value is there, and
        // Calcite builds one NOT NULL wherever it derives one -- so a schema struct contributes
        // its fields and not its own nullability.
        RelDataType rowType =
            typeFactory.createTypeWithNullability(
                typeConverter.toCalcite(typeFactory, namedStruct.struct(), namedStruct.names()),
                false);
        schema.add(tableName, new SubstraitTable(tableName, rowType));
      }
    }

    return rootSchema;
  }

  static class TableGatherer extends RelCopyOnWriteVisitor<RuntimeException> {
    Map<List<String>, NamedStruct> tableMap;

    private TableGatherer() {
      super();
      this.tableMap = new HashMap<>();
    }

    /**
     * Gathers all tables defined in {@link NamedScan}s and {@link NamedWrite}s under the given
     * {@link Rel}
     *
     * @param rootRel under which to search for {@link NamedScan}s
     * @return a map of qualified table names to their associated Substrait schemas
     */
    public static Map<List<String>, NamedStruct> gatherTables(Rel rootRel) {
      TableGatherer visitor = new TableGatherer();
      rootRel.accept(visitor, EmptyVisitationContext.INSTANCE);
      return visitor.tableMap;
    }

    /**
     * Adds the columns a {@link NamedScan} declares to its table.
     *
     * <p>A read's schema is what the read outputs, not necessarily the whole table, so reads of one
     * table may declare different columns. The table gets every column any of its reads declares,
     * in the order they are first seen; {@link SubstraitRelNodeConverter} then selects each read's
     * own columns by name.
     *
     * @throws IllegalArgumentException if two reads define a column differently: with another type,
     *     nullability included, or with its name in another case
     */
    @Override
    public Optional<Rel> visit(NamedScan namedScan, EmptyVisitationContext context) {
      super.visit(namedScan, context);

      List<String> tableName = namedScan.getNames();
      NamedStruct declared = namedScan.getInitialSchema();
      NamedStruct existing = tableMap.get(tableName);
      tableMap.put(
          tableName, existing == null ? declared : addColumns(tableName, existing, declared));

      return Optional.empty();
    }

    private static NamedStruct addColumns(
        List<String> tableName, NamedStruct table, NamedStruct read) {
      List<NamedStructColumns.Column> tableColumns = NamedStructColumns.of(table);
      List<NamedStructColumns.Column> columns = new ArrayList<>(tableColumns);
      for (NamedStructColumns.Column column : NamedStructColumns.of(read)) {
        // Names differing only in case are one column declared inconsistently, not two columns:
        // which of them the table has is not for Isthmus to guess.
        Optional<NamedStructColumns.Column> known =
            columns.stream().filter(c -> c.name().equalsIgnoreCase(column.name())).findFirst();
        if (known.isEmpty()) {
          columns.add(column);
        } else if (!known.get().equals(column)) {
          throw new IllegalArgumentException(
              String.format(
                  "NamedScan for %s has conflicting column definitions: %s and %s",
                  tableName, known.get(), column));
        }
      }
      if (columns.size() == tableColumns.size()) {
        return table;
      }
      return NamedStructColumns.toNamedStruct(columns, table.struct().nullable());
    }

    @Override
    public Optional<Rel> visit(NamedWrite namedWrite, EmptyVisitationContext context) {
      super.visit(namedWrite, context);
      List<String> tableName = namedWrite.getNames();

      if (tableMap.containsKey(tableName)) {
        NamedStruct existingSchema = tableMap.get(tableName);
        if (!existingSchema.equals(namedWrite.getTableSchema())) {
          throw new IllegalArgumentException(
              String.format(
                  "NamedWrite for %s is present multiple times with different schemas", tableName));
        }
      }
      tableMap.put(tableName, namedWrite.getTableSchema());

      return Optional.empty();
    }

    @Override
    public Optional<Rel> visit(NamedUpdate namedUpdate, EmptyVisitationContext context) {
      super.visit(namedUpdate, context);
      List<String> tableName = namedUpdate.getNames();

      if (tableMap.containsKey(tableName)) {
        NamedStruct existingSchema = tableMap.get(tableName);
        if (!existingSchema.equals(namedUpdate.getTableSchema())) {
          throw new IllegalArgumentException(
              String.format(
                  "NamedUpdate for %s is present multiple times with different schemas",
                  tableName));
        }
      }
      tableMap.put(tableName, namedUpdate.getTableSchema());

      return Optional.empty();
    }
  }
}
