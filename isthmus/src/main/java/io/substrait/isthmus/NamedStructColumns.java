package io.substrait.isthmus;

import io.substrait.type.NamedFieldCountingTypeVisitor;
import io.substrait.type.NamedStruct;
import io.substrait.type.StringTypeVisitor;
import io.substrait.type.Type;
import io.substrait.type.TypeCreator;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * The top-level columns of a {@link NamedStruct}.
 *
 * <p>{@link NamedStruct#names()} lists every field name depth-first, nested struct fields included,
 * so a column's slice of the names is its own name followed by the names its type nests.
 */
final class NamedStructColumns {

  private NamedStructColumns() {}

  /** A top-level column: its name, the nested field names its type needs, and its type. */
  static final class Column {
    private final String name;
    private final List<String> nestedNames;
    private final Type type;

    Column(String name, List<String> nestedNames, Type type) {
      this.name = name;
      this.nestedNames = List.copyOf(nestedNames);
      this.type = type;
    }

    String name() {
      return name;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof Column)) {
        return false;
      }
      Column other = (Column) o;
      return name.equals(other.name)
          && nestedNames.equals(other.nestedNames)
          && type.equals(other.type);
    }

    @Override
    public int hashCode() {
      return Objects.hash(name, nestedNames, type);
    }

    /** The column as it reads in an error message, e.g. {@code d_year i32?}. */
    @Override
    public String toString() {
      return name + " " + type.accept(new StringTypeVisitor());
    }
  }

  /**
   * Splits a {@link NamedStruct} into its top-level columns, in order.
   *
   * @param namedStruct the schema to split
   * @return the top-level columns
   */
  static List<Column> of(NamedStruct namedStruct) {
    List<String> names = namedStruct.names();
    List<Column> columns = new ArrayList<>();
    int index = 0;
    for (Type type : namedStruct.struct().fields()) {
      int nested = NamedFieldCountingTypeVisitor.countNames(type);
      columns.add(new Column(names.get(index), names.subList(index + 1, index + 1 + nested), type));
      index += 1 + nested;
    }
    return Collections.unmodifiableList(columns);
  }

  /**
   * The names of the top-level columns of a {@link NamedStruct}, in order.
   *
   * @param namedStruct the schema
   * @return the top-level column names
   */
  static List<String> names(NamedStruct namedStruct) {
    return of(namedStruct).stream().map(Column::name).collect(Collectors.toList());
  }

  /**
   * Builds a {@link NamedStruct} from top-level columns.
   *
   * @param columns the columns, in order
   * @param nullable whether the struct itself is nullable
   * @return the schema
   */
  static NamedStruct toNamedStruct(List<Column> columns, boolean nullable) {
    List<String> names = new ArrayList<>();
    List<Type> types = new ArrayList<>(columns.size());
    for (Column column : columns) {
      names.add(column.name);
      names.addAll(column.nestedNames);
      types.add(column.type);
    }
    return NamedStruct.of(names, TypeCreator.of(nullable).struct(types));
  }
}
