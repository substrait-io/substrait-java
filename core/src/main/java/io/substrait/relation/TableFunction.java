package io.substrait.relation;

import io.substrait.expression.FunctionArg;
import io.substrait.expression.FunctionOption;
import io.substrait.extension.SimpleExtension;
import io.substrait.type.Type;
import io.substrait.util.VisitationContext;
import java.util.List;
import org.immutables.value.Value;

/**
 * A leaf relation that invokes a table function and returns the rows it generates.
 *
 * <p>The output columns are the fields of {@link #getSchema()}, in order. The schema always comes
 * from the call, never from the function's extension YAML declaration. Arguments may reference the
 * current row of an enclosing {@link LateralJoin}.
 */
@Value.Immutable
public abstract class TableFunction extends ZeroInputRel implements HasExtension {

  /**
   * Returns the declaration of the table function being invoked.
   *
   * @return the table function declaration
   */
  public abstract SimpleExtension.TableFunctionVariant getDeclaration();

  /**
   * Returns the arguments of the call, which must match the declaration's arguments.
   *
   * @return the arguments
   */
  public abstract List<FunctionArg> getArguments();

  /**
   * Returns the function options of the call.
   *
   * @return the options
   */
  public abstract List<FunctionOption> getOptions();

  /**
   * Returns the output schema of the call. Its fields are the generated columns.
   *
   * @return the non-nullable output struct
   */
  public abstract Type.Struct getSchema();

  /** Checks that the call declares a concrete, non-nullable output schema. */
  @Value.Check
  protected void check() {
    if (getSchema().nullable()) {
      throw new IllegalArgumentException(
          "The schema of table function "
              + getDeclaration().key()
              + " must be non-nullable, but was "
              + getSchema());
    }
  }

  @Override
  protected Type.Struct deriveRecordType() {
    return getSchema();
  }

  @Override
  public <O, C extends VisitationContext, E extends Exception> O accept(
      RelVisitor<O, C, E> visitor, C context) throws E {
    return visitor.visit(this, context);
  }

  /**
   * Creates a builder for {@link TableFunction}.
   *
   * @return a new builder
   */
  public static ImmutableTableFunction.Builder builder() {
    return ImmutableTableFunction.builder();
  }
}
