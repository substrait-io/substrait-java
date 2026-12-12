package io.substrait.examples.util;

import io.substrait.expression.EnumArg;
import io.substrait.expression.Expression;
import io.substrait.expression.FunctionArg.FuncArgVisitor;
import io.substrait.extension.SimpleExtension.FunctionDeclaration;
import io.substrait.type.Type;
import io.substrait.util.EmptyVisitationContext;

/** FunctionArgStringify produces a simple debug string for Function Arguments */
public class FunctionArgStringify extends ParentStringify
    implements FuncArgVisitor<String, EmptyVisitationContext, RuntimeException> {

  /**
   * Constructor
   *
   * @param indent number of indents to use
   */
  public FunctionArgStringify(int indent) {
    super(indent);
  }

  @Override
  public String visitExpr(
      FunctionDeclaration fnDef, int argIdx, Expression e, EmptyVisitationContext context)
      throws RuntimeException {
    return e.accept(new ExpressionStringify(indent + 1), context);
  }

  @Override
  public String visitType(
      FunctionDeclaration fnDef, int argIdx, Type t, EmptyVisitationContext context)
      throws RuntimeException {
    return t.accept(new TypeStringify(indent));
  }

  @Override
  public String visitEnumArg(
      FunctionDeclaration fnDef, int argIdx, EnumArg e, EmptyVisitationContext context)
      throws RuntimeException {
    return e.toString();
  }
}
