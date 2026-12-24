package io.substrait.isthmus.expression;

import io.substrait.expression.Expression;
import io.substrait.expression.ExpressionCreator;
import io.substrait.extension.DefaultExtensionCatalog;
import io.substrait.type.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import org.apache.calcite.sql.type.SqlTypeName;
import org.jspecify.annotations.Nullable;

/**
 * Literals of the {@code unsigned_integers} extension's types, which it encodes as a struct of one
 * string field holding the value in decimal, and which Calcite holds in its unsigned integer types.
 */
final class UnsignedIntegerLiterals {
  private UnsignedIntegerLiterals() {}

  /** Returns whether a Substrait type is one of the {@code unsigned_integers} extension's. */
  static boolean isUnsignedType(Type type) {
    return type instanceof Type.UserDefined
        && DefaultExtensionCatalog.UNSIGNED_INTEGERS.equals(((Type.UserDefined) type).urn());
  }

  /** Returns the width in bits of an {@code unsigned_integers} type, or 0 for any other type. */
  private static int bits(Type type) {
    if (!isUnsignedType(type)) {
      return 0;
    }
    switch (((Type.UserDefined) type).name()) {
      case "u8":
        return 8;
      case "u16":
        return 16;
      case "u32":
        return 32;
      case "u64":
        return 64;
      default:
        return 0;
    }
  }

  /** Returns the width in bits of a Calcite unsigned integer type, or 0 for any other type. */
  private static int bits(SqlTypeName typeName) {
    switch (typeName) {
      case UTINYINT:
        return 8;
      case USMALLINT:
        return 16;
      case UINTEGER:
        return 32;
      case UBIGINT:
        return 64;
      default:
        return 0;
    }
  }

  /**
   * Returns the integral value of a number if both an {@code unsigned_integers} type and a Calcite
   * unsigned integer type hold it, else null. A caller's {@link
   * io.substrait.isthmus.UserTypeMapper} may pair types of different widths, so the value must fit
   * both.
   */
  static @Nullable BigInteger valueIn(BigDecimal number, Type type, SqlTypeName typeName) {
    BigInteger value;
    try {
      value = number.toBigIntegerExact();
    } catch (ArithmeticException notIntegral) {
      return null;
    }
    return fits(value, type, typeName) ? value : null;
  }

  private static boolean fits(BigInteger value, Type type, SqlTypeName typeName) {
    return fits(value, bits(type)) && fits(value, bits(typeName));
  }

  private static boolean fits(BigInteger value, int bits) {
    return bits > 0 && value.signum() >= 0 && value.bitLength() <= bits;
  }

  /**
   * Returns the value a struct-encoded literal holds, checked against its own type and its Calcite
   * type.
   *
   * @throws IllegalArgumentException if the literal is not one decimal string within the range
   */
  static BigInteger value(Expression.UserDefinedStructLiteral literal, SqlTypeName typeName) {
    List<Expression.Literal> fields = literal.fields();
    if (fields.size() == 1 && fields.get(0) instanceof Expression.StrLiteral) {
      String text = ((Expression.StrLiteral) fields.get(0)).value();
      try {
        BigInteger value = new BigInteger(text);
        if (fits(value, literal.getType(), typeName)) {
          return value;
        }
      } catch (NumberFormatException notADecimalString) {
        // reported below
      }
    }
    throw new IllegalArgumentException(
        String.format(
            "A %s literal must hold one decimal string within its range, not %s",
            literal.name(), fields));
  }

  /** Returns the struct-encoded literal of a value of an unsigned type. */
  static Expression.UserDefinedStructLiteral literal(Type.UserDefined type, BigInteger value) {
    return ExpressionCreator.userDefinedLiteralStruct(
        type.nullable(),
        type.urn(),
        type.name(),
        type.typeParameters(),
        List.of(ExpressionCreator.string(false, value.toString())));
  }
}
